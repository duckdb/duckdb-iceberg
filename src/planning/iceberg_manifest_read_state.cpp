#include "planning/iceberg_manifest_read_state.hpp"

#include <chrono>

namespace duckdb {

void ManifestEntryReadState::PushBatch(ManifestReadBatch &&batch) {
	lock_guard<mutex> guard(lock);
	PushBatchLocked(std::move(batch));
}

void ManifestEntryReadState::PushBatchLocked(ManifestReadBatch &&batch) {
	batches.push_back(std::move(batch));
	if (active_readers) {
		batch_ready.notify_all();
	}
}

void ManifestEntryReadState::InitializeParquetManifests(idx_t first_index, idx_t count) {
	lock_guard<mutex> guard(lock);
	first_parquet_index = first_index;
	parquet_manifests.resize(count);
}

void ManifestEntryReadState::PushParquetFiles(idx_t parquet_idx, vector<IcebergResolvedDataFile> files) {
	if (files.empty()) {
		return;
	}
	lock_guard<mutex> guard(lock);
	auto &source = parquet_manifests[parquet_idx];
	auto start = source.file_count;
	source.file_count += files.size();
	source.ranges.emplace(start, std::move(files));
	PushBatchLocked({first_parquet_index + parquet_idx, start, source.file_count});
}

bool ManifestEntryReadState::TryReadBatch(IcebergDataViewCursor &cursor) const {
	lock_guard<mutex> guard(lock);
	if (cursor.next_batch_idx >= batches.size()) {
		return false;
	}
	cursor.current_batch = &batches[cursor.next_batch_idx++];
	cursor.current_batch_offset = cursor.current_batch->start_index;
	auto &batch = *cursor.current_batch;
	cursor.parquet_files = nullptr;
	if (!parquet_manifests.empty() && batch.manifest_idx >= first_parquet_index) {
		cursor.parquet_files =
		    &parquet_manifests[batch.manifest_idx - first_parquet_index].ranges.at(batch.start_index);
	}
	return true;
}

bool ManifestEntryReadState::HasActiveReaders() const {
	lock_guard<mutex> guard(lock);
	return active_readers != 0;
}

void ManifestEntryReadState::RegisterReader() {
	lock_guard<mutex> guard(lock);
	active_readers++;
}

void ManifestEntryReadState::RetireReader() {
	lock_guard<mutex> guard(lock);
	D_ASSERT(active_readers);
	active_readers--;
	batch_ready.notify_all();
}

void ManifestEntryReadState::WaitForReaders() {
	unique_lock<mutex> guard(lock);
	batch_ready.wait(guard, [&] { return active_readers == 0; });
}

bool ManifestEntryReadState::WaitForBatch(idx_t batch_idx, TaskExecutor &executor, TaskScheduler &scheduler) {
	unique_lock<mutex> guard(lock);
	while (batch_idx >= batches.size()) {
		if (executor.HasError()) {
			executor.ThrowError();
		}
		if (!active_readers) {
			return false;
		}
		shared_ptr<Task> task;
		if (!executor.GetTask(task)) {
			// A background worker may yield and be requeued by DuckDB after leaving our code.
			// Publication wakes us immediately. Also recheck the executor for that requeued work.
			batch_ready.wait_for(guard, std::chrono::milliseconds(10));
			continue;
		}
		guard.unlock();
		auto result = task->Execute(TaskExecutionMode::PROCESS_PARTIAL);
		if (result == TaskExecutionResult::TASK_NOT_FINISHED) {
			try {
				scheduler.ScheduleTask(*task->token, task);
			} catch (...) {
				// The executor still counts this task. Cancel its slot before propagating the enqueue failure.
				executor.PushTaskError("Failed to reschedule an Iceberg manifest reader");
				task->Execute(TaskExecutionMode::PROCESS_ALL);
				throw;
			}
		}
		task.reset();
		guard.lock();
		if (result == TaskExecutionResult::TASK_NOT_FINISHED) {
			batch_ready.notify_all();
		}
	}
	return true;
}

ManifestReadTask::ManifestReadTask(TaskExecutor &executor, optional_ptr<ManifestEntryReadState> batches_p)
    : BaseExecutorTask(executor), batches(batches_p) {
	if (batches) {
		batches->RegisterReader();
	}
}

ManifestReadTask::~ManifestReadTask() {
	if (batches) {
		batches->RetireReader();
	}
}

} // namespace duckdb
