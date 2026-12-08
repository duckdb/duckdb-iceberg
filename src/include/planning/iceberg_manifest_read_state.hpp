#pragma once

#include "duckdb.hpp"
#include "duckdb/common/deque.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/mutex.hpp"
#include "planning/scan_plan/iceberg_resolved_data_file.hpp"
#include "duckdb/parallel/task_executor.hpp"

#include <condition_variable>

namespace duckdb {

//! A range in a committed, transaction-local, or Parquet manifest.
struct ManifestReadBatch {
	idx_t manifest_idx;
	idx_t start_index;
	idx_t end_index;
};

struct IcebergDataViewCursor {
	idx_t next_batch_idx = 0;
	optional_ptr<const ManifestReadBatch> current_batch;
	idx_t current_batch_offset = 0;
	optional_ptr<const vector<IcebergResolvedDataFile>> parquet_files;
};

struct ManifestEntryReadState {
public:
	void PushBatch(ManifestReadBatch &&batch);
	//! Parquet source indexes follow the committed and transaction-local Avro manifests. Slot zero is the root.
	void InitializeParquetManifests(idx_t first_index, idx_t count);
	void PushParquetFiles(idx_t parquet_idx, vector<IcebergResolvedDataFile> files);
	bool TryReadBatch(IcebergDataViewCursor &cursor) const;
	bool HasActiveReaders() const;
	void WaitForReaders();
	bool WaitForBatch(idx_t batch_idx, TaskExecutor &executor, TaskScheduler &scheduler);

private:
	friend class ManifestReadTask;
	void RegisterReader();
	void RetireReader();
	void PushBatchLocked(ManifestReadBatch &&batch);

	//! Lock guarding the batches against concurrent access
	mutable mutex lock;
	//! Append-only so cursors can keep borrowing a published batch while readers append more.
	deque<ManifestReadBatch> batches;
	idx_t first_parquet_index = 0;
	//! Immutable ranges of files with this root's lineage, borrowed from the pinned parsed manifest.
	//! A cursor can read a range outside the queue lock while the worker publishes later ranges.
	struct ParquetManifestRanges {
		idx_t file_count = 0;
		map<idx_t, vector<IcebergResolvedDataFile>> ranges;
	};
	vector<ParquetManifestRanges> parquet_manifests;
	std::condition_variable batch_ready;
	idx_t active_readers = 0;
};

//! A data reader wakes waiting views on every exit path, including executor cancellation.
//! Delete readers use their load's completion signal and pass no batch queue.
class ManifestReadTask : public BaseExecutorTask {
public:
	ManifestReadTask(TaskExecutor &executor, optional_ptr<ManifestEntryReadState> batches);
	~ManifestReadTask() override;

protected:
	optional_ptr<ManifestEntryReadState> batches;
};

} // namespace duckdb
