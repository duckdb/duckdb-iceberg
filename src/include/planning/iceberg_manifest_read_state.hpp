#pragma once

#include "duckdb.hpp"
#include "duckdb/common/deque.hpp"
#include "duckdb/common/mutex.hpp"
#include "planning/scan_plan/iceberg_resolved_data_file.hpp"
#include "duckdb/parallel/task_executor.hpp"

#include <condition_variable>
#include <variant>

namespace duckdb {

//! A committed data file whose tracking fields have already been resolved against the root.
struct IcebergManifestDataFile {
	IcebergDataFile file;
	int32_t spec_id;
	sequence_number_t sequence_number;
};

//! An Avro manifest entry range, or an immutable batch of files from a root or leaf manifest.
struct ManifestReadBatch {
public:
	ManifestReadBatch(idx_t manifest_list_entry_idx, idx_t start_index, idx_t end_index)
	    : start_index(start_index), end_index(end_index), source(manifest_list_entry_idx) {
	}
	explicit ManifestReadBatch(vector<IcebergManifestDataFile> &&files)
	    : end_index(files.size()), source(std::move(files)) {
	}

public:
	idx_t start_index = 0;
	idx_t end_index;
	//! For Avro, the index selects a manifest-list entry and the batch range selects entries in that manifest.
	//! For a Parquet root or leaf manifest, the range selects data files in the vector owned by this batch.
	std::variant<idx_t, vector<IcebergManifestDataFile>> source;
};

struct IcebergDataViewCursor {
	idx_t next_batch_idx = 0;
	optional_ptr<const ManifestReadBatch> current_batch;
	idx_t current_batch_offset = 0;
};

struct ManifestEntryReadState {
public:
	void PushBatch(ManifestReadBatch &&batch);
	bool TryReadBatch(IcebergDataViewCursor &cursor) const;
	void WaitForReaders();
	bool WaitForBatch(idx_t batch_idx, TaskExecutor &executor, TaskScheduler &scheduler);

private:
	friend class ManifestReadTask;
	void RegisterReader();
	void RetireReader();

	//! Lock guarding the batches against concurrent access
	mutable mutex lock;
	//! Append-only so cursors can keep borrowing a published batch while readers append more.
	deque<ManifestReadBatch> batches;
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
