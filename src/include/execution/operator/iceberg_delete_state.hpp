#pragma once

#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/parallel/base_pipeline_event.hpp"
#include "execution/operator/copy/iceberg_delete_writer.hpp"
#include "execution/operator/copy_on_write/iceberg_copy_on_write_merge_rows.hpp"
#include "execution/operator/iceberg_pending_deletes.hpp"

namespace duckdb {

class IcebergMergeDeleteCollector;
class IcebergTableSchemaVersion;
class PhysicalTableScan;

//! The target and write mode selected for a DELETE or the delete side of an UPDATE.
struct IcebergDeleteAction {
	IcebergDeleteAction(ClientContext &context, IcebergTableSchemaVersion &table, PhysicalOperator &child);

	IcebergTableSchemaVersion &table;
	optional_ptr<IcebergMultiFileList> multi_file_list;
	vector<IcebergEqualityDeletePredicate> equality_predicates;
	shared_ptr<IcebergCopyOnWriteMergeRows> copy_on_write_merge_rows;
	optional_idx merge_delete_action_index;
	idx_t merge_delete_action_count = 0;

private:
	static vector<IcebergEqualityDeletePredicate> GetEqualityDeletePredicates(ClientContext &context,
	                                                                          IcebergTableSchemaVersion &table,
	                                                                          PhysicalOperator &child_plan,
	                                                                          PhysicalTableScan &scan);
};

class IcebergDeleteLocalState : public LocalSinkState {
public:
	IcebergPendingDeletes pending;
	//! In a copy-on-write MERGE: this thread's share of the rows its action takes
	unique_ptr<IcebergCopyOnWriteMergeRowsLocalState> merge_rows;
};

//! The statement owns this event. It consumes the completed result once its write dependencies finish.
class IcebergDeleteCompletionEvent : public BasePipelineEvent {
public:
	using BasePipelineEvent::BasePipelineEvent;
	IcebergDeleteWriteResult result;
};

class IcebergDeleteState {
public:
	IcebergDeleteState(ClientContext &context, const IcebergDeleteAction &action);

	void Append(ClientContext &context, IcebergDeleteLocalState &local, DataChunk &chunk, idx_t filename_column,
	            idx_t position_column);
	void Combine(IcebergDeleteLocalState &local);
	void Materialize(Pipeline &pipeline, Event &event, shared_ptr<IcebergDeleteCompletionEvent> completion,
	                 optional_ptr<atomic<idx_t>> standalone_delete_count = nullptr);
	void FinishDelete(Pipeline &pipeline, Event &event, optional_ptr<atomic<idx_t>> standalone_delete_count = nullptr);

private:
	IcebergPendingDeletes TakePendingDeletes();

	const IcebergDeleteAction &action;
	mutex lock;
	IcebergPendingDeletes pending_deletes;
	shared_ptr<IcebergMergeDeleteCollector> merge_deletes;
};

} // namespace duckdb
