//===----------------------------------------------------------------------===//
//                         DuckDB
//
// execution/operator/copy_on_write/iceberg_copy_on_write_operators.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "execution/operator/iceberg_file_rewrite.hpp"

namespace duckdb {

class DynamicTableFilterSet;
class IcebergMultiFileList;
struct IcebergTable;
class IcebergCopyOnWriteMergeRows;

//! Passes its rows through unchanged and counts them; with a file column, also records the distinct files. With a sum
//! column, it adds up that BIGINT column instead of counting the rows.
class IcebergCopyOnWriteRowCounter : public PhysicalOperator {
public:
	IcebergCopyOnWriteRowCounter(PhysicalPlan &physical_plan, PhysicalOperator &child,
	                             optional_idx file_column = optional_idx(), optional_idx sum_column = optional_idx());

	//! The column with the filename, if the files are recorded
	optional_idx file_column;
	//! The column to add up, if the rows are not counted
	optional_idx sum_column;
	//! The dictionary counter publishes its filenames before the keep scan starts.
	shared_ptr<DynamicTableFilterSet> keep_filters;
	ProjectionIndex keep_filename;

	//! The number of rows that passed, or the sum of the sum column; valid once its pipeline has finished
	idx_t GetCount() const;
	//! The files of the rows that passed, if recorded; valid once its pipeline has finished
	const unordered_set<string> &GetFiles() const;

public:
	unique_ptr<GlobalOperatorState> GetGlobalOperatorState(ClientContext &context) const override;
	unique_ptr<OperatorState> GetOperatorState(ExecutionContext &context) const override;
	OperatorResultType Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
	                           GlobalOperatorState &gstate, OperatorState &state) const override;

	bool ParallelOperator() const override {
		return true;
	}
	bool RequiresOperatorFinalize() const override {
		return bool(keep_filters);
	}
	OperatorFinalResultType OperatorFinalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                                         OperatorFinalizeInput &input) const override;

	string GetName() const override;
};

//! Passes the kept rows of a V3 copy-on-write rewrite through, refusing any whose lineage is still NULL. Such a row
//! was inserted earlier in this transaction, and a NULL written here would inherit from the replacement file,
//! changing the identity or last update of an unchanged row between the two snapshots published at commit.
class IcebergCopyOnWriteLineageCheck : public PhysicalOperator {
public:
	IcebergCopyOnWriteLineageCheck(PhysicalPlan &physical_plan, PhysicalOperator &child, string statement);

	//! DELETE, UPDATE or MERGE, for the error
	string statement;

public:
	OperatorResultType Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
	                           GlobalOperatorState &gstate, OperatorState &state) const override;

	bool ParallelOperator() const override {
		return true;
	}

	string GetName() const override;
};

//! Writes the rows of a copy-on-write DELETE, UPDATE or MERGE and replaces the touched files in one snapshot. Returns
//! the statement's row count: the rows a DELETE removed, the rows an UPDATE updated, or what a MERGE reported.
class IcebergCopyOnWriteRewrite : public IcebergFileRewrite {
public:
	IcebergCopyOnWriteRewrite(PhysicalPlan &physical_plan, IcebergTable &table,
	                          IcebergCopyOnWriteRowCounter &touched_rows,
	                          optional_ptr<IcebergCopyOnWriteRowCounter> updated_rows,
	                          optional_ptr<IcebergCopyOnWriteRowCounter> merged_rows,
	                          shared_ptr<IcebergCopyOnWriteMergeRows> merge_rows,
	                          const IcebergMultiFileList &target_files, unique_ptr<LogicalOperator> logical_plan);

	//! Instead of PlanCopy, for a rewrite that writes nothing: runs `rows`, the counted matched rows, and drops them
	void PlanDroppedRows(PhysicalOperator &rows);

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

protected:
	IcebergFileRewriteInput GetRewriteInput(const IcebergFileRewriteGlobalState &state) const override;
	void StageRewrite(IcebergTransactionData &transaction_data, const IcebergFileRewriteGlobalState &state,
	                  IcebergSnapshotOperationType operation, vector<IcebergManifestEntry> &&new_entries,
	                  IcebergManifestDeletes &&replaced_files) const override;

private:
	//! Every live row of a touched file is either deleted or kept. `deletee` may list a row twice, the probe side
	//! cannot, so this is the number of distinct deleted rows. The kept rows are the rows the writer wrote.
	idx_t GetDeletedCount(idx_t kept) const;

	IcebergTable &table;
	//! The rows of the touched files (the join with dict's output), which also records the files
	IcebergCopyOnWriteRowCounter &touched_rows;
	//! For an UPDATE: the updated rows, written after the kept ones
	optional_ptr<IcebergCopyOnWriteRowCounter> updated_rows;
	//! For a MERGE: the row count the MERGE returns (a sum over its output), and the rows its UPDATE and DELETE
	//! actions took (deletee's rows, with duplicates)
	optional_ptr<IcebergCopyOnWriteRowCounter> merged_rows;
	shared_ptr<IcebergCopyOnWriteMergeRows> merge_rows;
	//! The file list of the keep scan, which reads every touched file. It has loaded their delete files, which are
	//! removed together with them. Not the DELETE's own scan: in a DELETE ... USING, the scan that a matched row's
	//! filename comes from can be the source's. A DELETE without a predicate has no keep scan (PlanDroppedRows); its
	//! own scan is then the target's alone and reads every touched file.
	const IcebergMultiFileList &target_files;
	//! Owns the logical plan the rewritten rows were planned from
	unique_ptr<LogicalOperator> logical_plan;
	//! Whether the child is the matched rows (PlanDroppedRows) rather than the COPY of the written ones
	bool drops_rows = false;
};

} // namespace duckdb
