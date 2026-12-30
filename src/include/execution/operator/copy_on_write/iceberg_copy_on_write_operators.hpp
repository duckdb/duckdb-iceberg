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
#include "planning/scan_plan/iceberg_scan_task.hpp"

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

//! For a DELETE or UPDATE: takes the (filename, file_row_number) of the matched rows and returns each touched file's
//! name once, except for the files whose every live row matched. Those are recorded instead, so the keep scan does
//! not read them. A file is fully matched when its distinct matched positions and the distinct positions its earlier
//! deletes removed add up to its record count. Rows an equality delete removed are in neither, so such a file is read
//! as before.
class IcebergCopyOnWriteFileMatches : public PhysicalOperator {
public:
	IcebergCopyOnWriteFileMatches(PhysicalPlan &physical_plan, PhysicalOperator &child,
	                              vector<reference<const IcebergMultiFileList>> target_scans);

	//! The statement's scans of the target table: they plan its files and load their deletes
	vector<reference<const IcebergMultiFileList>> target_scans;

	//! The fully matched files; valid once its pipeline has finished
	const vector<IcebergFullyMatchedFile> &GetFullyMatchedFiles() const;

public:
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;
	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override;
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSink() const override {
		return true;
	}
	bool ParallelSink() const override {
		return true;
	}
	bool IsSource() const override {
		return true;
	}

	string GetName() const override;

private:
	//! Whether every live row of the file matched; if so, adds it to 'result'
	bool TryAddFullyMatched(const string &file, vector<int64_t> &positions,
	                        vector<IcebergFullyMatchedFile> &result) const;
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

	//! For a DELETE: the files whose every row it matches by their metadata. No scan reads them; they are removed,
	//! and their live rows are deleted rows.
	vector<IcebergFullyMatchedFile> skipped_files;
	//! For a DELETE or UPDATE: the touched files whose every live row matched. The keep scan does not read them;
	//! they are removed, and their live rows are deleted (or, for an UPDATE, written from the matched rows).
	optional_ptr<IcebergCopyOnWriteFileMatches> file_matches;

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
	//! cannot, so this is the number of distinct deleted rows. The kept rows are the rows the writer wrote. The live
	//! rows of the skipped files are deleted too.
	idx_t GetDeletedCount(idx_t kept) const;
	//! The files removed without being read, and the number of their live rows
	vector<reference<const IcebergFullyMatchedFile>> GetSkippedFiles() const;
	idx_t GetSkippedRows() const;

	IcebergTable &table;
	//! The rows of the touched files (the join with dict's output), which also records the files
	IcebergCopyOnWriteRowCounter &touched_rows;
	//! For an UPDATE: the updated rows, written after the kept ones
	optional_ptr<IcebergCopyOnWriteRowCounter> updated_rows;
	//! For a MERGE: the row count the MERGE returns (a sum over its output), and the rows its UPDATE and DELETE
	//! actions took (deletee's rows, with duplicates)
	optional_ptr<IcebergCopyOnWriteRowCounter> merged_rows;
	shared_ptr<IcebergCopyOnWriteMergeRows> merge_rows;
	//! The target scan that loaded the touched files' deletes: the statement's scan for a whole-file rewrite,
	//! the keep scan for a join rewrite (the match plan may also scan a USING or FROM source).
	const IcebergMultiFileList &target_files;
	//! Owns the join rewrite's logical plan, when it needs one
	unique_ptr<LogicalOperator> logical_plan;
};

} // namespace duckdb
