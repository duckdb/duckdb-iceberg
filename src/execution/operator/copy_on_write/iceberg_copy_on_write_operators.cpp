#include "execution/operator/copy_on_write/iceberg_copy_on_write_operators.hpp"
#include "execution/operator/copy_on_write/iceberg_copy_on_write_merge_rows.hpp"

#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "core/deletes/iceberg_delete_data.hpp"
#include "planning/iceberg_multi_file_list.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Row counter
//===--------------------------------------------------------------------===//
namespace {

class RowCounterGlobalState : public GlobalOperatorState {
public:
	atomic<idx_t> count {0};
	mutex lock;
	unordered_set<string> files;
};

class RowCounterLocalState : public OperatorState {
public:
	//! The files this thread has recorded, so the global lock is only taken for a new one
	unordered_set<string> seen_files;
	//! The scan reads one file at a time, so the last file is usually the next one
	bool has_last_file = false;
	string last_file;
};

void RecordFile(RowCounterGlobalState &gstate, RowCounterLocalState &state, const string_t &file_name) {
	if (state.has_last_file && file_name == string_t(state.last_file)) {
		return;
	}
	auto path = file_name.GetString();
	state.has_last_file = true;
	state.last_file = path;
	if (state.seen_files.insert(path).second) {
		lock_guard<mutex> guard(gstate.lock);
		gstate.files.insert(std::move(path));
	}
}

} // namespace

IcebergCopyOnWriteRowCounter::IcebergCopyOnWriteRowCounter(PhysicalPlan &physical_plan, PhysicalOperator &child,
                                                           optional_idx file_column, optional_idx sum_column)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, child.GetTypes(), child.estimated_cardinality),
      file_column(file_column), sum_column(sum_column) {
	children.push_back(child);
}

unique_ptr<GlobalOperatorState> IcebergCopyOnWriteRowCounter::GetGlobalOperatorState(ClientContext &context) const {
	return make_uniq<RowCounterGlobalState>();
}

unique_ptr<OperatorState> IcebergCopyOnWriteRowCounter::GetOperatorState(ExecutionContext &context) const {
	return make_uniq<RowCounterLocalState>();
}

OperatorResultType IcebergCopyOnWriteRowCounter::Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
                                                         GlobalOperatorState &gstate_p, OperatorState &state_p) const {
	auto &gstate = gstate_p.Cast<RowCounterGlobalState>();
	if (sum_column.IsValid()) {
		UnifiedVectorFormat sum_data;
		input.data[sum_column.GetIndex()].ToUnifiedFormat(sum_data);
		auto values = UnifiedVectorFormat::GetData<int64_t>(sum_data);
		idx_t sum = 0;
		for (idx_t i = 0; i < input.size(); i++) {
			auto value_idx = sum_data.sel->get_index(i);
			if (sum_data.validity.RowIsValid(value_idx)) {
				sum += NumericCast<idx_t>(values[value_idx]);
			}
		}
		gstate.count += sum;
	} else {
		gstate.count += input.size();
	}
	if (file_column.IsValid() && input.size() > 0) {
		auto &state = state_p.Cast<RowCounterLocalState>();
		auto &file_name_vector = input.data[file_column.GetIndex()];
		if (file_name_vector.GetVectorType() == VectorType::CONSTANT_VECTOR) {
			//! The scan emits one file per chunk as a constant: record it once, not for every row
			if (ConstantVector::IsNull(file_name_vector)) {
				throw InternalException("Filename cannot be NULL!");
			}
			RecordFile(gstate, state, ConstantVector::GetData<string_t>(file_name_vector)[0]);
		} else {
			UnifiedVectorFormat file_name_data;
			file_name_vector.ToUnifiedFormat(file_name_data);
			auto file_names = UnifiedVectorFormat::GetData<string_t>(file_name_data);
			for (idx_t i = 0; i < input.size(); i++) {
				auto file_idx = file_name_data.sel->get_index(i);
				if (!file_name_data.validity.RowIsValid(file_idx)) {
					throw InternalException("Filename cannot be NULL!");
				}
				RecordFile(gstate, state, file_names[file_idx]);
			}
		}
	}
	chunk.Reference(input);
	return OperatorResultType::NEED_MORE_INPUT;
}

OperatorFinalResultType IcebergCopyOnWriteRowCounter::OperatorFinalize(Pipeline &pipeline, Event &event,
                                                                       ClientContext &context,
                                                                       OperatorFinalizeInput &input) const {
	keep_filters->ClearFilters(*this);
	auto files = std::move(input.global_state.Cast<RowCounterGlobalState>().files);
	auto column = make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, idx_t(0));
	//! No touched file: a filename is never NULL, so the keep scan skips every file
	auto filter =
	    files.empty()
	        ? ExpressionFilter::CreateNullCheckExpression(std::move(column), ExpressionType::OPERATOR_IS_NULL)
	        : ExpressionFilter::CreateInExpression(std::move(column), vector<Value>(files.begin(), files.end()));
	keep_filters->PushFilter(*this, keep_filename, make_uniq<ExpressionFilter>(std::move(filter)));
	return OperatorFinalResultType::FINISHED;
}

const unordered_set<string> &IcebergCopyOnWriteRowCounter::GetFiles() const {
	if (!op_state) {
		throw InternalException("Copy-on-write: the files were read before they were recorded");
	}
	return op_state->Cast<RowCounterGlobalState>().files;
}

idx_t IcebergCopyOnWriteRowCounter::GetCount() const {
	if (!op_state) {
		throw InternalException("Copy-on-write: the rows were read before they were counted");
	}
	return op_state->Cast<RowCounterGlobalState>().count.load();
}

string IcebergCopyOnWriteRowCounter::GetName() const {
	return "ICEBERG_COPY_ON_WRITE_ROW_COUNT";
}

//===--------------------------------------------------------------------===//
// File matches
//===--------------------------------------------------------------------===//
namespace {

using file_positions_t = unordered_map<string, vector<int64_t>>;

class FileMatchesGlobalState : public GlobalSinkState {
public:
	mutex lock;
	file_positions_t files;
	vector<IcebergFullyMatchedFile> fully_matched;
	//! The touched files that are not fully matched, which the source returns
	vector<string> other_files;
};

class FileMatchesLocalState : public LocalSinkState {
public:
	file_positions_t files;
};

class FileMatchesSourceState : public GlobalSourceState {
public:
	idx_t offset = 0;
};

} // namespace

IcebergCopyOnWriteFileMatches::IcebergCopyOnWriteFileMatches(PhysicalPlan &physical_plan, PhysicalOperator &child,
                                                             vector<reference<const IcebergMultiFileList>> target_scans)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, {LogicalType::VARCHAR},
                       child.estimated_cardinality),
      target_scans(std::move(target_scans)) {
	children.push_back(child);
}

unique_ptr<GlobalSinkState> IcebergCopyOnWriteFileMatches::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<FileMatchesGlobalState>();
}

unique_ptr<LocalSinkState> IcebergCopyOnWriteFileMatches::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<FileMatchesLocalState>();
}

SinkResultType IcebergCopyOnWriteFileMatches::Sink(ExecutionContext &context, DataChunk &chunk,
                                                   OperatorSinkInput &input) const {
	auto &state = input.local_state.Cast<FileMatchesLocalState>();
	UnifiedVectorFormat file_data;
	UnifiedVectorFormat position_data;
	chunk.data[0].ToUnifiedFormat(chunk.size(), file_data);
	chunk.data[1].ToUnifiedFormat(chunk.size(), position_data);
	auto files = UnifiedVectorFormat::GetData<string_t>(file_data);
	auto positions = UnifiedVectorFormat::GetData<int64_t>(position_data);
	optional_ptr<vector<int64_t>> current;
	string_t current_file;
	for (idx_t i = 0; i < chunk.size(); i++) {
		auto file_idx = file_data.sel->get_index(i);
		auto position_idx = position_data.sel->get_index(i);
		if (!file_data.validity.RowIsValid(file_idx) || !position_data.validity.RowIsValid(position_idx)) {
			throw InternalException("Copy-on-write: a matched row has no filename or file_row_number");
		}
		if (!current || !(files[file_idx] == current_file)) {
			current = state.files[files[file_idx].GetString()];
			current_file = files[file_idx];
		}
		current->push_back(positions[position_idx]);
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType IcebergCopyOnWriteFileMatches::Combine(ExecutionContext &context,
                                                             OperatorSinkCombineInput &input) const {
	auto &gstate = input.global_state.Cast<FileMatchesGlobalState>();
	auto &state = input.local_state.Cast<FileMatchesLocalState>();
	lock_guard<mutex> guard(gstate.lock);
	for (auto &entry : state.files) {
		auto &positions = gstate.files[entry.first];
		if (positions.empty()) {
			positions = std::move(entry.second);
		} else {
			positions.insert(positions.end(), entry.second.begin(), entry.second.end());
		}
	}
	return SinkCombineResultType::FINISHED;
}

bool IcebergCopyOnWriteFileMatches::TryAddFullyMatched(const string &file, vector<int64_t> &positions,
                                                       vector<IcebergFullyMatchedFile> &result) const {
	optional<int64_t> record_count;
	shared_ptr<IcebergDeleteData> deletes;
	for (auto &scan : target_scans) {
		if (!record_count) {
			record_count = scan.get().GetRecordCount(file);
		}
		if (!deletes) {
			deletes = scan.get().GetExistingPositionalDeleteData(file);
		}
	}
	if (!record_count || *record_count <= 0) {
		return false;
	}
	//! DELETE ... USING and UPDATE ... FROM can match a row more than once
	std::sort(positions.begin(), positions.end());
	positions.erase(std::unique(positions.begin(), positions.end()), positions.end());
	if (positions.front() < 0 || positions.back() >= *record_count) {
		return false;
	}
	idx_t deleted = 0;
	if (deletes) {
		set<idx_t> deleted_positions;
		deletes->ToSet(deleted_positions);
		deleted = NumericCast<idx_t>(
		    std::distance(deleted_positions.begin(), deleted_positions.lower_bound(NumericCast<idx_t>(*record_count))));
	}
	//! The matched rows are live, so they are none of the deleted ones
	if (positions.size() + deleted != NumericCast<idx_t>(*record_count)) {
		return false;
	}
	IcebergFullyMatchedFile matched;
	matched.file_path = file;
	matched.removed_files.emplace_back(file);
	if (deletes) {
		//! SPEC: a removed data file's deletion vector is removed too. Like AddReplacedFile, this also removes the
		//! file-scoped position delete files.
		for (auto &delete_file : deletes->source_files) {
			matched.removed_files.push_back(delete_file);
		}
	}
	matched.live_rows = positions.size();
	result.push_back(std::move(matched));
	return true;
}

SinkFinalizeType IcebergCopyOnWriteFileMatches::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                                         OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<FileMatchesGlobalState>();
	for (auto &entry : gstate.files) {
		if (!TryAddFullyMatched(entry.first, entry.second, gstate.fully_matched)) {
			gstate.other_files.push_back(entry.first);
		}
		//! Only the counts are needed from here on
		vector<int64_t>().swap(entry.second);
	}
	return SinkFinalizeType::READY;
}

unique_ptr<GlobalSourceState> IcebergCopyOnWriteFileMatches::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<FileMatchesSourceState>();
}

SourceResultType IcebergCopyOnWriteFileMatches::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                                OperatorSourceInput &input) const {
	auto &gstate = sink_state->Cast<FileMatchesGlobalState>();
	auto &state = input.global_state.Cast<FileMatchesSourceState>();
	idx_t count = 0;
	while (state.offset < gstate.other_files.size() && count < STANDARD_VECTOR_SIZE) {
		chunk.data[0].SetValue(count++, Value(gstate.other_files[state.offset++]));
	}
	chunk.SetCardinality(count);
	return state.offset < gstate.other_files.size() ? SourceResultType::HAVE_MORE_OUTPUT : SourceResultType::FINISHED;
}

const vector<IcebergFullyMatchedFile> &IcebergCopyOnWriteFileMatches::GetFullyMatchedFiles() const {
	if (!sink_state) {
		throw InternalException("Copy-on-write: the fully matched files were read before they were found");
	}
	return sink_state->Cast<FileMatchesGlobalState>().fully_matched;
}

string IcebergCopyOnWriteFileMatches::GetName() const {
	return "ICEBERG_COPY_ON_WRITE_FILE_MATCHES";
}

//===--------------------------------------------------------------------===//
// Lineage check
//===--------------------------------------------------------------------===//
IcebergCopyOnWriteLineageCheck::IcebergCopyOnWriteLineageCheck(PhysicalPlan &physical_plan, PhysicalOperator &child,
                                                               string statement)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, child.GetTypes(), child.estimated_cardinality),
      statement(std::move(statement)) {
	if (types.size() < 2) {
		throw InternalException("Copy-on-write %s: the kept rows do not end with the row lineage columns",
		                        this->statement);
	}
	children.push_back(child);
}

OperatorResultType IcebergCopyOnWriteLineageCheck::Execute(ExecutionContext &context, DataChunk &input,
                                                           DataChunk &chunk, GlobalOperatorState &gstate,
                                                           OperatorState &state) const {
	//! The kept rows end with _row_id and _last_updated_sequence_number
	auto column_count = input.ColumnCount();
	if (input.size() && (VectorOperations::HasNull(input.data[column_count - 2]) ||
	                     VectorOperations::HasNull(input.data[column_count - 1]))) {
		throw InvalidInputException("Copy-on-write %s cannot preserve uncommitted row lineage. "
		                            "Commit the earlier changes to this table before running the %s.",
		                            statement, statement);
	}
	chunk.Reference(input);
	return OperatorResultType::NEED_MORE_INPUT;
}

string IcebergCopyOnWriteLineageCheck::GetName() const {
	return "ICEBERG_COPY_ON_WRITE_LINEAGE_CHECK";
}

//===--------------------------------------------------------------------===//
// Rewrite
//===--------------------------------------------------------------------===//
namespace {

//! SPEC: when removing a data file, writers must also remove any deletion vector that applies to it. Like a
//! merge-on-read DELETE replacing a vector, this also removes the file-scoped position delete files; partition-scoped
//! ones may still apply to other data files and stay.
void AddReplacedFile(IcebergFileRewriteInput &result, const string &file, const IcebergMultiFileList &target_files) {
	result.replaced_files.emplace_back(file);
	auto existing_deletes = target_files.GetExistingPositionalDeleteData(file);
	if (existing_deletes) {
		for (auto &delete_file : existing_deletes->source_files) {
			result.replaced_files.push_back(delete_file);
		}
	}
}

} // namespace

IcebergCopyOnWriteRewrite::IcebergCopyOnWriteRewrite(PhysicalPlan &physical_plan, IcebergTable &table,
                                                     IcebergCopyOnWriteRowCounter &touched_rows,
                                                     optional_ptr<IcebergCopyOnWriteRowCounter> updated_rows,
                                                     optional_ptr<IcebergCopyOnWriteRowCounter> merged_rows,
                                                     shared_ptr<IcebergCopyOnWriteMergeRows> merge_rows,
                                                     const IcebergMultiFileList &target_files,
                                                     unique_ptr<LogicalOperator> logical_plan)
    : IcebergFileRewrite(physical_plan, {LogicalType::BIGINT}, 1,
                         updated_rows ? IcebergWriteOperation::UPDATE : IcebergWriteOperation::COPY_ON_WRITE_DELETE),
      table(table), touched_rows(touched_rows), updated_rows(updated_rows), merged_rows(merged_rows),
      merge_rows(std::move(merge_rows)), target_files(target_files), logical_plan(std::move(logical_plan)) {
}

unique_ptr<GlobalSinkState> IcebergCopyOnWriteRewrite::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<IcebergFileRewriteGlobalState>(context, table);
}

SinkResultType IcebergCopyOnWriteRewrite::Sink(ExecutionContext &context, DataChunk &chunk,
                                               OperatorSinkInput &input) const {
	if (&children[0].get() == &touched_rows) {
		//! A whole-file DELETE feeds the counter directly into the sink. There are no COPY results to collect.
		return SinkResultType::NEED_MORE_INPUT;
	}
	return IcebergFileRewrite::Sink(context, chunk, input);
}

SourceResultType IcebergCopyOnWriteRewrite::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                            OperatorSourceInput &input) const {
	auto &state = sink_state->Cast<IcebergFileRewriteGlobalState>();
	//! An UPDATE returns the rows it updated, a DELETE the rows it removed, a MERGE what the MERGE reported
	auto count = merged_rows    ? merged_rows->GetCount()
	             : updated_rows ? updated_rows->GetCount()
	                            : GetDeletedCount(state.insert_count.load());
	chunk.data[0].Append(Value::BIGINT(NumericCast<int64_t>(count)));
	chunk.SetChildCardinality(1);
	if (merge_rows) {
		merge_rows->Reset();
	}
	return SourceResultType::FINISHED;
}

IcebergFileRewriteInput IcebergCopyOnWriteRewrite::GetRewriteInput(const IcebergFileRewriteGlobalState &state) const {
	//! Replacement rows come from this scan, so retain OVERWRITE's non-retryable policy.
	//! Without replacement files, DELETE only invalidates stable paths. Its manifest identities
	//! are rebuilt for each commit attempt, including those of files inserted in this transaction.
	IcebergFileRewriteInput result(state.added_data_files ? IcebergSnapshotOperationType::OVERWRITE
	                                                      : IcebergSnapshotOperationType::DELETE);
	//! Every live row of a touched file is written once, kept or updated, unless an UPDATE ... FROM matched a row
	//! more than once: then that row is written once per match.
	if (updated_rows && state.insert_count.load() != touched_rows.GetCount() + GetSkippedRows()) {
		throw NotImplementedException(
		    "The same row was updated multiple times - this is not (yet) supported in Iceberg. Eliminate "
		    "duplicate matches prior to running the UPDATE");
	}
	//! A MERGE writes its new rows itself, so this rewrite writes only the kept rows: touched - kept is the number
	//! of distinct positions removed. More positions than that means its actions matched a row more than once.
	if (merge_rows && merge_rows->positions.Count() != GetDeletedCount(state.insert_count.load())) {
		throw NotImplementedException(
		    "The same row was updated multiple times - this is not (yet) supported in Iceberg. Eliminate "
		    "duplicate matches prior to running the MERGE");
	}
	for (auto &file : touched_rows.GetFiles()) {
		AddReplacedFile(result, file, target_files);
	}
	for (auto &file : GetSkippedFiles()) {
		for (auto &removed : file.get().removed_files) {
			result.replaced_files.push_back(removed);
		}
	}
	return result;
}

void IcebergCopyOnWriteRewrite::StageRewrite(IcebergTransactionData &transaction_data,
                                             const IcebergFileRewriteGlobalState &state,
                                             IcebergSnapshotOperationType operation,
                                             vector<IcebergManifestEntry> &&new_entries,
                                             IcebergManifestDeletes &&replaced_files) const {
	if (!merged_rows) {
		IcebergFileRewrite::StageRewrite(transaction_data, state, operation, std::move(new_entries),
		                                 std::move(replaced_files));
		return;
	}
	//! A MERGE's rewrite joins the snapshot its actions stage
	if (operation == IcebergSnapshotOperationType::DELETE) {
		transaction_data.AddDeleteSnapshot(partitioned_manifest_entry_map_t(), std::move(replaced_files), true);
	} else {
		transaction_data.AddSnapshot(operation, std::move(new_entries), std::move(replaced_files), true);
	}
}

vector<reference<const IcebergFullyMatchedFile>> IcebergCopyOnWriteRewrite::GetSkippedFiles() const {
	vector<reference<const IcebergFullyMatchedFile>> result;
	for (auto &file : skipped_files) {
		result.push_back(file);
	}
	if (file_matches) {
		for (auto &file : file_matches->GetFullyMatchedFiles()) {
			result.push_back(file);
		}
	}
	return result;
}

idx_t IcebergCopyOnWriteRewrite::GetSkippedRows() const {
	idx_t result = 0;
	for (auto &file : GetSkippedFiles()) {
		result += file.get().live_rows;
	}
	return result;
}

idx_t IcebergCopyOnWriteRewrite::GetDeletedCount(idx_t kept) const {
	auto skipped = GetSkippedRows();
	if (touched_rows.GetFiles().empty()) {
		return skipped;
	}
	auto touched = touched_rows.GetCount();
	if (kept > touched) {
		throw InternalException("Copy-on-write: kept %llu rows of the %llu rows of the touched files", kept, touched);
	}
	return touched - kept + skipped;
}

} // namespace duckdb
