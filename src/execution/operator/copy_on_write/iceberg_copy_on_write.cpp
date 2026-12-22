#include "execution/operator/copy_on_write/iceberg_copy_on_write.hpp"
#include "execution/operator/copy_on_write/iceberg_copy_on_write_operators.hpp"

#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/column_binding_resolver.hpp"
#include "duckdb/execution/operator/join/physical_cross_product.hpp"
#include "duckdb/execution/operator/join/physical_join.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/scan/physical_column_data_scan.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/emptytableref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_merge_into.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

#include "duckdb/planner/operator/logical_set_operation.hpp"

#include "duckdb/planner/operator/logical_window.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "execution/operator/copy_on_write/iceberg_copy_on_write_merge_rows.hpp"
#include "execution/operator/iceberg_delete.hpp"
#include "execution/operator/iceberg_file_rewrite.hpp"
#include "core/deletes/iceberg_delete_data.hpp"
#include "planning/iceberg_multi_file_list.hpp"
#include "planning/iceberg_multi_file_reader.hpp"

namespace duckdb {

namespace {

//! The body of the `raw` CTE: the DELETE's own scan, reduced to the (filename, file_row_number) of each row it matches.
//! DELETE ... USING can match a row more than once; the anti join does not need the pairs to be distinct. The DELETE's
//! plan is already optimized and resolved, so it is planned as is rather than as a child of this tree.
class LogicalCopyOnWriteMatches : public LogicalExtensionOperator {
public:
	LogicalCopyOnWriteMatches(TableIndex table_index, LogicalOperator &match_plan, vector<idx_t> row_id_indexes,
	                          vector<LogicalType> row_id_types, vector<unique_ptr<Expression>> values)
	    : table_index(table_index), match_plan(match_plan), row_id_indexes(std::move(row_id_indexes)),
	      row_id_types(std::move(row_id_types)), values(std::move(values)) {
		types = GetRawTypes();
	}

	//! A leaf: its columns are bound to this index (the default binds one column only)
	TableIndex table_index;
	LogicalOperator &match_plan;
	//! The filename and file_row_number columns of match_plan, and their types
	vector<idx_t> row_id_indexes;
	vector<LogicalType> row_id_types;
	//! For an UPDATE: the new version of the row, evaluated on match_plan's output
	vector<unique_ptr<Expression>> values;

	vector<LogicalType> GetRawTypes() const {
		auto result = row_id_types;
		for (auto &value : values) {
			result.push_back(value->GetReturnType());
		}
		return result;
	}

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto &match = planner.CreatePlan(match_plan);
		vector<unique_ptr<Expression>> select_list;
		for (idx_t i = 0; i < row_id_indexes.size(); i++) {
			select_list.push_back(make_uniq<BoundReferenceExpression>(row_id_types[i], row_id_indexes[i]));
		}
		for (auto &value : values) {
			select_list.push_back(value->Copy());
		}
		auto &projection =
		    planner.Make<PhysicalProjection>(GetRawTypes(), std::move(select_list), match.estimated_cardinality);
		projection.children.push_back(match);
		return projection;
	}

	vector<ColumnBinding> GetColumnBindings() override {
		return GenerateColumnBindings(table_index, types.size());
	}

	string GetExtensionName() const override {
		return "iceberg_copy_on_write_matches";
	}

protected:
	void ResolveTypes() override {
		types = GetRawTypes();
	}
};

//! The body of the `merged` CTE for a MERGE: the planned MERGE, its one-row output (its count) added up. Every scan of
//! what its actions collected (see LogicalCopyOnWriteMergeScan) reads `merged` too, so it runs after the MERGE.
class LogicalCopyOnWriteMerged : public LogicalExtensionOperator {
public:
	LogicalCopyOnWriteMerged(TableIndex table_index, PhysicalOperator &merge_plan)
	    : table_index(table_index), merge_plan(merge_plan) {
		types = {LogicalType::BIGINT};
	}

	//! A leaf: its columns are bound to this index
	TableIndex table_index;
	PhysicalOperator &merge_plan;
	//! The MERGE's count, once planned
	optional_ptr<IcebergCopyOnWriteRowCounter> merged_rows;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto &merged = planner.Make<IcebergCopyOnWriteRowCounter>(merge_plan, optional_idx(), optional_idx(0));
		merged_rows = merged.Cast<IcebergCopyOnWriteRowCounter>();
		return merged;
	}

	vector<ColumnBinding> GetColumnBindings() override {
		return GenerateColumnBindings(table_index, types.size());
	}

	string GetExtensionName() const override {
		return "iceberg_copy_on_write_merged";
	}

protected:
	void ResolveTypes() override {
		types = {LogicalType::BIGINT};
	}
};

//! A scan of a collection the MERGE's actions fill, once the MERGE has run:
//!
//!   SELECT c.* FROM collection c, merged
//!
//! Its child is a scan of the `merged` CTE (one row): the cross product's build side, so the collection is only read
//! once the MERGE and its actions have finished.
class LogicalCopyOnWriteMergeScan : public LogicalExtensionOperator {
public:
	LogicalCopyOnWriteMergeScan(TableIndex table_index, ColumnDataCollection &collection,
	                            unique_ptr<LogicalOperator> merged)
	    : table_index(table_index), collection(collection) {
		types = collection.Types();
		children.push_back(std::move(merged));
	}

	//! Its columns are bound to this index
	TableIndex table_index;
	ColumnDataCollection &collection;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto &merged = planner.CreatePlan(*children[0]);
		auto &scan =
		    planner.Make<PhysicalColumnDataScan>(types, PhysicalOperatorType::COLUMN_DATA_SCAN, estimated_cardinality,
		                                         optionally_owned_ptr<ColumnDataCollection>(&collection));
		auto cross_types = types;
		for (auto &type : merged.GetTypes()) {
			cross_types.push_back(type);
		}
		auto &cross =
		    planner.Make<PhysicalCrossProduct>(std::move(cross_types), scan, merged, scan.estimated_cardinality);
		vector<unique_ptr<Expression>> select_list;
		for (idx_t i = 0; i < types.size(); i++) {
			select_list.push_back(make_uniq<BoundReferenceExpression>(types[i], i));
		}
		auto &projection = planner.Make<PhysicalProjection>(types, std::move(select_list), cross.estimated_cardinality);
		projection.children.push_back(cross);
		return projection;
	}

	vector<ColumnBinding> GetColumnBindings() override {
		return GenerateColumnBindings(table_index, types.size());
	}

	string GetExtensionName() const override {
		return "iceberg_copy_on_write_merge_scan";
	}

protected:
	void ResolveTypes() override {
		types = collection.Types();
	}
};

//! Counts the rows of its child (see IcebergCopyOnWriteRowCounter); its output is its child's
class LogicalCopyOnWriteRowCount : public LogicalExtensionOperator {
public:
	explicit LogicalCopyOnWriteRowCount(unique_ptr<LogicalOperator> child, optional_idx file_column = optional_idx())
	    : file_column(file_column) {
		types = child->types;
		children.push_back(std::move(child));
	}

	//! The column of the child with the filename, if the files are to be recorded too
	optional_idx file_column;
	optional_ptr<IcebergCopyOnWriteRowCounter> counter;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto &child = planner.CreatePlan(*children[0]);
		auto &result = planner.Make<IcebergCopyOnWriteRowCounter>(child, file_column);
		counter = result.Cast<IcebergCopyOnWriteRowCounter>();
		return result;
	}

	vector<ColumnBinding> GetColumnBindings() override {
		return children[0]->GetColumnBindings();
	}

	string GetExtensionName() const override {
		return "iceberg_copy_on_write_row_count";
	}

protected:
	void ResolveTypes() override {
		types = children[0]->types;
	}
};

//! See IcebergCopyOnWriteFileMatches: its child gives the (filename, file_row_number) of the matched rows, its output
//! is the filename of every touched file that is not fully matched
class LogicalCopyOnWriteFileMatches : public LogicalExtensionOperator {
public:
	LogicalCopyOnWriteFileMatches(TableIndex table_index, unique_ptr<LogicalOperator> child,
	                              vector<reference<const IcebergMultiFileList>> target_scans)
	    : table_index(table_index), target_scans(std::move(target_scans)) {
		types = {LogicalType::VARCHAR};
		children.push_back(std::move(child));
	}

	TableIndex table_index;
	vector<reference<const IcebergMultiFileList>> target_scans;
	optional_ptr<IcebergCopyOnWriteFileMatches> file_matches;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto &child = planner.CreatePlan(*children[0]);
		auto &result = planner.Make<IcebergCopyOnWriteFileMatches>(child, target_scans);
		file_matches = result.Cast<IcebergCopyOnWriteFileMatches>();
		return result;
	}

	vector<ColumnBinding> GetColumnBindings() override {
		return GenerateColumnBindings(table_index, 1);
	}

	string GetExtensionName() const override {
		return "iceberg_copy_on_write_file_matches";
	}

protected:
	void ResolveTypes() override {
		types = {LogicalType::VARCHAR};
	}
};

//! The statement's scans of the target table. A DELETE ... USING or UPDATE ... FROM can scan it more than once, also
//! at another snapshot: a data file's record count never changes, and deletes a scan did not load only make its files
//! look partly matched.
void CollectTargetScans(LogicalOperator &op, const string &table_uuid,
                        vector<reference<const IcebergMultiFileList>> &result) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		if (get.function.get_multi_file_reader == IcebergMultiFileReader::CreateInstance && get.bind_data) {
			auto &file_list = get.bind_data->Cast<MultiFileBindData>().file_list;
			if (file_list) {
				auto &files = file_list->Cast<IcebergMultiFileList>();
				if (files.GetTable() && !table_uuid.empty() &&
				    files.GetScanPlanner().GetMetadata().table_uuid == table_uuid) {
					result.push_back(files);
				}
			}
		}
	}
	for (auto &child : op.children) {
		CollectTargetScans(*child, table_uuid, result);
	}
}

//! row_number() OVER (), bound by DuckDB's binder as in `SELECT row_number() OVER ()`. It refers to no column, so it
//! can be used in any window operator.
unique_ptr<Expression> BindRowNumber(ClientContext &context) {
	auto select = make_uniq<SelectNode>();
	Parser parser(context);
	auto expressions = parser.ParseExpressionList("system.main.row_number() OVER ()");
	D_ASSERT(expressions.size() == 1);
	select->select_list.push_back(std::move(expressions[0]));
	select->from_table = make_uniq<EmptyTableRef>();
	auto binder = Binder::CreateBinder(context);
	auto bound = binder->Bind(*select);
	reference<LogicalOperator> op = *bound.plan;
	while (op.get().type != LogicalOperatorType::LOGICAL_WINDOW) {
		if (op.get().children.size() != 1) {
			throw InternalException("Copy-on-write: row_number() did not bind as a window");
		}
		op = *op.get().children[0];
	}
	auto &window = op.get().Cast<LogicalWindow>();
	D_ASSERT(window.expressions.size() == 1);
	return window.expressions[0]->Copy();
}

//! Bind `SELECT * FROM <table>`, then add virtual columns to its scan: on V3, the row lineage columns
//! `_row_id` and `_last_updated_sequence_number`, then always `filename` and `file_row_number`. They are added by
//! column id, not by name, so a table column that happens to be called `filename` cannot shadow them.
unique_ptr<LogicalOperator> BindKeepScan(Binder &binder, IcebergTableSchemaVersion &table, bool with_row_lineage) {
	auto select = make_uniq<SelectNode>();
	select->select_list.push_back(make_uniq<StarExpression>());
	auto table_ref = make_uniq<BaseTableRef>();
	table_ref->SetQualifiedName(table.ParentSchema().GetQualifiedName(table.name));
	select->from_table = std::move(table_ref);

	auto bound = binder.Bind(*select);
	auto plan = std::move(bound.plan);
	if (plan->type != LogicalOperatorType::LOGICAL_PROJECTION || plan->children.size() != 1 ||
	    plan->children[0]->type != LogicalOperatorType::LOGICAL_GET) {
		throw InternalException("Copy-on-write: expected the table scan to bind as a projection over a scan");
	}
	auto &projection = plan->Cast<LogicalProjection>();
	auto &get = plan->children[0]->Cast<LogicalGet>();
	vector<column_t> virtual_columns;
	if (with_row_lineage) {
		virtual_columns.push_back(COLUMN_IDENTIFIER_ROW_ID);
		virtual_columns.push_back(IcebergMultiFileReader::COLUMN_IDENTIFIER_LAST_SEQUENCE_NUMBER);
	}
	virtual_columns.push_back(MultiFileReader::COLUMN_IDENTIFIER_FILENAME);
	virtual_columns.push_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
	for (auto virtual_column : virtual_columns) {
		auto entry = get.virtual_columns.find(virtual_column);
		if (entry == get.virtual_columns.end()) {
			throw InternalException("Copy-on-write: the Iceberg scan does not expose virtual column %d",
			                        static_cast<int64_t>(virtual_column));
		}
		auto &column_ids = get.GetMutableColumnIds();
		column_ids.emplace_back(virtual_column);
		ColumnBinding binding(get.table_index, ProjectionIndex(column_ids.size() - 1));
		projection.expressions.push_back(
		    make_uniq<BoundColumnRefExpression>(entry->second.name, entry->second.type, binding));
	}
	if (with_row_lineage) {
		//! This scan is bound after IcebergPlannerRoutine runs, so do what it does for a scan of the lineage columns:
		//! server scan plans carry no data sequence numbers, so inherited ones need manifest-based planning.
		auto &scan_planner =
		    get.bind_data->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
		scan_planner.RequireRowIds();
		scan_planner.DisableServerSidePlanning();
	}
	return plan;
}

void MaxTableIndex(const LogicalOperator &op, idx_t &result) {
	for (auto &index : op.GetTableIndex()) {
		result = MaxValue(result, index.index);
	}
	for (auto &child : op.children) {
		MaxTableIndex(*child, result);
	}
}

unique_ptr<Expression> ColumnRef(const LogicalType &type, TableIndex table_index, idx_t column_index) {
	return make_uniq<BoundColumnRefExpression>(type, ColumnBinding(table_index, ProjectionIndex(column_index)));
}

//! See IcebergCopyOnWriteLineageCheck; its output is its child's
class LogicalCopyOnWriteLineageCheck : public LogicalExtensionOperator {
public:
	LogicalCopyOnWriteLineageCheck(unique_ptr<LogicalOperator> child, string statement)
	    : statement(std::move(statement)) {
		children.push_back(std::move(child));
	}

	string statement;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto &child = planner.CreatePlan(*children[0]);
		return planner.Make<IcebergCopyOnWriteLineageCheck>(child, statement);
	}

	vector<ColumnBinding> GetColumnBindings() override {
		return children[0]->GetColumnBindings();
	}

	string GetExtensionName() const override {
		return "iceberg_copy_on_write_lineage_check";
	}

protected:
	void ResolveTypes() override {
		types = children[0]->types;
	}
};

//! Return the target's file list when every live row of each scanned file matches. Projections preserve the rows.
//! A pushed-down filter can select only part of a file, and a dynamic filter can acquire values during execution.
optional_ptr<IcebergMultiFileList> UnfilteredTargetFiles(LogicalOperator &match_plan) {
	reference<LogicalOperator> op = match_plan;
	while (op.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
		if (op.get().children.size() != 1) {
			return nullptr;
		}
		op = *op.get().children[0];
	}
	if (op.get().type != LogicalOperatorType::LOGICAL_GET) {
		return nullptr;
	}
	auto &get = op.get().Cast<LogicalGet>();
	if (get.table_filters.HasFilters() || get.table_filters.HasMultiColumnFilters() || get.dynamic_filters ||
	    get.function.get_multi_file_reader != IcebergMultiFileReader::CreateInstance || !get.bind_data) {
		return nullptr;
	}
	auto &file_list = get.bind_data->Cast<MultiFileBindData>().file_list;
	if (!file_list) {
		return nullptr;
	}
	auto &files = file_list->Cast<IcebergMultiFileList>();
	return files.GetTable() ? &files : nullptr;
}

//! For a DELETE whose plan is its table's scan with pushed-down filters: the files whose every row the filters match,
//! as their metadata proves. A filter on the scan's filename makes it skip them before opening them, so neither the
//! scan nor the keep scan reads them, and the rewrite removes them.
vector<IcebergFullyMatchedFile> SkipFullyMatchedFiles(LogicalOperator &match_plan) {
	reference<LogicalOperator> op = match_plan;
	while (op.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
		if (op.get().children.size() != 1) {
			return {};
		}
		op = *op.get().children[0];
	}
	if (op.get().type != LogicalOperatorType::LOGICAL_GET) {
		return {};
	}
	auto &get = op.get().Cast<LogicalGet>();
	//! Rows that a filter above the scan, or a dynamic one, rejects would be counted as deleted
	if (!get.table_filters.HasFilters() || get.table_filters.HasMultiColumnFilters() || get.dynamic_filters ||
	    get.function.get_multi_file_reader != IcebergMultiFileReader::CreateInstance || !get.bind_data) {
		return {};
	}
	auto &file_list = get.bind_data->Cast<MultiFileBindData>().file_list;
	if (!file_list || !file_list->Cast<IcebergMultiFileList>().GetTable()) {
		return {};
	}
	auto &column_ids = get.GetColumnIds();
	optional_idx filename_column;
	for (idx_t i = 0; i < column_ids.size(); i++) {
		if (column_ids[i].GetPrimaryIndex() == MultiFileReader::COLUMN_IDENTIFIER_FILENAME) {
			filename_column = i;
		}
	}
	if (!filename_column.IsValid()) {
		return {};
	}
	IcebergTableFilters filters;
	for (auto &entry : get.table_filters) {
		auto &column_index = column_ids[entry.GetIndex().GetIndex()];
		//! A filter on a virtual column, such as the filename, says nothing a file's metadata can prove
		if (column_index.GetPrimaryIndex() >= get.names.size()) {
			return {};
		}
		auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "SkipFullyMatchedFiles");
		filters.PushFilter(column_index, filter.Copy());
	}
	auto matched = file_list->Cast<IcebergMultiFileList>().GetScanPlanner().GetFullyMatchedFiles(filters);
	if (matched.empty()) {
		return matched;
	}
	vector<Value> paths;
	for (auto &file : matched) {
		paths.emplace_back(file.file_path);
	}
	auto column = make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, idx_t(0));
	auto not_in = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
	not_in->GetChildrenMutable().push_back(ExpressionFilter::CreateInExpression(std::move(column), std::move(paths)));
	get.table_filters.PushFilter(ProjectionIndex(filename_column.GetIndex()),
	                             make_uniq<ExpressionFilter>(std::move(not_in)));
	return matched;
}

//! Every matched file is replaced whole. Count the scan's rows and record their filenames before projecting the
//! UPDATE's new values. A DELETE consumes the counter directly and writes no files.
PhysicalOperator &PlanWholeFileRewrite(ClientContext &context, PhysicalPlanGenerator &planner,
                                       IcebergTableSchemaVersion &table, LogicalOperator &match_plan,
                                       IcebergMultiFileList &scanned_files, idx_t filename_index,
                                       vector<unique_ptr<Expression>> values) {
	const bool is_update = !values.empty();
	auto &match = planner.CreatePlan(match_plan);
	auto &counted =
	    planner.Make<IcebergCopyOnWriteRowCounter>(match, filename_index).Cast<IcebergCopyOnWriteRowCounter>();
	auto &rewrite = planner
	                    .Make<IcebergCopyOnWriteRewrite>(table.table_info, counted, is_update ? &counted : nullptr,
	                                                     nullptr, nullptr, scanned_files, nullptr)
	                    .Cast<IcebergCopyOnWriteRewrite>();
	if (!is_update) {
		rewrite.children.push_back(counted);
		return rewrite;
	}
	vector<LogicalType> written_types;
	for (auto &value : values) {
		written_types.push_back(value->GetReturnType());
	}
	auto &written =
	    planner.Make<PhysicalProjection>(std::move(written_types), std::move(values), match.estimated_cardinality);
	written.children.push_back(counted);
	auto &metadata = table.table_info.GetMetadata();
	rewrite.PlanCopy(context, planner, metadata, written, optional_idx(),
	                 metadata.iceberg_version >= 3 ? IcebergInsertVirtualColumns::WRITE_ROW_ID_AND_SEQUENCE_NUMBER
	                                               : IcebergInsertVirtualColumns::NONE);
	return rewrite;
}

//! For a MERGE: the planned MERGE, and the rows its UPDATE and DELETE actions take
struct MergeRewrite {
	PhysicalOperator &merge_plan;
	shared_ptr<IcebergCopyOnWriteMergeRows> merge_rows;
};

//! Plans a copy-on-write DELETE (values empty), UPDATE (values: the new version of each matched row, evaluated on
//! match_plan's output) or MERGE (merge set), see IcebergCopyOnWrite
PhysicalOperator &PlanRewrite(ClientContext &context, PhysicalPlanGenerator &planner, IcebergTableSchemaVersion &table,
                              LogicalOperator &match_plan, vector<idx_t> row_id_indexes,
                              vector<LogicalType> row_id_types, vector<unique_ptr<Expression>> values,
                              optional_ptr<MergeRewrite> merge = nullptr);

} // namespace

bool IcebergCopyOnWrite::RewritesWholeFiles(LogicalOperator &match_plan) {
	return UnfilteredTargetFiles(match_plan) != nullptr;
}

PhysicalOperator &IcebergCopyOnWrite::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner,
                                                 LogicalDelete &op, IcebergTableSchemaVersion &table) {
	//! The DELETE's own scan emits the filename and file_row_number of every matching row
	vector<idx_t> row_id_indexes;
	vector<LogicalType> row_id_types;
	for (idx_t i = 0; i < 2; i++) {
		auto &ref = op.expressions[i]->Cast<BoundReferenceExpression>();
		row_id_indexes.push_back(ref.Index());
		row_id_types.push_back(ref.GetReturnType());
	}
	return PlanRewrite(context, planner, table, *op.children[0], std::move(row_id_indexes), std::move(row_id_types),
	                   {});
}

PhysicalOperator &IcebergCopyOnWrite::PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner,
                                                 LogicalUpdate &op, IcebergTableSchemaVersion &table) {
	//! An Iceberg UPDATE is bound as a delete and an insert, so its expressions give the new value of every table
	//! column, followed in the scan's output by filename and file_row_number and, on V3, _row_id (see
	//! IcebergTableSchemaVersion::GetRowIdColumns).
	auto &match_plan = *op.children[0];
	const bool with_row_lineage = table.table_info.GetMetadata().iceberg_version >= 3;
	auto match_column_count = match_plan.types.size();
	const idx_t lineage_column_count = with_row_lineage ? 1 : 0;
	if (match_column_count < 2 + lineage_column_count) {
		throw InternalException(
		    "Copy-on-write UPDATE: the scan has %llu columns, expected the row id columns at the end",
		    match_column_count);
	}
	vector<idx_t> row_id_indexes {match_column_count - lineage_column_count - 2,
	                              match_column_count - lineage_column_count - 1};
	vector<LogicalType> row_id_types {match_plan.types[row_id_indexes[0]], match_plan.types[row_id_indexes[1]]};

	auto column_types = table.GetTypes();
	if (op.columns.size() != column_types.size()) {
		throw InternalException(
		    "Copy-on-write UPDATE: expected a new value for each of the %llu table columns, got %llu",
		    column_types.size(), op.columns.size());
	}
	unordered_map<idx_t, idx_t> expression_index_by_column;
	for (idx_t i = 0; i < op.columns.size(); i++) {
		expression_index_by_column[op.columns[i].index] = i;
	}
	vector<unique_ptr<Expression>> values;
	for (idx_t column = 0; column < op.columns.size(); column++) {
		auto expression_index = expression_index_by_column.at(column);
		auto expression = op.expressions[expression_index]->Copy();
		if (expression->GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
			expression = op.bound_defaults[column]->Copy();
		}
		if (expression->GetReturnType() != column_types[column]) {
			expression = BoundCastExpression::AddCastToType(context, std::move(expression), column_types[column]);
		}
		values.push_back(std::move(expression));
	}
	if (with_row_lineage) {
		//! SPEC: an updated row keeps its _row_id, and its _last_updated_sequence_number is written as NULL, so it
		//! inherits the sequence number of the snapshot that commits the update. A row inserted earlier in this
		//! transaction has no _row_id yet; it gets one at commit, as with a merge-on-read UPDATE.
		auto row_id_index = match_column_count - 1;
		values.push_back(make_uniq<BoundReferenceExpression>(match_plan.types[row_id_index], row_id_index));
		values.push_back(make_uniq<BoundConstantExpression>(Value(LogicalType::BIGINT)));
	}
	return PlanRewrite(context, planner, table, match_plan, std::move(row_id_indexes), std::move(row_id_types),
	                   std::move(values));
}

PhysicalOperator &IcebergCopyOnWrite::PlanMerge(ClientContext &context, PhysicalPlanGenerator &planner,
                                                LogicalMergeInto &op, PhysicalOperator &plan,
                                                PhysicalOperator &merge_plan,
                                                const vector<reference<IcebergDelete>> &delete_actions,
                                                IcebergTableSchemaVersion &table) {
	op.table.Cast<IcebergTableSchemaVersion>().PrepareIcebergScanFromEntry(context);
	//! The join ends with the target's row id columns, filename and file_row_number first
	auto &input_types = plan.GetTypes();
	if (input_types.size() < op.row_id_start + 2) {
		throw InternalException("Copy-on-write MERGE: the join has %llu columns, expected the row id columns from %llu",
		                        input_types.size(), op.row_id_start);
	}
	vector<LogicalType> row_id_types {input_types[op.row_id_start], input_types[op.row_id_start + 1]};
	auto merge_rows = make_shared_ptr<IcebergCopyOnWriteMergeRows>(context, row_id_types[0], row_id_types[1]);
	//! The actions collect the rows they take instead of writing delete files
	for (auto &delete_action : delete_actions) {
		delete_action.get().copy_on_write_merge_rows = merge_rows;
	}
	MergeRewrite merge {merge_plan, std::move(merge_rows)};
	return PlanRewrite(context, planner, table, op, {}, std::move(row_id_types), {}, merge);
}

namespace {

PhysicalOperator &PlanRewrite(ClientContext &context, PhysicalPlanGenerator &planner, IcebergTableSchemaVersion &table,
                              LogicalOperator &match_plan, vector<idx_t> row_id_indexes,
                              vector<LogicalType> row_id_types, vector<unique_ptr<Expression>> values,
                              optional_ptr<MergeRewrite> merge) {
	auto &metadata = table.table_info.GetMetadata();
	//! A V3 rewrite carries each kept row's _row_id and _last_updated_sequence_number into the new files.
	//! Rows inserted in this transaction carry NULL until the commit assigns their lineage.
	const bool with_row_lineage = metadata.iceberg_version >= 3;
	const bool is_update = !values.empty();
	const string statement = merge ? "MERGE" : is_update ? "UPDATE" : "DELETE";
	if (!merge) {
		if (auto files = UnfilteredTargetFiles(match_plan)) {
			return PlanWholeFileRewrite(context, planner, table, match_plan, *files, row_id_indexes[0],
			                            std::move(values));
		}
	}
	//! An UPDATE writes the new version of every matched row, so it reads them even from fully matched files
	vector<IcebergFullyMatchedFile> skipped_files;
	if (!merge && !is_update) {
		skipped_files = SkipFullyMatchedFiles(match_plan);
	}

	//! keep: the whole table again (on V3 followed by its row lineage columns), with its filename and file_row_number
	//! as the last two columns
	auto binder = Binder::CreateBinder(context);
	auto keep = BindKeepScan(*binder, table, with_row_lineage);
	auto &keep_get = keep->children[0]->Cast<LogicalGet>();
	auto &target_files = keep_get.bind_data->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>();
	auto keep_index = keep->Cast<LogicalProjection>().table_index;
	auto column_count = keep->Cast<LogicalProjection>().expressions.size() - 2;
	vector<LogicalType> column_types;
	for (auto &expr : keep->Cast<LogicalProjection>().expressions) {
		column_types.push_back(expr->GetReturnType());
	}

	//! raw: the matched rows' filename and file_row_number, and for an UPDATE their new version, with the types of
	//! the rows the rewrite writes
	if (is_update && values.size() != column_count) {
		throw InternalException("Copy-on-write UPDATE: got %llu new values for the %llu written columns", values.size(),
		                        column_count);
	}
	//! The CTE indexes have to be distinct from any CTE in the statement's plan: they share the physical planner.
	//! A DELETE or UPDATE uses the CTEs raw and dict, a MERGE only merged, so merged takes raw's index.
	idx_t max_index = 0;
	MaxTableIndex(match_plan, max_index);
	MaxTableIndex(*keep, max_index);
	TableIndex raw_index(MaxValue(max_index + 1, binder->GenerateTableIndex().index));
	TableIndex dict_index(raw_index.index + 1);
	TableIndex merged_index = raw_index;
	vector<LogicalType> dict_types {LogicalType::VARCHAR, LogicalType::BIGINT};

	//! For a DELETE or UPDATE: raw's body and columns, and dict's body
	unique_ptr<LogicalOperator> matches;
	unique_ptr<LogicalOperator> dict;
	vector<LogicalType> raw_types;
	vector<Identifier> raw_names {"filename", "file_row_number"};
	unique_ptr<LogicalOperator> deletee;
	TableIndex deletee_index;
	unique_ptr<LogicalOperator> touched;
	TableIndex touched_index;
	//! For a MERGE: its count, and what its actions collected
	unique_ptr<LogicalOperator> merged;
	optional_ptr<LogicalCopyOnWriteMerged> merged_ref;
	if (merge) {
		//! dict and deletee are what the MERGE's actions collected: (filename, file_no) per file, (file_no,
		//! file_row_number) per removed row. match_plan is the MERGE's logical plan, used only for its table indexes.
		auto merged_body = make_uniq<LogicalCopyOnWriteMerged>(binder->GenerateTableIndex(), merge->merge_plan);
		merged_ref = merged_body.get();
		merged = std::move(merged_body);
		auto merged_scan = [&]() {
			return make_uniq<LogicalCTERef>(binder->GenerateTableIndex(), merged_index,
			                                vector<LogicalType> {LogicalType::BIGINT}, vector<Identifier> {"count"});
		};
		deletee_index = binder->GenerateTableIndex();
		deletee = make_uniq<LogicalCopyOnWriteMergeScan>(deletee_index, merge->merge_rows->positions, merged_scan());
		touched_index = binder->GenerateTableIndex();
		touched = make_uniq<LogicalCopyOnWriteMergeScan>(touched_index, merge->merge_rows->files, merged_scan());
		dict_types = merge->merge_rows->files.Types();
	} else {
		matches = make_uniq<LogicalCopyOnWriteMatches>(binder->GenerateTableIndex(), match_plan,
		                                               std::move(row_id_indexes), row_id_types, std::move(values));
		raw_types = matches->types;
		for (idx_t i = 2; i < raw_types.size(); i++) {
			raw_names.emplace_back("value" + to_string(i - 2));
		}
	}
	auto raw_ref = [&]() {
		return make_uniq<LogicalCTERef>(binder->GenerateTableIndex(), raw_index, raw_types, raw_names);
	};
	auto dict_ref = [&]() {
		return make_uniq<LogicalCTERef>(binder->GenerateTableIndex(), dict_index, dict_types,
		                                vector<Identifier> {"filename", "file_no"});
	};

	optional_ptr<LogicalCopyOnWriteFileMatches> file_matches_ref;
	if (!merge) {
		//! dict: SELECT filename, row_number() OVER () AS file_no FROM (SELECT DISTINCT filename FROM raw), one row per
		//! touched file. With the target's scans at hand, the touched files whose every live row matched are left out:
		//! the keep scan does not read them.
		vector<reference<const IcebergMultiFileList>> target_scans;
		CollectTargetScans(match_plan, metadata.table_uuid, target_scans);
		auto paths_ref = raw_ref();
		auto paths_ref_index = paths_ref->table_index;
		auto paths_index = binder->GenerateTableIndex();
		vector<unique_ptr<Expression>> paths_list;
		paths_list.push_back(ColumnRef(row_id_types[0], paths_ref_index, 0));
		if (!target_scans.empty()) {
			paths_list.push_back(ColumnRef(row_id_types[1], paths_ref_index, 1));
		}
		auto paths = make_uniq<LogicalProjection>(paths_index, std::move(paths_list));
		paths->AddChild(std::move(paths_ref));
		unique_ptr<LogicalOperator> distinct_paths;
		TableIndex distinct_index = paths_index;
		if (target_scans.empty()) {
			vector<unique_ptr<Expression>> distinct_targets;
			distinct_targets.push_back(ColumnRef(row_id_types[0], paths_index, 0));
			distinct_paths = make_uniq<LogicalDistinct>(std::move(distinct_targets), DistinctType::DISTINCT);
			distinct_paths->AddChild(std::move(paths));
		} else {
			distinct_index = binder->GenerateTableIndex();
			auto file_matches =
			    make_uniq<LogicalCopyOnWriteFileMatches>(distinct_index, std::move(paths), std::move(target_scans));
			file_matches_ref = file_matches.get();
			distinct_paths = std::move(file_matches);
		}
		auto window_index = binder->GenerateTableIndex();
		auto numbering = make_uniq<LogicalWindow>(window_index);
		numbering->expressions.push_back(BindRowNumber(context));
		numbering->AddChild(std::move(distinct_paths));
		vector<unique_ptr<Expression>> dict_list;
		dict_list.push_back(ColumnRef(row_id_types[0], distinct_index, 0));
		dict_list.push_back(ColumnRef(dict_types[1], window_index, 0));
		dict = make_uniq<LogicalProjection>(binder->GenerateTableIndex(), std::move(dict_list));
		dict->AddChild(std::move(numbering));

		//! deletee: SELECT dict.file_no, raw.file_row_number FROM raw JOIN dict USING (filename). dict, one row per
		//! file, is the build side.
		auto deletee_raw = raw_ref();
		auto deletee_raw_index = deletee_raw->table_index;
		auto deletee_dict = dict_ref();
		auto deletee_dict_index = deletee_dict->table_index;
		auto numbering_join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
		numbering_join->conditions.emplace_back(ColumnRef(row_id_types[0], deletee_raw_index, 0),
		                                        ColumnRef(dict_types[0], deletee_dict_index, 0),
		                                        ExpressionType::COMPARE_EQUAL);
		numbering_join->AddChild(std::move(deletee_raw));
		numbering_join->AddChild(std::move(deletee_dict));
		deletee_index = binder->GenerateTableIndex();
		vector<unique_ptr<Expression>> deletee_list;
		deletee_list.push_back(ColumnRef(dict_types[1], deletee_dict_index, 1));
		deletee_list.push_back(ColumnRef(row_id_types[1], deletee_raw_index, 1));
		deletee = make_uniq<LogicalProjection>(deletee_index, std::move(deletee_list));
		deletee->AddChild(std::move(numbering_join));

		auto touched_dict = dict_ref();
		touched_index = touched_dict->table_index;
		touched = std::move(touched_dict);
	}

	//! keep JOIN dict ON keep.filename = dict.filename: dict has each file once, so this only adds the file number to
	//! the rows of the touched files
	auto touched_join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
	touched_join->conditions.emplace_back(ColumnRef(row_id_types[0], keep_index, column_count),
	                                      ColumnRef(dict_types[0], touched_index, 0), ExpressionType::COMPARE_EQUAL);
	touched_join->AddChild(std::move(keep));
	//! Record the distinct filenames on the build side so the keep scan can skip every untouched file.
	auto touched_files = make_uniq<LogicalCopyOnWriteRowCount>(std::move(touched), 0);
	auto &touched_files_ref = *touched_files;
	touched_join->AddChild(std::move(touched_files));
	keep_get.dynamic_filters = make_shared_ptr<DynamicTableFilterSet>();

	//! ANTI JOIN deletee ON dict.file_no = deletee.file_no AND keep.file_row_number = deletee.file_row_number
	auto anti_join = make_uniq<LogicalComparisonJoin>(JoinType::ANTI);
	anti_join->conditions.emplace_back(ColumnRef(dict_types[1], touched_index, 1),
	                                   ColumnRef(dict_types[1], deletee_index, 0), ExpressionType::COMPARE_EQUAL);
	anti_join->conditions.emplace_back(ColumnRef(row_id_types[1], keep_index, column_count + 1),
	                                   ColumnRef(row_id_types[1], deletee_index, 1), ExpressionType::COMPARE_EQUAL);
	//! count the rows of the touched files, before the anti join removes the deleted ones, and record the files:
	//! every file of dict has a live row here, including a file whose rows are all deleted
	auto touched_rows = make_uniq<LogicalCopyOnWriteRowCount>(std::move(touched_join), column_count);
	auto &touched_rows_ref = *touched_rows;
	anti_join->AddChild(std::move(touched_rows));
	anti_join->AddChild(std::move(deletee));

	//! SELECT keep.*
	vector<unique_ptr<Expression>> keep_list;
	for (idx_t i = 0; i < column_count; i++) {
		keep_list.push_back(ColumnRef(column_types[i], keep_index, i));
	}
	unique_ptr<LogicalOperator> rows = make_uniq<LogicalProjection>(binder->GenerateTableIndex(), std::move(keep_list));
	rows->AddChild(std::move(anti_join));
	//! An earlier V3 snapshot in this transaction will assign any lineage that still reads NULL. Only the kept rows
	//! must have theirs: an updated row's sequence number is NULL on purpose.
	auto &transaction_data = table.table_info.transaction_data;
	if (with_row_lineage && transaction_data && transaction_data->has_pending_v3_snapshot) {
		rows = make_uniq<LogicalCopyOnWriteLineageCheck>(std::move(rows), statement);
	}

	//! For an UPDATE: UNION ALL SELECT <new values> FROM raw, counted
	optional_ptr<LogicalCopyOnWriteRowCount> updated_rows_ref;
	if (is_update) {
		auto updated_raw = raw_ref();
		auto updated_raw_index = updated_raw->table_index;
		vector<unique_ptr<Expression>> updated_list;
		for (idx_t i = 0; i < column_count; i++) {
			updated_list.push_back(ColumnRef(raw_types[2 + i], updated_raw_index, 2 + i));
		}
		auto updated = make_uniq<LogicalProjection>(binder->GenerateTableIndex(), std::move(updated_list));
		updated->AddChild(std::move(updated_raw));
		auto updated_rows = make_uniq<LogicalCopyOnWriteRowCount>(std::move(updated));
		updated_rows_ref = updated_rows.get();
		rows = make_uniq<LogicalSetOperation>(binder->GenerateTableIndex(), column_count, std::move(rows),
		                                      std::move(updated_rows), LogicalOperatorType::LOGICAL_UNION, true);
	}

	//! The statement's plan is resolved already; only the new operators above the raw CTE body need it.
	ColumnBindingResolver rows_resolver;
	rows_resolver.VisitOperator(*rows);
	unique_ptr<LogicalOperator> plan;
	if (merge) {
		plan = make_uniq<LogicalMaterializedCTE>("merged", merged_index, 1, std::move(merged), std::move(rows),
		                                         CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
	} else {
		ColumnBindingResolver dict_resolver;
		dict_resolver.VisitOperator(*dict);
		auto with_dict = make_uniq<LogicalMaterializedCTE>("dict", dict_index, 2, std::move(dict), std::move(rows),
		                                                   CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
		plan = make_uniq<LogicalMaterializedCTE>("raw", raw_index, raw_types.size(), std::move(matches),
		                                         std::move(with_dict), CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
	}
	plan->ResolveOperatorTypes();
	auto &rows_plan = planner.CreatePlan(*plan);
	if (rows_plan.GetTypes().size() != column_count) {
		throw InternalException("Copy-on-write %s: the planned rows have %llu columns, expected %llu", statement,
		                        rows_plan.GetTypes().size(), column_count);
	}
	if (!touched_files_ref.counter || !touched_rows_ref.counter || (updated_rows_ref && !updated_rows_ref->counter) ||
	    (merge && !merged_ref->merged_rows) || (file_matches_ref && !file_matches_ref->file_matches)) {
		throw InternalException("Copy-on-write %s: the rows are not counted", statement);
	}
	touched_files_ref.counter->keep_filters = keep_get.dynamic_filters;
	//! BindKeepScan appends filename and file_row_number to the scan's requested columns.
	touched_files_ref.counter->keep_filename = ProjectionIndex(keep_get.GetColumnIds().size() - 2);

	//! Use the same replacement-file writer and snapshot staging as maintenance rewrites.
	auto &rewrite =
	    planner
	        .Make<IcebergCopyOnWriteRewrite>(table.table_info, *touched_rows_ref.counter,
	                                         updated_rows_ref ? updated_rows_ref->counter : nullptr,
	                                         merge ? merged_ref->merged_rows : nullptr,
	                                         merge ? merge->merge_rows : nullptr, target_files, std::move(plan))
	        .Cast<IcebergCopyOnWriteRewrite>();
	rewrite.skipped_files = std::move(skipped_files);
	rewrite.file_matches = file_matches_ref ? file_matches_ref->file_matches : nullptr;
	rewrite.PlanCopy(context, planner, metadata, rows_plan, optional_idx(),
	                 with_row_lineage ? IcebergInsertVirtualColumns::WRITE_ROW_ID_AND_SEQUENCE_NUMBER
	                                  : IcebergInsertVirtualColumns::NONE);
	return rewrite;
}

} // namespace

} // namespace duckdb
