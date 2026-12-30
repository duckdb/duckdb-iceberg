#include "execution/scan/iceberg_task_executor.hpp"

#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "execution/scan/iceberg_metadata_scan.hpp"
#include "planning/iceberg_multi_file_reader.hpp"
#include "planning/pruning/iceberg_file_pruner.hpp"
#include "planning/pruning/iceberg_table_filter.hpp"
#include "function/scan_planning/iceberg_row_filter.hpp"
#include "iceberg_logging.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/execution/partition_info.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"

namespace duckdb {

IcebergTaskExecutionContext::IcebergTaskExecutionContext(IcebergTableMetadata metadata_p, int32_t schema_id,
                                                         IcebergOptions options_p, IcebergFileSecret file_secret_p)
    : metadata(std::move(metadata_p)), schema(metadata.GetSchemaFromId(schema_id)), options(std::move(options_p)),
      file_secret(std::move(file_secret_p)) {
}

namespace {

struct IcebergParquetTaskLocalState : public LocalTableFunctionState {
	unique_ptr<LocalTableFunctionState> scanner;
	//! Holds the reader's finalized rows, including predicate-only columns, for residual filtering.
	//! After filtering, only the requested output columns are referenced into the result chunk.
	DataChunk chunk;
	unique_ptr<ExpressionExecutor> filter;
	SelectionVector selection {STANDARD_VECTOR_SIZE};
};

struct IcebergTaskScanInfo : public TableFunctionInfo {
	shared_ptr<IcebergTaskExecutionContext> execution;
	vector<IcebergFileScanTask> tasks;
	//! Whether any task carries its data file's partition tuple (partition_values), by which the scan's filters may
	//! skip the file before it is opened (IcebergTaskFileList::DynamicFilterPushdown).
	bool has_partition_values = false;
};

//! The data files of a list of scan tasks, each with the index of its task in IcebergTaskScanInfo::tasks. The scan's
//! filters, static ones and the runtime filters of joins alike, reach the list before any file is opened
//! (MultiFileFunction::MultiFileInitGlobal). A file whose task carries its partition tuple is dropped from the list
//! then if the filters reject the tuple, by the test iceberg_scan's planner applies to the same values from the
//! manifests (IcebergFilePruner::PartitionMatchesFilter), and is never opened. A task without the tuple is always
//! kept: its partition_constants are only defaults for columns its file lacks. The kept files keep their tasks, so
//! the reader still finds each file's task when the list is shorter than the task list
//! (IcebergTaskReader::InitializeReader).
class IcebergTaskFileList : public SimpleMultiFileList {
public:
	IcebergTaskFileList(shared_ptr<TableFunctionInfo> info_p, vector<OpenFileInfo> files, vector<idx_t> task_indexes_p)
	    : SimpleMultiFileList(std::move(files)), info(std::move(info_p)), task_indexes(std::move(task_indexes_p)) {
		if (paths.size() != task_indexes.size()) {
			throw InternalException("Iceberg task file list has %llu files for %llu tasks", paths.size(),
			                        task_indexes.size());
		}
	}

	const IcebergFileScanTask &GetTask(idx_t file_list_idx) const {
		auto &tasks = info->Cast<IcebergTaskScanInfo>().tasks;
		if (file_list_idx >= task_indexes.size() || task_indexes[file_list_idx] >= tasks.size()) {
			throw InternalException("Missing Iceberg task for file-list index %llu", file_list_idx);
		}
		return tasks[task_indexes[file_list_idx]];
	}

	unique_ptr<MultiFileList> DynamicFilterPushdown(MultiFileDynamicPushdownInfo &pushdown_info) const override {
		auto &filters = pushdown_info.filters;
		auto &scan_info = info->Cast<IcebergTaskScanInfo>();
		if (!scan_info.has_partition_values || !filters.HasFilters() || paths.empty()) {
			return nullptr;
		}
		auto &schema = scan_info.execution->schema;
		//! The filters by table column, as IcebergMultiFileList::PushdownInternal collects them for iceberg_scan.
		IcebergTableFilters table_filters;
		for (auto &entry : filters) {
			auto projection_index = entry.GetIndex().GetIndex();
			if (projection_index >= pushdown_info.column_indexes.size()) {
				continue;
			}
			auto &column_index = pushdown_info.column_indexes[projection_index];
			if (column_index.IsVirtualColumn() || column_index.GetPrimaryIndex() >= schema.columns.size() ||
			    table_filters.TryGetFilterByColumnIndex(column_index)) {
				continue;
			}
			//! Every pushed filter is an expression filter; should one not be, it only prunes nothing.
			if (entry.Filter().filter_type != TableFilterType::EXPRESSION_FILTER) {
				continue;
			}
			auto &filter =
			    ExpressionFilter::GetExpressionFilter(entry.Filter(), "IcebergTaskFileList::DynamicFilterPushdown");
			table_filters.PushFilter(column_index, filter.Copy());
		}
		if (!table_filters.HasFilters()) {
			return nullptr;
		}
		auto &context = pushdown_info.context;
		IcebergFilePruner pruner(context, scan_info.execution->metadata, schema, table_filters);
		vector<OpenFileInfo> kept_files;
		vector<idx_t> kept_tasks;
		for (idx_t i = 0; i < paths.size(); i++) {
			auto &task = GetTask(i);
			if (!task.partition_values.empty() &&
			    !pruner.PartitionMatchesFilter(task.partition_spec_id, task.partition_values, task.file_path)) {
				continue;
			}
			kept_files.push_back(paths[i]);
			kept_tasks.push_back(task_indexes[i]);
		}
		if (kept_files.size() == paths.size()) {
			return nullptr;
		}
		DUCKDB_LOG(context, IcebergLogType, "Iceberg scan tasks filter pushdown kept %llu of %llu data files",
		           kept_files.size(), paths.size());
		return make_uniq<IcebergTaskFileList>(info, std::move(kept_files), std::move(kept_tasks));
	}

	unique_ptr<MultiFileList> Copy() const override {
		return make_uniq<IcebergTaskFileList>(info, paths, task_indexes);
	}

private:
	//! Owns the tasks the indexes refer to.
	shared_ptr<TableFunctionInfo> info;
	vector<idx_t> task_indexes;
};

//! The ordinary reader owns mapping, read-ahead and chunk finalization. Only its planner-facing
//! binding and task lookup are replaced for an already materialized list of Iceberg file tasks.
struct IcebergTaskReader : public IcebergMultiFileReader {
	explicit IcebergTaskReader(shared_ptr<TableFunctionInfo> info) : IcebergMultiFileReader(std::move(info)) {
	}

	static unique_ptr<MultiFileReader> CreateInstance(const BoundTableFunction &function) {
		return make_uniq<IcebergTaskReader>(function.function_info);
	}

	shared_ptr<MultiFileList> CreateFileList(ClientContext &, const vector<string> &, const FileGlobInput &) override {
		auto &info = function_info->Cast<IcebergTaskScanInfo>();
		vector<OpenFileInfo> files;
		vector<idx_t> task_indexes;
		files.reserve(info.tasks.size());
		task_indexes.reserve(info.tasks.size());
		for (idx_t i = 0; i < info.tasks.size(); i++) {
			auto file = IcebergMultiFileReader::FileInfo(info.tasks[i]);
			info.execution->file_secret.Apply(file);
			files.push_back(std::move(file));
			task_indexes.push_back(i);
		}
		return make_shared_ptr<IcebergTaskFileList>(function_info, std::move(files), std::move(task_indexes));
	}

	bool Bind(MultiFileOptions &, MultiFileList &, vector<LogicalType> &types, vector<Identifier> &names,
	          MultiFileReaderBindData &bind) override {
		auto &info = function_info->Cast<IcebergTaskScanInfo>();
		for (auto &column : info.execution->schema.columns) {
			types.push_back(column->type);
			names.emplace_back(column->name);
			bind.schema.push_back(column->GetMultiFileColumnDefinition());
		}
		QueryResult::DeduplicateColumns(names);
		for (idx_t i = 0; i < names.size(); i++) {
			bind.schema[i].name = names[i];
		}
		bind.mapping = MultiFileColumnMappingMode::BY_FIELD_ID;
		return true;
	}

	ReaderInitializeType InitializeReader(MultiFileReaderData &reader_data, const MultiFileBindData &bind,
	                                      const vector<MultiFileColumnDefinition> &columns,
	                                      const vector<ColumnIndex> &column_ids, optional_ptr<TableFilterSet> filters,
	                                      ClientContext &context, MultiFileGlobalState &gstate) override {
		auto &info = function_info->Cast<IcebergTaskScanInfo>();
		//! The index is into the list being scanned, which the filters may have shortened (DynamicFilterPushdown).
		auto task_list = dynamic_cast<const IcebergTaskFileList *>(&gstate.file_list);
		if (!task_list) {
			throw InternalException("iceberg_scan_tasks is scanning a file list that its reader did not create");
		}
		auto &task = task_list->GetTask(reader_data.reader->file_list_idx.GetIndex());
		auto &execution = *info.execution;
		IcebergDeleteExecutionContext delete_context {context,
		                                              FileSystem::GetFileSystem(context),
		                                              execution.metadata.location,
		                                              execution.options,
		                                              execution.metadata,
		                                              execution.file_secret};
		auto deletes = execution.deletes.ProcessDeletes(delete_context, task.original_file_path, task.delete_files);
		//! InitializeTaskReader resolves physical fields and fallback partition constants before
		//! CreateMapping evaluates these filters. A rejected constant skips the data read safely;
		//! testing task.partition_constants before resolving the file schema could discard real values.
		//! Only a task's partition tuple (partition_values), the manifests' own values, skips its file before
		//! it is opened, in IcebergTaskFileList::DynamicFilterPushdown.
		return InitializeTaskReader(reader_data, bind, columns, column_ids, filters, context, gstate,
		                            execution.metadata.GetSchemas(), execution.metadata.mappings, std::move(deletes),
		                            task.partition_constants);
	}
};

static bool MetadataTaskEligible(const IcebergTaskExecutionContext &execution, const IcebergFileScanTask &task,
                                 const vector<ColumnIndex> &columns,
                                 optional_ptr<const Expression> row_filter = nullptr) {
	if (!task.delete_files.empty() || task.record_count < 0 ||
	    (row_filter && (!row_filter->IsConsistent() || row_filter->CanThrow()))) {
		return false;
	}
	return IcebergMetadataScan::ColumnsEligible(execution.metadata, execution.schema, task, columns);
}

static bool MetadataFiltersMatch(ClientContext &context, const IcebergTaskExecutionContext &execution,
                                 const IcebergFileScanTask &task, const vector<ColumnIndex> &columns,
                                 const TableFilterSet &filters, optional_ptr<const Expression> row_filter,
                                 const vector<ColumnIndex> &row_filter_columns) {
	for (auto &entry : filters) {
		auto constant = IcebergMetadataScan::TryGetConstant(execution.metadata, execution.schema, task,
		                                                    columns[entry.GetIndex().GetIndex()]);
		D_ASSERT(constant);
		auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "MetadataFiltersMatch");
		if (!filter.EvaluateWithConstant(context, *constant)) {
			return false;
		}
	}
	if (row_filter) {
		DataChunk input;
		for (auto &column : row_filter_columns) {
			auto constant = IcebergMetadataScan::TryGetConstant(execution.metadata, execution.schema, task, column);
			D_ASSERT(constant);
			input.data.emplace_back(*constant, count_t(1));
		}
		input.SetChildCardinality(1);
		ExpressionExecutor executor(context, *row_filter);
		SelectionVector selection(1);
		if (!executor.SelectExpression(input, selection)) {
			return false;
		}
	}
	return true;
}

static vector<vector<ColumnIndex>> RewriteMetadataRowFilters(vector<unique_ptr<Expression>> &row_filters) {
	vector<vector<ColumnIndex>> result(row_filters.size());
	for (idx_t filter_index = 0; filter_index < row_filters.size(); filter_index++) {
		auto &row_filter = row_filters[filter_index];
		if (!row_filter) {
			continue;
		}
		auto &columns = result[filter_index];
		ExpressionIterator::VisitExpressionClassMutable(
		    row_filter, ExpressionClass::BOUND_COLUMN_REF, [&](unique_ptr<Expression> &expr) {
			    auto column = ColumnIndex(expr->Cast<BoundColumnRefExpression>().Binding().column_index.GetIndex());
			    idx_t index = 0;
			    for (; index < columns.size(); index++) {
				    if (columns[index] == column) {
					    break;
				    }
			    }
			    if (index == columns.size()) {
				    columns.push_back(column);
			    }
			    expr = make_uniq<BoundReferenceExpression>(expr->GetReturnType(), index);
		    });
	}
	return result;
}

struct IcebergMetadataTaskLocalState : public LocalTableFunctionState {
	optional_idx task_index;
	idx_t emitted = 0;
};

class IcebergMetadataTaskExecutor final : public IcebergTaskExecutor {
public:
	IcebergMetadataTaskExecutor(ClientContext &context, shared_ptr<IcebergTaskExecutionContext> execution,
	                            vector<IcebergFileScanTask> tasks, vector<ColumnIndex> column_indexes,
	                            vector<bool> task_matches, const char *log_source, vector<idx_t> output_columns);

	unique_ptr<LocalTableFunctionState> InitializeLocal(ExecutionContext &context) override;
	bool Read(ClientContext &context, LocalTableFunctionState &local, DataChunk &output) override;
	OperatorPartitionData GetPartitionData(ClientContext &context, LocalTableFunctionState &local,
	                                       const OperatorPartitionInfo &partition_info) const override;

private:
	shared_ptr<IcebergTaskExecutionContext> execution;
	vector<IcebergFileScanTask> tasks;
	vector<ColumnIndex> column_indexes;
	vector<idx_t> output_columns;
	vector<bool> task_matches;
	atomic<idx_t> next_task {0};
};

class IcebergParquetTaskExecutor final : public IcebergTaskExecutor {
public:
	IcebergParquetTaskExecutor(ClientContext &context, shared_ptr<IcebergTaskExecutionContext> execution,
	                           vector<IcebergFileScanTask> tasks, vector<ColumnIndex> column_indexes,
	                           const TableFilterSet &table_filters, unique_ptr<Expression> row_filter,
	                           vector<idx_t> projection_ids, const char *log_source);
	~IcebergParquetTaskExecutor() override;

	unique_ptr<LocalTableFunctionState> InitializeLocal(ExecutionContext &context) override;
	bool Read(ClientContext &context, LocalTableFunctionState &local, DataChunk &output) override;
	OperatorPartitionData GetPartitionData(ClientContext &context, LocalTableFunctionState &local,
	                                       const OperatorPartitionInfo &partition_info) const override;

private:
	//! Reverse destruction order releases the global scanner before bind data and
	//! the function info that owns the task and shared execution context.
	TableFunction function;
	unique_ptr<FunctionData> bind;
	vector<ColumnIndex> column_indexes;
	vector<column_t> output_columns;
	vector<LogicalType> scan_types;
	unique_ptr<Expression> row_filter;
	//! Descriptor filters are added to a private copy of the invocation's table filters.
	unique_ptr<TableFilterSet> filters;
	unique_ptr<GlobalTableFunctionState> global;
};

} // namespace

IcebergParquetTaskExecutor::IcebergParquetTaskExecutor(
    ClientContext &context, shared_ptr<IcebergTaskExecutionContext> execution, vector<IcebergFileScanTask> tasks,
    vector<ColumnIndex> column_indexes_p, const TableFilterSet &table_filters, unique_ptr<Expression> row_filter_p,
    vector<idx_t> projection_ids, const char *log_source)
    : column_indexes(std::move(column_indexes_p)), row_filter(std::move(row_filter_p)), filters(table_filters.Copy()) {
	if (tasks.empty()) {
		throw InternalException("IcebergTaskExecutor requires at least one file task");
	}
	DUCKDB_LOG(context, IcebergLogType, "Iceberg %s executor mode=%s task_count=%llu", log_source,
	           tasks.size() > 1 ? "multi_file" : "single_file", tasks.size());

	auto info = make_shared_ptr<IcebergTaskScanInfo>();
	info->execution = std::move(execution);
	vector<Value> paths;
	paths.reserve(tasks.size());
	for (auto &task : tasks) {
		paths.emplace_back(task.file_path);
		info->has_partition_values = info->has_partition_values || !task.partition_values.empty();
	}
	info->tasks = std::move(tasks);
	auto path_list = Value::LIST(LogicalType::VARCHAR, std::move(paths));
	auto &entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
	    context, QualifiedName(SYSTEM_CATALOG, DEFAULT_SCHEMA, "parquet_scan"));
	function = *entry.functions.GetFunctionByArguments(context, {path_list.type()});
	function.function_info = info;
	function.get_multi_file_reader = IcebergTaskReader::CreateInstance;
	function.late_materialization = false;
	vector<Value> arguments;
	arguments.push_back(std::move(path_list));
	named_argument_map_t parameters;
	vector<LogicalType> input_types;
	vector<Identifier> input_names;
	TableFunctionRef ref;
	BoundTableFunction bound_table_function(function);
	TableFunctionBindInput bind_input(arguments, parameters, input_types, input_names, nullptr, nullptr,
	                                  bound_table_function, ref);
	vector<LogicalType> types;
	vector<Identifier> names;
	bind = function.bind(context, bind_input, types, names);
	//! The reader resolves a virtual column id through the bind data's map, as iceberg_scan's reader does
	//! (IcebergTableSchemaVersion::GetScanFunction fills it the same way).
	auto &multi_file_bind = bind->Cast<MultiFileBindData>();
	MultiFileReader::GetVirtualColumns(context, multi_file_bind.reader_bind, multi_file_bind.virtual_columns);
	multi_file_bind.virtual_columns.emplace(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER,
	                                        TableColumn("file_row_number", LogicalType::BIGINT));
	if (projection_ids.empty()) {
		for (idx_t i = 0; i < column_indexes.size(); i++) {
			output_columns.push_back(i);
		}
	} else {
		for (auto projection_id : projection_ids) {
			if (projection_id >= column_indexes.size()) {
				throw InternalException("Iceberg Parquet task projection index %llu is out of range", projection_id);
			}
			output_columns.push_back(projection_id);
		}
	}
	if (row_filter) {
		vector<ColumnIndex> schema_columns;
		for (idx_t i = 0; i < types.size(); i++) {
			schema_columns.emplace_back(i);
		}
		bool always_false;
		//! Extract scan filters while column bindings still index the full table schema.
		auto schema_filters = IcebergRowFilter::TableFilters(context, *row_filter, schema_columns, always_false);
		//! Resolve bindings like ColumnBindingResolver: column_indexes maps scan-chunk positions to schema columns.
		//! Append missing predicate columns, then replace schema bindings with references into
		//! IcebergParquetTaskLocalState::chunk. The residual ExpressionExecutor uses these positions; output_columns
		//! excludes the appended columns.
		ExpressionIterator::VisitExpressionClassMutable(
		    row_filter, ExpressionClass::BOUND_COLUMN_REF, [&](unique_ptr<Expression> &expr) {
			    auto column = expr->Cast<BoundColumnRefExpression>().Binding().column_index.GetIndex();
			    idx_t index = 0;
			    for (; index < column_indexes.size(); index++) {
				    if (column_indexes[index] == ColumnIndex(column)) {
					    break;
				    }
			    }
			    if (index == column_indexes.size()) {
				    column_indexes.emplace_back(column);
			    }
			    expr = make_uniq<BoundReferenceExpression>(expr->GetReturnType(), index);
		    });
		//! Incoming table filters already index column_indexes. Appending predicate-only columns
		//! preserves those positions. Remap descriptor filters and combine them with incoming filters.
		for (auto &entry : schema_filters) {
			for (idx_t i = 0; i < column_indexes.size(); i++) {
				if (column_indexes[i] == ColumnIndex(entry.GetIndex().GetIndex())) {
					filters->PushFilter(ProjectionIndex(i), entry.TakeFilter());
					break;
				}
			}
		}
	}
	for (auto &column : column_indexes) {
		if (column.IsVirtualColumn()) {
			auto entry = multi_file_bind.virtual_columns.find(column.GetPrimaryIndex());
			if (entry == multi_file_bind.virtual_columns.end()) {
				throw InternalException("iceberg_scan_tasks: virtual column %llu is not one the reader produces",
				                        column.GetPrimaryIndex());
			}
			scan_types.push_back(entry->second.type);
			continue;
		}
		scan_types.push_back(types[column.GetPrimaryIndex()]);
	}
	TableFunctionInitInput init(bind.get(), column_indexes, {}, filters.get());
	global = function.init_global(context, init);
}

IcebergParquetTaskExecutor::~IcebergParquetTaskExecutor() = default;

unique_ptr<LocalTableFunctionState> IcebergParquetTaskExecutor::InitializeLocal(ExecutionContext &context) {
	auto result = make_uniq<IcebergParquetTaskLocalState>();
	TableFunctionInitInput init(bind.get(), column_indexes, {}, filters.get());
	result->scanner = function.init_local(context, init, global.get());
	result->chunk.Initialize(context.client, scan_types);
	if (row_filter) {
		result->filter = make_uniq<ExpressionExecutor>(context.client, *row_filter);
	}
	return std::move(result);
}

bool IcebergParquetTaskExecutor::Read(ClientContext &context, LocalTableFunctionState &local, DataChunk &output) {
	auto &state = local.Cast<IcebergParquetTaskLocalState>();
	output.Reset();
	TableFunctionInput input(bind.get(), state.scanner.get(), global.get());
	while (true) {
		context.InterruptCheck();
		state.chunk.Reset();
		function.function(context, input, state.chunk);
		if (state.chunk.size() == 0) {
			return false;
		}
		if (state.filter) {
			auto count = state.filter->SelectExpression(state.chunk, state.selection);
			if (!count) {
				continue;
			}
			state.chunk.Slice(state.selection, count);
		}
		output.ReferenceColumns(state.chunk, output_columns);
		return true;
	}
}

OperatorPartitionData IcebergParquetTaskExecutor::GetPartitionData(ClientContext &context,
                                                                   LocalTableFunctionState &local,
                                                                   const OperatorPartitionInfo &partition_info) const {
	if (!function.get_partition_data) {
		throw InternalException("Parquet task executor has no partition-data callback");
	}
	auto &state = local.Cast<IcebergParquetTaskLocalState>();
	TableFunctionGetPartitionInput input(bind.get(), state.scanner.get(), global.get(), partition_info);
	return function.get_partition_data(context, input);
}

shared_ptr<IcebergTaskExecutor>
IcebergTaskExecutor::CreateParquet(ClientContext &context, shared_ptr<IcebergTaskExecutionContext> execution,
                                   vector<IcebergFileScanTask> tasks, vector<ColumnIndex> column_indexes,
                                   const TableFilterSet &table_filters, unique_ptr<Expression> row_filter,
                                   vector<idx_t> projection_ids, const char *log_source) {
	return make_shared_ptr<IcebergParquetTaskExecutor>(context, std::move(execution), std::move(tasks),
	                                                   std::move(column_indexes), table_filters, std::move(row_filter),
	                                                   std::move(projection_ids), log_source);
}

shared_ptr<IcebergTaskExecutor> IcebergTaskExecutor::TryCreateMetadataOnly(
    ClientContext &context, shared_ptr<IcebergTaskExecutionContext> execution, vector<IcebergFileScanTask> tasks,
    vector<ColumnIndex> column_indexes, const TableFilterSet &table_filters, vector<unique_ptr<Expression>> row_filters,
    const char *log_source, vector<idx_t> projection_ids) {
	if (tasks.empty() || tasks.size() != row_filters.size() ||
	    !IcebergMetadataScan::FiltersEligible(table_filters, column_indexes)) {
		return nullptr;
	}
	auto row_filter_columns = RewriteMetadataRowFilters(row_filters);
	vector<bool> task_matches;
	task_matches.reserve(tasks.size());
	for (idx_t task_index = 0; task_index < tasks.size(); task_index++) {
		//! Preserve the ordinary reader's descriptor contract without opening the data file.
		IcebergMultiFileReader::FileInfo(tasks[task_index]);
		if (!MetadataTaskEligible(*execution, tasks[task_index], column_indexes) ||
		    !MetadataTaskEligible(*execution, tasks[task_index], row_filter_columns[task_index],
		                          row_filters[task_index].get())) {
			return nullptr;
		}
		task_matches.push_back(MetadataFiltersMatch(context, *execution, tasks[task_index], column_indexes,
		                                            table_filters, row_filters[task_index].get(),
		                                            row_filter_columns[task_index]));
	}
	if (projection_ids.empty()) {
		projection_ids.reserve(column_indexes.size());
		for (idx_t i = 0; i < column_indexes.size(); i++) {
			projection_ids.push_back(i);
		}
	} else {
		for (auto projection_id : projection_ids) {
			if (projection_id >= column_indexes.size()) {
				throw InternalException("Iceberg metadata-only projection index %llu is out of range", projection_id);
			}
		}
	}
	return make_shared_ptr<IcebergMetadataTaskExecutor>(context, std::move(execution), std::move(tasks),
	                                                    std::move(column_indexes), std::move(task_matches), log_source,
	                                                    std::move(projection_ids));
}

IcebergMetadataTaskExecutor::IcebergMetadataTaskExecutor(ClientContext &context,
                                                         shared_ptr<IcebergTaskExecutionContext> execution_p,
                                                         vector<IcebergFileScanTask> tasks_p,
                                                         vector<ColumnIndex> column_indexes_p,
                                                         vector<bool> task_matches_p, const char *log_source,
                                                         vector<idx_t> output_columns_p)
    : execution(std::move(execution_p)), tasks(std::move(tasks_p)), column_indexes(std::move(column_indexes_p)),
      output_columns(std::move(output_columns_p)), task_matches(std::move(task_matches_p)) {
	DUCKDB_LOG(context, IcebergLogType, "Iceberg %s executor mode=metadata_only task_count=%llu", log_source,
	           tasks.size());
}

unique_ptr<LocalTableFunctionState> IcebergMetadataTaskExecutor::InitializeLocal(ExecutionContext &) {
	return make_uniq<IcebergMetadataTaskLocalState>();
}

bool IcebergMetadataTaskExecutor::Read(ClientContext &context, LocalTableFunctionState &local, DataChunk &output) {
	auto &state = local.Cast<IcebergMetadataTaskLocalState>();
	output.Reset();
	while (true) {
		context.InterruptCheck();
		if (!state.task_index.IsValid()) {
			auto task_index = next_task.fetch_add(1);
			if (task_index >= tasks.size()) {
				return false;
			}
			auto &task = tasks[task_index];
			state.task_index = task_index;
			state.emitted = 0;
			if (task.record_count == 0 || !task_matches[task_index]) {
				state.task_index = optional_idx();
				continue;
			}
		}

		auto &task = tasks[state.task_index.GetIndex()];
		auto record_count = NumericCast<idx_t>(task.record_count);
		if (state.emitted >= record_count) {
			state.task_index = optional_idx();
			continue;
		}
		auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, record_count - state.emitted);
		if (output.ColumnCount() != output_columns.size()) {
			throw InternalException("Iceberg metadata-only executor output column count changed");
		}
		for (idx_t i = 0; i < output_columns.size(); i++) {
			auto &column = column_indexes[output_columns[i]];
			if (IcebergMetadataScan::IsEmptyColumn(column)) {
				output.data[i].Reference(Value(LogicalType::BOOLEAN), count_t(count));
				continue;
			}
			auto constant = IcebergMetadataScan::TryGetConstant(execution->metadata, execution->schema, task, column);
			D_ASSERT(constant);
			output.data[i].Reference(*constant, count_t(count));
		}
		output.SetChildCardinality(count);
		state.emitted += count;
		return true;
	}
}

OperatorPartitionData IcebergMetadataTaskExecutor::GetPartitionData(ClientContext &, LocalTableFunctionState &local,
                                                                    const OperatorPartitionInfo &partition_info) const {
	auto &state = local.Cast<IcebergMetadataTaskLocalState>();
	if (!state.task_index.IsValid()) {
		throw InternalException("Iceberg metadata executor has no active task for partition data");
	}
	auto task_index = state.task_index.GetIndex();
	OperatorPartitionData result(task_index);
	auto &task = tasks[task_index];
	for (auto partition_column : partition_info.partition_columns) {
		if (partition_column >= column_indexes.size()) {
			throw InternalException("Iceberg metadata executor partition column %llu is out of range",
			                        partition_column);
		}
		auto &column = column_indexes[partition_column];
		if (IcebergMetadataScan::IsEmptyColumn(column)) {
			result.partition_data.emplace_back(Value(LogicalType::BOOLEAN));
			continue;
		}
		auto constant = IcebergMetadataScan::TryGetConstant(execution->metadata, execution->schema, task, column);
		if (!constant) {
			throw InternalException("Iceberg metadata executor lost an eligible partition constant");
		}
		result.partition_data.emplace_back(*constant);
	}
	return result;
}

} // namespace duckdb
