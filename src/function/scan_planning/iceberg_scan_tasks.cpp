#include "function/iceberg_functions.hpp"

#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/function/partition_stats.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/profiler/profiling_node.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "function/scan_planning/iceberg_scan_task_codec.hpp"
#include "execution/scan/iceberg_task_executor.hpp"
#include "function/scan_planning/iceberg_row_filter.hpp"
#include "planning/iceberg_multi_file_reader.hpp"

namespace duckdb {

using TaskCodec = IcebergScanTaskCodec;

struct IcebergScanTasksBindData : public TableFunctionData {
	TaskCodec::InputLayout layout;
	Value tasks;
	//! The rows the tasks are expected to produce, before filters (EstimateTaskRows)
	idx_t estimated_cardinality = 0;
	//! Metadata supplied as a named argument is parsed at bind. Each execution owns its delete caches.
	unique_ptr<const IcebergTableMetadata> call_metadata;
	int32_t schema_id = 0;
	Value snapshot_id {LogicalType::BIGINT};
};

enum class IcebergScanTasksExecutionMode : uint8_t { UNSELECTED, SINGLE_FILE, MULTI_FILE };

enum class IcebergScanTasksListClass : uint8_t { ALL_NULL_FILTERS, COMMON_FILTER, EQUALITY_DELETES, HETEROGENEOUS };

struct IcebergScanTasksListClassification {
	IcebergScanTasksListClass type;
	string common_filter;
	//! Whether a task has delete files, for a list of ALL_NULL_FILTERS or COMMON_FILTER
	bool has_deletes;
};

static IcebergScanTasksListClassification ClassifyTasks(ClientContext &context, const IcebergScanTasksBindData &bind,
                                                        const vector<Value> &tasks) {
	//! Field of TaskCodec::DeleteFileType(), which BindInput requires the delete files to have exactly
	constexpr idx_t DELETE_FILE_CONTENT = 2;
	//! Position delete files and deletion vectors are read once for the call and kept by its delete state however
	//! the list is read (IcebergTaskExecutionContext::deletes); a reader only holds a filter over them. An equality
	//! delete adds state for each data file that lives as long as the executor (IcebergMultiFileReaderGlobalState):
	//! for a delete file the fast filter does not take, an expression per delete row. A list with an equality
	//! delete therefore keeps the one-task-at-a-time path.
	bool has_deletes = false;
	for (auto &descriptor : tasks) {
		context.InterruptCheck();
		if (descriptor.IsNull()) {
			return {IcebergScanTasksListClass::HETEROGENEOUS, {}, false};
		}
		auto deletes = TaskCodec::ReadValue(descriptor, bind.layout, TaskCodec::DELETE_FILES, true);
		if (deletes.IsNull()) {
			return {IcebergScanTasksListClass::HETEROGENEOUS, {}, false};
		}
		for (auto &delete_file : ListValue::GetChildren(deletes)) {
			//! A descriptor that the task decoder rejects is reported when its task is reached
			if (delete_file.IsNull()) {
				return {IcebergScanTasksListClass::HETEROGENEOUS, {}, false};
			}
			auto &content = StructValue::GetChildren(delete_file)[DELETE_FILE_CONTENT];
			if (content.IsNull()) {
				return {IcebergScanTasksListClass::HETEROGENEOUS, {}, false};
			}
			if (IntegerValue::Get(content) != static_cast<int32_t>(IcebergManifestEntryContentType::POSITION_DELETES)) {
				return {IcebergScanTasksListClass::EQUALITY_DELETES, {}, false};
			}
			has_deletes = true;
		}
	}

	bool have_filter = false;
	bool first_is_null = false;
	string common_filter;
	for (auto &descriptor : tasks) {
		context.InterruptCheck();
		auto filter = TaskCodec::ReadValue(descriptor, bind.layout, TaskCodec::ROW_FILTER, true);
		if (!have_filter) {
			have_filter = true;
			first_is_null = filter.IsNull();
			if (!first_is_null) {
				common_filter = StringValue::Get(filter);
			}
			continue;
		}
		if (filter.IsNull() != first_is_null) {
			return {IcebergScanTasksListClass::HETEROGENEOUS, {}, false};
		}
		if (!first_is_null && StringValue::Get(filter) != common_filter) {
			return {IcebergScanTasksListClass::HETEROGENEOUS, {}, false};
		}
	}
	if (first_is_null) {
		return {IcebergScanTasksListClass::ALL_NULL_FILTERS, {}, has_deletes};
	}
	return {IcebergScanTasksListClass::COMMON_FILTER, std::move(common_filter), has_deletes};
}

struct IcebergScanTasksGlobalState : public GlobalTableFunctionState {
	IcebergScanTasksGlobalState(vector<ColumnIndex> column_indexes_p, optional_ptr<TableFilterSet> filters_p,
	                            bool multi_file_enabled_p)
	    : column_indexes(std::move(column_indexes_p)),
	      filters(filters_p ? filters_p->Copy() : make_uniq<TableFilterSet>()),
	      multi_file_enabled(multi_file_enabled_p) {
	}

	const vector<ColumnIndex> column_indexes;
	//! Keep finalized scan filters, including runtime join filters, alive across every file task.
	const unique_ptr<TableFilterSet> filters;
	const bool multi_file_enabled;
	mutex lock;
	idx_t next_task = 0;
	IcebergScanTasksExecutionMode execution_mode = IcebergScanTasksExecutionMode::UNSELECTED;
	string metadata_json;
	Value schema_id;
	Value snapshot_id;
	shared_ptr<IcebergTaskExecutionContext> execution;
	shared_ptr<IcebergTaskExecutor> active;
	//! Cache bound filters by SQL text for sequential execution; all tasks share the same schema.
	unordered_map<string, unique_ptr<Expression>> row_filters;
	//! Metrics of the task scans
	idx_t row_groups_scanned = 0;
	idx_t bytes_scanned = 0;
	idx_t total_row_groups_to_scan = 0;
	bool bytes_scanned_reported = false;

	idx_t MaxThreads() const override {
		return MAX_THREADS;
	}

	IcebergFileScanTask DecodeTask(ClientContext &context, const IcebergScanTasksBindData &bind,
	                               const Value &descriptor) {
		if (descriptor.IsNull()) {
			throw InvalidInputException("iceberg_scan_tasks requires non-NULL task structs");
		}
		if (bind.call_metadata) {
			if (!execution) {
				execution = make_shared_ptr<IcebergTaskExecutionContext>(bind.call_metadata->Copy(), bind.schema_id);
			}
			return TaskCodec::ReadTask(context, descriptor, bind.layout, execution->metadata, execution->schema,
			                           bind.snapshot_id);
		}
		auto schema = TaskCodec::ReadValue(descriptor, bind.layout, TaskCodec::SCHEMA_ID, true);
		auto snapshot = TaskCodec::ReadValue(descriptor, bind.layout, TaskCodec::SNAPSHOT_ID, true);
		auto metadata_value = TaskCodec::ReadValue(descriptor, bind.layout, TaskCodec::METADATA, true);
		if (metadata_value.IsNull() || schema.IsNull()) {
			throw InvalidInputException("iceberg_scan_tasks metadata and schema_id cannot be NULL");
		}
		auto json = metadata_value.CastAs(context, LogicalType::JSON());
		auto &text = StringValue::Get(json);
		if (execution) {
			if (text != metadata_json || !Value::NotDistinctFrom(schema, schema_id) ||
			    !Value::NotDistinctFrom(snapshot, snapshot_id)) {
				throw InvalidInputException(
				    "iceberg_scan_tasks requires one metadata document, schema ID, and snapshot ID");
			}
		} else {
			auto metadata =
			    TaskCodec::ReadMetadata(text, IntegerValue::Get(schema), snapshot, &bind.layout.schema_type);
			execution = make_shared_ptr<IcebergTaskExecutionContext>(std::move(metadata), IntegerValue::Get(schema));
			metadata_json = text;
			schema_id = schema;
			snapshot_id = snapshot;
		}
		return TaskCodec::ReadTask(context, descriptor, bind.layout, execution->metadata, execution->schema,
		                           snapshot_id);
	}

	unique_ptr<Expression> BindRowFilter(ClientContext &context, const IcebergScanTasksBindData &bind,
	                                     const string &sql) {
		auto entry = row_filters.find(sql);
		if (entry == row_filters.end()) {
			//! Parse and bind each distinct predicate once, even when many sequential tasks carry it.
			entry = row_filters.emplace(sql, IcebergRowFilter::Bind(context, sql, bind.layout.schema_type)).first;
		}
		//! The executor rewrites column references to scan positions, so preserve the cached expression.
		return entry->second->Copy();
	}

	// Called with lock held. Only global state advances the input and publishes executors.
	shared_ptr<IcebergTaskExecutor> GetTask(ClientContext &context, const IcebergScanTasksBindData &bind) {
		if (active || bind.tasks.IsNull()) {
			return active;
		}
		auto &tasks = ListValue::GetChildren(bind.tasks);
		if (next_task == tasks.size()) {
			return nullptr;
		}

		if (execution_mode == IcebergScanTasksExecutionMode::UNSELECTED) {
			if (!multi_file_enabled || tasks.size() < 2) {
				execution_mode = IcebergScanTasksExecutionMode::SINGLE_FILE;
			} else {
				auto classification = ClassifyTasks(context, bind, tasks);
				if (classification.type == IcebergScanTasksListClass::ALL_NULL_FILTERS ||
				    classification.type == IcebergScanTasksListClass::COMMON_FILTER) {
					execution_mode = IcebergScanTasksExecutionMode::MULTI_FILE;
					vector<IcebergFileScanTask> decoded_tasks;
					decoded_tasks.reserve(tasks.size());
					for (auto &descriptor : tasks) {
						context.InterruptCheck();
						decoded_tasks.push_back(DecodeTask(context, bind, descriptor));
					}
					unique_ptr<Expression> filter;
					if (classification.type == IcebergScanTasksListClass::COMMON_FILTER) {
						filter = IcebergRowFilter::Bind(context, classification.common_filter, bind.layout.schema_type);
					}
					next_task = tasks.size();
					active = make_shared_ptr<IcebergTaskExecutor>(context, execution, std::move(decoded_tasks),
					                                              column_indexes, *filters, std::move(filter));
					return active;
				}
				execution_mode = IcebergScanTasksExecutionMode::SINGLE_FILE;
			}
		}

		auto &descriptor = tasks[next_task];
		auto task = DecodeTask(context, bind, descriptor);
		auto sql = TaskCodec::ReadValue(descriptor, bind.layout, TaskCodec::ROW_FILTER, true);
		unique_ptr<Expression> filter;
		if (!sql.IsNull()) {
			filter = BindRowFilter(context, bind, StringValue::Get(sql));
		}
		vector<IcebergFileScanTask> single_task;
		single_task.push_back(std::move(task));
		active = make_shared_ptr<IcebergTaskExecutor>(context, execution, std::move(single_task), column_indexes,
		                                              *filters, std::move(filter));
		next_task++;
		return active;
	}

	idx_t CollectMetrics(ClientContext &context, IcebergTaskExecutor &executor, LocalTableFunctionState &scanner) {
		OperatorMetrics metrics;
		executor.GetMetrics(context, scanner, metrics);
		row_groups_scanned += metrics.row_groups_scanned;
		bytes_scanned += metrics.bytes_scanned;
		total_row_groups_to_scan += metrics.total_row_groups_to_scan;
		bytes_scanned_reported = bytes_scanned_reported || metrics.bytes_scanned_reported;
		return metrics.rows_scanned;
	}
};

struct IcebergScanTasksLocalState : public LocalTableFunctionState {
	idx_t rows_scanned = 0;
	// Release the worker's scanner before the shared task it references.
	shared_ptr<IcebergTaskExecutor> active;
	unique_ptr<LocalTableFunctionState> scanner;
};

//! The rows a task is expected to produce: its data file's record count, less the deletes that name that file alone
//! (deletion vectors and file-scoped position delete files). A position delete file shared by several data files
//! and an equality delete file say nothing about how many of this file's rows they remove, so they are not counted.
//! A task that is NULL or has no valid count is rejected when it is read; here it counts no rows.
static idx_t EstimateTaskRows(const Value &task, const TaskCodec::InputLayout &layout) {
	if (task.IsNull()) {
		return 0;
	}
	auto &fields = StructValue::GetChildren(task);
	auto &count = fields[layout.columns[TaskCodec::RECORD_COUNT]];
	if (count.IsNull() || BigIntValue::Get(count) < 0) {
		return 0;
	}
	const auto data_rows = UnsafeNumericCast<idx_t>(BigIntValue::Get(count));
	auto &path = fields[layout.columns[TaskCodec::FILE_PATH]];
	auto &deletes = fields[layout.columns[TaskCodec::DELETE_FILES]];
	if (path.IsNull() || deletes.IsNull()) {
		return data_rows;
	}
	//! Fields of TaskCodec::DeleteFileType(), which BindInput requires the delete files to have exactly
	constexpr idx_t FILE_PATH = 0;
	constexpr idx_t FILE_FORMAT = 1;
	constexpr idx_t CONTENT = 2;
	constexpr idx_t RECORD_COUNT = 4;
	constexpr idx_t REFERENCED_DATA_FILE = 6;
	auto &file_path = StringValue::Get(path);
	auto &delete_files = ListValue::GetChildren(deletes);
	unordered_set<string> counted_position_files;
	auto rows = data_rows;
	for (auto &delete_file : delete_files) {
		if (delete_file.IsNull()) {
			continue;
		}
		auto &delete_fields = StructValue::GetChildren(delete_file);
		auto &delete_path = delete_fields[FILE_PATH];
		auto &format = delete_fields[FILE_FORMAT];
		auto &content = delete_fields[CONTENT];
		auto &delete_count = delete_fields[RECORD_COUNT];
		auto &referenced = delete_fields[REFERENCED_DATA_FILE];
		if (delete_path.IsNull() || format.IsNull() || content.IsNull() ||
		    IntegerValue::Get(content) != static_cast<int32_t>(IcebergManifestEntryContentType::POSITION_DELETES) ||
		    delete_count.IsNull() || BigIntValue::Get(delete_count) < 0 || referenced.IsNull() ||
		    StringValue::Get(referenced) != file_path) {
			continue;
		}
		const auto deleted_rows = UnsafeNumericCast<idx_t>(BigIntValue::Get(delete_count));
		if (StringUtil::CIEquals(StringValue::Get(format), "puffin")) {
			// The vector includes all positional deletes for this file, including older files still in the task.
			return data_rows - MinValue(data_rows, deleted_rows);
		}
		if (delete_files.size() == 1 || counted_position_files.insert(StringValue::Get(delete_path)).second) {
			rows -= MinValue(rows, deleted_rows);
		}
	}
	return rows;
}

static unique_ptr<FunctionData> IcebergScanTasksBind(ClientContext &context, TableFunctionBindInput &input,
                                                     vector<LogicalType> &types, vector<Identifier> &names) {
	auto &tasks = input.inputs[0];
	if (tasks.type().id() != LogicalTypeId::LIST ||
	    ListType::GetChildType(tasks.type()).id() != LogicalTypeId::STRUCT) {
		throw BinderException("iceberg_scan_tasks requires a list of task structs");
	}
	auto result = make_uniq<IcebergScanTasksBindData>();
	auto &arguments = input.named_parameters;
	LogicalType call_schema;
	if (arguments.contains("metadata") || arguments.contains("schema_id") || arguments.contains("snapshot_id") ||
	    arguments.contains("schema")) {
		if (!arguments.contains("metadata") || !arguments.contains("schema_id")) {
			throw BinderException(
			    "iceberg_scan_tasks takes metadata and schema_id together, and snapshot_id and schema "
			    "only with them");
		}
		auto &metadata = arguments.at("metadata");
		auto &schema_id = arguments.at("schema_id");
		if (metadata.IsNull() || schema_id.IsNull()) {
			throw InvalidInputException("iceberg_scan_tasks metadata and schema_id cannot be NULL");
		}
		// JSON is a VARCHAR by its physical type.
		if (metadata.type().id() != LogicalTypeId::VARCHAR && metadata.type().id() != LogicalTypeId::VARIANT) {
			throw BinderException(
			    "iceberg_scan_tasks argument 'metadata' has unexpected type %s (expected JSON, VARCHAR or VARIANT)",
			    metadata.type().ToString());
		}
		auto json = metadata.CastAs(context, LogicalType::JSON());
		result->schema_id = IntegerValue::Get(schema_id);
		if (arguments.contains("snapshot_id")) {
			result->snapshot_id = arguments.at("snapshot_id");
		}
		// snapshot_id and schema, named as iceberg_scan_plan()'s columns, select nothing here: when given, they are
		// only checked against the document. (In the rows, the schema column's type also spells the scan's columns.)
		optional_ptr<const LogicalType> given_schema;
		if (arguments.contains("schema")) {
			given_schema = arguments.at("schema").type();
			if (given_schema->id() != LogicalTypeId::STRUCT) {
				throw BinderException(
				    "iceberg_scan_tasks argument 'schema' has unexpected type %s (expected a STRUCT of "
				    "the scan's columns)",
				    given_schema->ToString());
			}
		}
		// A document that does not parse, or lacks the schema or the snapshot it comes with, fails here rather than
		// at the first task.
		result->call_metadata = make_uniq<IcebergTableMetadata>(TaskCodec::ReadMetadata(
		    StringValue::Get(json), result->schema_id, result->snapshot_id, given_schema, "argument"));
		// The scan's columns are the schema schema_id selects, spelled as the document spells them.
		call_schema = TaskCodec::SchemaType(result->call_metadata->GetSchemaFromId(result->schema_id));
	}
	result->layout = TaskCodec::BindInput(ListType::GetChildType(tasks.type()),
	                                      result->call_metadata ? &call_schema : nullptr, types, names);
	result->tasks = tasks;
	//! Without an estimate the optimizer takes the scan for one row, builds every hash join on it, and so never
	//! sends it a join's runtime filters.
	if (!tasks.IsNull()) {
		//! Capped at the largest BIGINT: the optimizer takes estimates through doubles, and one of 2^64 does not
		//! convert back.
		constexpr idx_t MAX_ESTIMATE = idx_t(NumericLimits<int64_t>::Maximum());
		for (auto &task : ListValue::GetChildren(tasks)) {
			auto rows = EstimateTaskRows(task, result->layout);
			result->estimated_cardinality = rows > MAX_ESTIMATE - result->estimated_cardinality
			                                    ? MAX_ESTIMATE
			                                    : result->estimated_cardinality + rows;
		}
	}
	return std::move(result);
}

//! An estimate, not a maximum: a descriptor's record count is the caller's to state, and deletes, row filters and
//! the scan's own filters only remove rows from it. iceberg_scan, whose counts are the manifests', gives both.
static unique_ptr<NodeStatistics> IcebergScanTasksCardinality(ClientContext &, const FunctionData *bind_data) {
	auto &bind = bind_data->Cast<IcebergScanTasksBindData>();
	return make_uniq<NodeStatistics>(bind.estimated_cardinality);
}

static void IcebergScanTasksFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind = data.bind_data->Cast<IcebergScanTasksBindData>();
	auto &global = data.global_state->Cast<IcebergScanTasksGlobalState>();
	auto &local = data.local_state->Cast<IcebergScanTasksLocalState>();
	while (true) {
		context.InterruptCheck();
		if (!local.active) {
			{
				lock_guard<mutex> guard(global.lock);
				local.active = global.GetTask(context, bind);
			}
			if (!local.active) {
				return;
			}
			ThreadContext thread(context);
			ExecutionContext execution(context, thread, nullptr);
			local.scanner = local.active->InitializeLocal(execution);
		}
		if (local.active->Read(context, *local.scanner, output)) {
			return;
		}
		{
			lock_guard<mutex> guard(global.lock);
			local.rows_scanned += global.CollectMetrics(context, *local.active, *local.scanner);
			// Other workers can still drain assigned row groups from this task. Their
			// references keep it alive while global state advances to the next task.
			if (global.active == local.active) {
				global.active.reset();
			}
		}
		local.scanner.reset();
		local.active.reset();
	}
}

static void IcebergScanTasksGetMetrics(TableFunctionGetMetricsInput &input) {
	if (!input.global_state) {
		return;
	}
	auto &global = input.global_state->Cast<IcebergScanTasksGlobalState>();
	auto &metrics = input.operator_metrics;
	lock_guard<mutex> guard(global.lock);
	if (input.local_state) {
		auto &local = input.local_state->Cast<IcebergScanTasksLocalState>();
		metrics.rows_scanned = local.rows_scanned;
		//! A worker stopped early but still holds its current task
		if (local.active && local.scanner) {
			metrics.rows_scanned += global.CollectMetrics(input.context, *local.active, *local.scanner);
		}
	}
	metrics.row_groups_scanned += global.row_groups_scanned;
	global.row_groups_scanned = 0;
	metrics.bytes_scanned += global.bytes_scanned;
	global.bytes_scanned = 0;
	metrics.total_row_groups_to_scan = global.total_row_groups_to_scan;
	metrics.bytes_scanned_reported = global.bytes_scanned_reported;
}

//! For supported data files without deletes or row filters, trust the manifest record counts.
//! Only a scan decodes the metadata to validate schema IDs and partition constants.
static vector<PartitionStatistics> IcebergScanTasksGetPartitionStats(ClientContext &context,
                                                                     GetPartitionStatsInput &input) {
	auto &bind = input.bind_data->Cast<IcebergScanTasksBindData>();
	vector<PartitionStatistics> result;
	if (bind.tasks.IsNull()) {
		return result;
	}
	auto &tasks = ListValue::GetChildren(bind.tasks);
	if (tasks.empty()) {
		return result;
	}
	//! A task's record count includes the rows that its delete files remove.
	auto classification = ClassifyTasks(context, bind, tasks);
	if (classification.type != IcebergScanTasksListClass::ALL_NULL_FILTERS || classification.has_deletes) {
		return result;
	}
	int64_t total = 0;
	for (auto &descriptor : tasks) {
		context.InterruptCheck();
		auto format = TaskCodec::ReadValue(descriptor, bind.layout, TaskCodec::FILE_FORMAT, true);
		if (format.IsNull() || !IcebergMultiFileReader::SupportsDataFileFormat(StringValue::Get(format))) {
			return {};
		}
		auto record_count = TaskCodec::ReadValue(descriptor, bind.layout, TaskCodec::RECORD_COUNT, true);
		if (record_count.IsNull() || BigIntValue::Get(record_count) < 0) {
			return {};
		}
		auto count = BigIntValue::Get(record_count);
		if (!TryAddOperator::Operation(total, count, total)) {
			return {};
		}
		PartitionStatistics stats;
		stats.count = NumericCast<idx_t>(count);
		stats.count_type = CountType::COUNT_EXACT;
		result.push_back(std::move(stats));
	}
	return result;
}

//! The file virtual columns the reader can produce for any task: the data file's path as the task
//! names it, and the row's position in that file -- the row id an Iceberg positional delete refers to.
static virtual_column_map_t IcebergScanTasksVirtualColumns(ClientContext &, optional_ptr<FunctionData>) {
	virtual_column_map_t result;
	result.emplace(MultiFileReader::COLUMN_IDENTIFIER_FILENAME, TableColumn("filename", LogicalType::VARCHAR));
	result.emplace(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER,
	               TableColumn("file_row_number", LogicalType::BIGINT));
	//! Bound by a scan that needs no column, so that it reads none
	result.emplace(COLUMN_IDENTIFIER_EMPTY, TableColumn("", LogicalType::BOOLEAN));
	return result;
}

TableFunctionSet IcebergFunctions::GetIcebergScanTasksFunction() {
	TableFunction function("iceberg_scan_tasks", {LogicalType::ANY}, IcebergScanTasksFunction, IcebergScanTasksBind);
	// The tasks' shared context, once for the call rather than in every row (see IcebergScanTasksBindData): metadata
	// as JSON, VARCHAR or VARIANT and schema_id, and optionally snapshot_id and schema, a value of the STRUCT type of
	// the scan's columns, NULL or not.
	function.GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("snapshot_id", LogicalType::BIGINT)
		    .Add("schema_id", LogicalType::INTEGER)
		    .Add("metadata", LogicalType::ANY)
		    .Add("schema", LogicalType::ANY);
	});
	function.get_virtual_columns = IcebergScanTasksVirtualColumns;
	function.cardinality = IcebergScanTasksCardinality;
	function.get_partition_stats = IcebergScanTasksGetPartitionStats;
	function.get_metrics = IcebergScanTasksGetMetrics;
	function.init_global = [](ClientContext &context,
	                          TableFunctionInitInput &input) -> unique_ptr<GlobalTableFunctionState> {
		Value setting;
		bool multi_file_enabled = DEFAULT_ENABLE_MULTI_FILE_SCAN_TASKS;
		if (context.TryGetCurrentSetting(ENABLE_MULTI_FILE_SCAN_TASKS_CONFIG_VARIABLE, setting) && !setting.IsNull()) {
			multi_file_enabled = setting.GetValue<bool>();
		}
		return make_uniq<IcebergScanTasksGlobalState>(input.column_indexes, input.filters, multi_file_enabled);
	};
	function.init_local = [](ExecutionContext &, TableFunctionInitInput &,
	                         GlobalTableFunctionState *) -> unique_ptr<LocalTableFunctionState> {
		return make_uniq<IcebergScanTasksLocalState>();
	};
	function.projection_pushdown = true;
	function.filter_pushdown = true;
	// Forward single-column expression filters (including NOT IN) to the task's Parquet reader. It applies
	// the residual to rows that survive partition pruning. Throwing expressions must stay above the scan.
	function.pushdown_expression = [](ClientContext &, const LogicalGet &, Expression &expr) {
		return expr.IsConsistent() && !expr.CanThrow();
	};
	function.order_preservation_type = OrderPreservationType::NO_ORDER;
	return TableFunctionSet(function);
}

} // namespace duckdb
