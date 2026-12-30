#include "execution/scan/iceberg_scan_executor.hpp"

#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/execution/partition_info.hpp"
#include "duckdb/function/partition_stats.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/profiler/profiling_node.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "execution/scan/iceberg_metadata_scan.hpp"
#include "execution/scan/iceberg_task_executor.hpp"
#include "iceberg_options.hpp"
#include "planning/iceberg_multi_file_list.hpp"

namespace duckdb {

namespace {

struct IcebergParquetScanCallbacks {
	table_function_t function = nullptr;
	table_function_init_global_t init_global = nullptr;
	table_function_init_local_t init_local = nullptr;
	table_function_get_partition_data_t get_partition_data = nullptr;
	table_function_get_metrics_t get_metrics = nullptr;
};

static IcebergParquetScanCallbacks parquet_scan;

struct IcebergScanGlobalState : public GlobalTableFunctionState {
	unique_ptr<GlobalTableFunctionState> parquet;

	optional_ptr<IcebergScanPlanner> planner;
	shared_ptr<IcebergTaskExecutionContext> execution;
	vector<ColumnIndex> column_indexes;
	unique_ptr<TableFilterSet> filters;
	vector<idx_t> projection_ids;
	mutex lock;
	idx_t next_task = 0;
	idx_t active_task = 0;
	shared_ptr<IcebergTaskExecutor> active;
	atomic<idx_t> parquet_files {0};

	bool UsesTaskExecutors() const {
		return execution != nullptr;
	}

	idx_t MaxThreads() const override {
		return UsesTaskExecutors() ? MAX_THREADS : parquet->MaxThreads();
	}

	shared_ptr<IcebergTaskExecutor> GetTask(ClientContext &context, idx_t &task_index) {
		if (active) {
			task_index = active_task;
			return active;
		}
		auto task = planner->GetScanTask(next_task);
		if (!task) {
			return nullptr;
		}
		active_task = next_task++;
		task_index = active_task;

		vector<IcebergFileScanTask> metadata_tasks;
		metadata_tasks.push_back(*task);
		vector<unique_ptr<Expression>> row_filters(1);
		active =
		    IcebergTaskExecutor::TryCreateMetadataOnly(context, execution, std::move(metadata_tasks), column_indexes,
		                                               *filters, std::move(row_filters), "scan", projection_ids);
		if (!active) {
			vector<IcebergFileScanTask> parquet_tasks;
			parquet_tasks.push_back(std::move(*task));
			active = IcebergTaskExecutor::CreateParquet(context, execution, std::move(parquet_tasks), column_indexes,
			                                            *filters, nullptr, projection_ids, "scan");
			parquet_files++;
		}
		return active;
	}
};

struct IcebergScanLocalState : public LocalTableFunctionState {
	shared_ptr<IcebergTaskExecutor> active;
	unique_ptr<LocalTableFunctionState> child;
	idx_t task_index = 0;
	idx_t rows_scanned = 0;
};

static bool MetadataOnlyScansEnabled(ClientContext &context) {
	Value setting;
	if (context.TryGetCurrentSetting(ENABLE_METADATA_ONLY_SCANS_CONFIG_VARIABLE, setting) && !setting.IsNull()) {
		return setting.GetValue<bool>();
	}
	return DEFAULT_ENABLE_METADATA_ONLY_SCANS;
}

static bool TryInitializeTaskExecution(ClientContext &context, TableFunctionInitInput &input,
                                       IcebergScanGlobalState &result) {
	if (!MetadataOnlyScansEnabled(context) || input.sample_options || !input.bind_data) {
		return false;
	}
	auto &bind = input.bind_data->Cast<MultiFileBindData>();
	if (!bind.file_list) {
		return false;
	}
	auto &file_list = bind.file_list->Cast<IcebergMultiFileList>();
	auto &planner = file_list.GetScanPlanner();
	vector<PartitionStatistics> scan_statistics;
	planner.GetStatistics(scan_statistics);
	if (scan_statistics.empty() ||
	    !IcebergMetadataScan::ColumnsMayUseMetadata(planner.GetMetadata(), planner.GetSchema(), input.column_indexes) ||
	    (input.filters && !IcebergMetadataScan::FiltersEligible(*input.filters, input.column_indexes))) {
		return false;
	}

	result.planner = &planner;
	result.execution = make_shared_ptr<IcebergTaskExecutionContext>(
	    planner.GetMetadata().Copy(), planner.GetSchema().schema_id, planner.GetOptions(), planner.GetFileSecret());
	result.column_indexes = input.column_indexes;
	result.filters = input.filters ? input.filters->Copy() : make_uniq<TableFilterSet>();
	result.projection_ids = input.projection_ids;
	return true;
}

static unique_ptr<GlobalTableFunctionState> IcebergScanInitGlobal(ClientContext &context,
                                                                  TableFunctionInitInput &input) {
	auto result = make_uniq<IcebergScanGlobalState>();
	if (!TryInitializeTaskExecution(context, input, *result)) {
		result->parquet = parquet_scan.init_global(context, input);
	}
	return std::move(result);
}

static unique_ptr<LocalTableFunctionState>
IcebergScanInitLocal(ExecutionContext &context, TableFunctionInitInput &input, GlobalTableFunctionState *global_state) {
	auto &global = global_state->Cast<IcebergScanGlobalState>();
	if (!global.UsesTaskExecutors()) {
		auto result = make_uniq<IcebergScanLocalState>();
		result->child = parquet_scan.init_local(context, input, global.parquet.get());
		return std::move(result);
	}
	return make_uniq<IcebergScanLocalState>();
}

static void IcebergScanFunction(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &global = input.global_state->Cast<IcebergScanGlobalState>();
	auto &local = input.local_state->Cast<IcebergScanLocalState>();
	if (!global.UsesTaskExecutors()) {
		TableFunctionInput parquet_input(input.bind_data, local.child.get(), global.parquet.get());
		parquet_input.results_execution_mode = input.results_execution_mode;
		parquet_input.interrupt_state = input.interrupt_state;
		parquet_scan.function(context, parquet_input, output);
		input.async_result = std::move(parquet_input.async_result);
		return;
	}

	while (true) {
		context.InterruptCheck();
		if (!local.active) {
			{
				lock_guard<mutex> guard(global.lock);
				local.active = global.GetTask(context, local.task_index);
			}
			if (!local.active) {
				return;
			}
			ThreadContext thread(context);
			ExecutionContext execution(context, thread, nullptr);
			local.child = local.active->InitializeLocal(execution);
		}
		if (local.active->Read(context, *local.child, output)) {
			local.rows_scanned += output.size();
			return;
		}
		{
			lock_guard<mutex> guard(global.lock);
			if (global.active == local.active) {
				global.active.reset();
			}
		}
		local.child.reset();
		local.active.reset();
	}
}

static OperatorPartitionData IcebergScanGetPartitionData(ClientContext &context,
                                                         TableFunctionGetPartitionInput &input) {
	auto &global = input.global_state->Cast<IcebergScanGlobalState>();
	auto &local = input.local_state->Cast<IcebergScanLocalState>();
	if (global.UsesTaskExecutors()) {
		if (!local.active || !local.child) {
			throw InternalException("Iceberg scan has no active task for partition data");
		}
		auto result = local.active->GetPartitionData(context, *local.child, input.partition_info);
		result.batch_index = local.task_index;
		return result;
	}
	TableFunctionGetPartitionInput parquet_input(input.bind_data, local.child.get(), global.parquet.get(),
	                                             input.partition_info);
	return parquet_scan.get_partition_data(context, parquet_input);
}

static void IcebergScanGetMetrics(TableFunctionGetMetricsInput &input) {
	auto &global = input.global_state->Cast<IcebergScanGlobalState>();
	optional_ptr<LocalTableFunctionState> child_local;
	idx_t rows_scanned = 0;
	if (input.local_state) {
		auto &local = input.local_state->Cast<IcebergScanLocalState>();
		child_local = local.child.get();
		rows_scanned = local.rows_scanned;
	}
	if (global.UsesTaskExecutors()) {
		input.operator_metrics.rows_scanned = rows_scanned;
		input.operator_metrics.AddExtraInfo("Total Files Read", std::to_string(global.parquet_files.load()));
		return;
	}
	TableFunctionGetMetricsInput parquet_input(input.context, input.bind_data, child_local, global.parquet.get(),
	                                           input.operator_metrics);
	parquet_scan.get_metrics(parquet_input);
}

} // namespace

void IcebergScanExecutor::Wrap(TableFunction &function) {
	if (!parquet_scan.function) {
		parquet_scan.function = function.function;
		parquet_scan.init_global = function.init_global;
		parquet_scan.init_local = function.init_local;
		parquet_scan.get_partition_data = function.get_partition_data;
		parquet_scan.get_metrics = function.get_metrics;
	} else {
		D_ASSERT(parquet_scan.function == function.function);
		D_ASSERT(parquet_scan.init_global == function.init_global);
		D_ASSERT(parquet_scan.init_local == function.init_local);
		D_ASSERT(parquet_scan.get_partition_data == function.get_partition_data);
		D_ASSERT(parquet_scan.get_metrics == function.get_metrics);
	}
	if (!parquet_scan.function || !parquet_scan.init_global || !parquet_scan.init_local ||
	    !parquet_scan.get_partition_data || !parquet_scan.get_metrics) {
		throw InternalException("iceberg_scan requires the Parquet multi-file execution callbacks");
	}
	function.function = IcebergScanFunction;
	function.init_global = IcebergScanInitGlobal;
	function.init_local = IcebergScanInitLocal;
	function.get_partition_data = IcebergScanGetPartitionData;
	function.get_metrics = IcebergScanGetMetrics;
}

} // namespace duckdb
