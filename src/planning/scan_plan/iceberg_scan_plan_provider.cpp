#include "planning/scan_plan/iceberg_scan_plan_provider.hpp"

#include "catalog/rest/api/iceberg_expression.hpp"
#include "catalog/rest/api/iceberg_type.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/storage/table/row_group_reorderer.hpp"
#include "planning/pruning/iceberg_table_filter.hpp"
#include "planning/scan_order/iceberg_scan_order.hpp"
#include "duckdb/logging/logger.hpp"
#include "iceberg_logging.hpp"

namespace duckdb {

namespace {

enum class ScanPlanningMode : uint8_t { UNSPECIFIED, SERVER_SIDE_ONLY, CLIENT_SIDE_ONLY };

static ScanPlanningMode GetScanPlanningMode(optional_ptr<IcebergTableSchemaVersion> table) {
	if (!table) {
		return ScanPlanningMode::CLIENT_SIDE_ONLY;
	}

	auto &config = table->table_info.config;
	auto it = config.find("scan-planning-mode");
	if (it == config.end()) {
		return ScanPlanningMode::UNSPECIFIED;
	}
	auto &mode = it->second;
	if (StringUtil::CIEquals(mode, "client")) {
		return ScanPlanningMode::CLIENT_SIDE_ONLY;
	}
	if (StringUtil::CIEquals(mode, "server")) {
		return ScanPlanningMode::SERVER_SIDE_ONLY;
	}
	throw InvalidConfigurationException("Table's config 'scan-planning-mode' has unrecognized option: %s", mode);
}

} // namespace

void IcebergScanPlanProvider::GetDataFileBatch(IcebergDataFileScan &scan) {
	scan.files.clear();
	scan.next_file = 0;
	auto &cursor = scan.manifest_cursor;
	while (cursor.current_batch || TryGetNextBatch(cursor)) {
		auto &batch = *cursor.current_batch;
		if (cursor.current_batch_offset == batch.end_index || !scan.matching_manifests[batch.manifest_idx]) {
			cursor.current_batch = nullptr;
			continue;
		}
		// Cached and server-planned batches may span a whole manifest. Bind a bounded range in file order.
		auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, batch.end_index - cursor.current_batch_offset);
		scan.files.reserve(count);
		if (cursor.parquet_files) {
			auto start = cursor.current_batch_offset - batch.start_index;
			for (idx_t i = 0; i < count; i++) {
				scan.files.push_back((*cursor.parquet_files)[start + i]);
			}
		} else {
			auto &manifest = scan.manifests[batch.manifest_idx];
			for (idx_t i = 0; i < count; i++) {
				scan.files.push_back(manifest.BindEntry(cursor.current_batch_offset + i));
			}
		}
		cursor.current_batch_offset += count;
		if (cursor.current_batch_offset == batch.end_index) {
			cursor.current_batch = nullptr;
		}
		return;
	}
}

unique_ptr<IcebergScanPlanProvider> IcebergScanPlanProvider::Create(IcebergScanPlanState &shared_state,
                                                                    IcebergScanPlanContext context,
                                                                    optional_ptr<IcebergTableSchemaVersion> table_entry,
                                                                    const IcebergTableFilters &table_filters,
                                                                    const IcebergScanOrder &scan_order,
                                                                    bool server_side_planning_enabled) {
	if (!context.snapshot.snapshot) {
		return make_uniq<ClientSideScanPlanProvider>(shared_state, context);
	}

	auto scan_planning_mode = GetScanPlanningMode(table_entry);
	if (scan_planning_mode == ScanPlanningMode::UNSPECIFIED) {
		Value value;
		if (context.context.TryGetCurrentSetting("iceberg_use_server_side_scan_planning", value) && !value.IsNull() &&
		    value.type().id() == LogicalTypeId::BOOLEAN && !value.GetValue<bool>()) {
			scan_planning_mode = ScanPlanningMode::CLIENT_SIDE_ONLY;
		}
	}
	if (scan_planning_mode == ScanPlanningMode::CLIENT_SIDE_ONLY) {
		return make_uniq<ClientSideScanPlanProvider>(shared_state, context);
	}

	D_ASSERT(table_entry);
	auto &table_info = table_entry->table_info;
	auto client_plan = [&](const char *reason) {
		if (scan_planning_mode == ScanPlanningMode::SERVER_SIDE_ONLY) {
			throw BinderException("Table '%s' requires server-side scan planning, but %s", table_info.name, reason);
		}
		return make_uniq<ClientSideScanPlanProvider>(shared_state, context);
	};
	if (table_info.IsRenamed()) {
		return client_plan("the table was renamed in this transaction");
	}
	if (context.transaction_data) {
		return client_plan("the table has pending changes in this transaction");
	}
	if (context.snapshot.HasRootManifest()) {
		return client_plan("the snapshot uses a root manifest");
	}
	if (!server_side_planning_enabled) {
		return client_plan("server-side planning is disabled for this scan");
	}
	if (!table_info.catalog.supported_urls.count(IcebergServerSideScanPlanning::PLAN_ENDPOINT)) {
		return client_plan("the catalog does not advertise the plan endpoint");
	}

	rest_api_objects::PlanTableScanRequest request;
	request.snapshot_id = context.snapshot.snapshot->snapshot_id;
	request.case_sensitive = true;
	request.use_snapshot_schema = context.snapshot.snapshot->snapshot_id != context.metadata.current_snapshot_id;
	unique_ptr<rest_api_objects::Predicate> server_side_filter;
	for (auto &filter : table_filters) {
		auto primary_index = filter.first.GetPrimaryIndex();
		if (primary_index >= context.schema.columns.size()) {
			continue;
		}
		auto converted =
		    IcebergExpression::TryConvertFilter(*filter.second->expr, context.schema.columns[primary_index]->name);
		server_side_filter = IcebergExpression::AndExpression(std::move(server_side_filter), std::move(converted));
	}
	request.filter = std::move(server_side_filter);

	auto scan_order_options = scan_order.GetOptions();
	if (scan_order_options) {
		if (scan_order_options->row_limit.IsValid()) {
			request.min_rows_requested =
			    NumericCast<int64_t>(scan_order_options->row_limit.GetIndex() + scan_order_options->row_group_offset);
		}
		if (scan_order_options->column_idx.HasPrimaryIndex() &&
		    scan_order_options->column_idx.GetPrimaryIndex() < context.schema.columns.size()) {
			rest_api_objects::FieldName stats_field;
			stats_field.value = context.schema.columns[scan_order_options->column_idx.GetPrimaryIndex()]->name;
			request.stats_fields.emplace();
			request.stats_fields->push_back(std::move(stats_field));
		}
	}

	IcebergServerSideScanPlan plan;
	try {
		if (IcebergServerSideScanPlanning::Plan(context.context, table_info, std::move(request), plan)) {
			if (shared_state.Configuration().row_ids_required && context.metadata.iceberg_version >= 3) {
				// Without inspecting Parquet we cannot know whether all row IDs are
				// materialized. Fall back rather than silently replacing inherited IDs.
				for (auto &manifest : plan.data_manifests) {
					for (auto &entry : manifest.GetManifestEntries()) {
						if (!entry.data_file.HasFirstRowId()) {
							throw InvalidInputException("Server scan plan is missing first-row-id for file "
							                            "'%s', but this scan requires row IDs",
							                            entry.data_file.file_path);
						}
					}
				}
			}
			if (!plan.storage_credentials.empty()) {
				table_info.LoadCredentials(context.context,
				                           table_info.GetVendedCredentials(context.context, plan.storage_credentials));
			}
			return make_uniq<ServerSideScanPlanProvider>(std::move(plan), context.metadata, context.context);
		}
	} catch (std::exception &ex) {
		ErrorData error(ex);
		auto type = error.Type();
		if (scan_planning_mode == ScanPlanningMode::SERVER_SIDE_ONLY || type == ExceptionType::INTERRUPT ||
		    type == ExceptionType::INTERNAL || type == ExceptionType::OUT_OF_MEMORY ||
		    Exception::InvalidatesDatabase(type)) {
			throw;
		}
		context.context.InterruptCheck();
		DUCKDB_LOG_WARNING(context.context,
		                   "Scan planning failed for table '%s', falling back to client-side planning: %s",
		                   table_info.name, error.Message());
		return make_uniq<ClientSideScanPlanProvider>(shared_state, context);
	}
	return client_plan("the server declined the plan request (HTTP 406)");
}

} // namespace duckdb
