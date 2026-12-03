#include "planning/scan_plan/iceberg_scan_plan_state.hpp"
#include "planning/scan_plan/iceberg_manifest_store.hpp"
#include "planning/scan_plan/iceberg_scan_plan_provider.hpp"

namespace duckdb {

IcebergScanPlanState::IcebergScanPlanState(ClientContext &context_p, shared_ptr<IcebergScanInfo> scan_info_p,
                                           string path_p, const IcebergOptions &options_p)
    : context(context_p),
      fs(FileSystem::GetFileSystem(context)), configuration {std::move(scan_info_p), std::move(path_p), nullptr,
                                                             options_p, true} {
}

const IcebergScanConfiguration &IcebergScanPlanState::Configuration() const {
	return configuration;
}

void IcebergScanPlanState::RequireConfigurable() const {
	if (configuration_frozen) {
		throw InternalException("Cannot change Iceberg scan configuration after planning or view creation has started");
	}
}

void IcebergScanPlanState::SetScanInfo(shared_ptr<IcebergScanInfo> scan_info) {
	RequireConfigurable();
	configuration.scan_info = std::move(scan_info);
}

void IcebergScanPlanState::SetOptions(const IcebergOptions &options) {
	RequireConfigurable();
	configuration.options = options;
}

void IcebergScanPlanState::SetTable(IcebergTableSchemaVersion &table) {
	RequireConfigurable();
	configuration.table = table;
}

//! The two restrictions the planner hook asks for. A prepared statement is planned again on every EXECUTE, with the
//! bind data of the PREPARE, so the hook asks a second time, after the first plan froze the configuration: a request
//! that changes nothing is not a change.

void IcebergScanPlanState::DisableServerSidePlanning() {
	if (!configuration.server_side_planning_enabled) {
		return;
	}
	RequireConfigurable();
	configuration.server_side_planning_enabled = false;
}

void IcebergScanPlanState::RequireRowIds() {
	if (configuration.row_ids_required) {
		return;
	}
	RequireConfigurable();
	configuration.row_ids_required = true;
}

void IcebergScanPlanState::FreezeConfiguration() {
	if (!configuration.scan_info) {
		throw InternalException("Cannot start Iceberg scan planning without scan metadata");
	}
	configuration_frozen = true;
}

IcebergScanPlanState::~IcebergScanPlanState() = default;

IcebergEqualityDeleteBounds &IcebergScanPlanState::GetEqualityDeleteBounds(idx_t manifest_idx, idx_t entry_idx) {
	lock_guard<mutex> guard(equality_bounds_lock);
	auto &bounds = equality_delete_bounds[manifest_idx][entry_idx];
	if (!bounds) {
		bounds = make_uniq<IcebergEqualityDeleteBounds>();
	}
	return *bounds;
}

IcebergScanPlanProvider &IcebergScanPlanState::GetScanPlanProvider(const IcebergTableFilters &filters,
                                                                   const IcebergScanOrder &scan_order) {
	if (!scan_plan_provider) {
		FreezeConfiguration();
		auto &scan_info = *configuration.scan_info;
		// For path scans, relocation uses the table directory resolved from the caller's input.
		auto &table_base = configuration.options.allow_moved_paths && !configuration.table
		                       ? scan_info.metadata_path
		                       : scan_info.metadata.GetLocation();
		IcebergScanPlanContext plan_context {context,
		                                     fs,
		                                     scan_info.snapshot_info.HasRootManifest() ? table_base
		                                                                               : configuration.path,
		                                     configuration.options,
		                                     scan_info.snapshot_info,
		                                     scan_info.metadata,
		                                     scan_info.schema,
		                                     scan_info.transaction_data.get(),
		                                     scan_info.file_secret};
		scan_plan_provider =
		    IcebergScanPlanProvider::Create(*this, std::move(plan_context), configuration.table, filters, scan_order,
		                                    configuration.server_side_planning_enabled);
	}
	return *scan_plan_provider;
}

IcebergManifestStore &IcebergScanPlanState::GetManifestStore(IcebergScanPlanContext context) {
	FreezeConfiguration();
	if (!manifest_store) {
		manifest_store = make_uniq<IcebergManifestStore>(lock, std::move(context));
	}
	return *manifest_store;
}

} // namespace duckdb
