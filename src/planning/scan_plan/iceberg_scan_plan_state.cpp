#include "iceberg_options.hpp"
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

//! EXECUTE can reuse the bind data from PREPARE after the scan configuration has been frozen.
//! Repeating a planner request with the same value is safe.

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

void IcebergScanPlanState::RequireCompleteDeleteFiles() {
	if (configuration.complete_delete_files) {
		return;
	}
	RequireConfigurable();
	configuration.complete_delete_files = true;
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
		IcebergTableFilters unfiltered;
		scan_plan_provider = IcebergScanPlanProvider::Create(*this, std::move(plan_context), configuration.table,
		                                                     configuration.complete_delete_files ? unfiltered : filters,
		                                                     scan_order, configuration.server_side_planning_enabled);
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
