#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "common/iceberg_location.hpp"
#include "planning/scan_plan/iceberg_scan_plan_provider.hpp"
#include "planning/scan_plan/iceberg_manifest_store.hpp"
#include "common/iceberg_utils.hpp"

namespace duckdb {

ClientSideScanPlanProvider::ClientSideScanPlanProvider(IcebergScanPlanState &shared_state,
                                                       IcebergScanPlanContext context)
    : store(shared_state.GetManifestStore(std::move(context))) {
}

void ClientSideScanPlanProvider::LoadManifestList() {
	store.LoadManifestList();
}

void ClientSideScanPlanProvider::GetDataFileBatch(IcebergDataFileScan &scan) {
	IcebergScanPlanProvider::GetDataFileBatch(scan);
	if (store.pending_deletion_vectors.empty()) {
		return;
	}
	for (auto &file : scan.files) {
		auto dv = store.pending_deletion_vectors.find(IcebergLocation::DeletePathKey(file.file.file_path));
		if (dv != store.pending_deletion_vectors.end()) {
			file.deletion_vector = dv->second;
		}
	}
}

void ClientSideScanPlanProvider::AppendParquetManifestMatches(const IcebergFilePruner &pruner,
                                                              vector<bool> &matches) const {
	store.AppendParquetManifestMatches(pruner, matches);
}

optional<idx_t> ClientSideScanPlanProvider::EstimateParquetRows(const IcebergTableFilters &filters,
                                                                const vector<bool> &matches) const {
	return store.EstimateParquetRows(filters, matches);
}

bool ClientSideScanPlanProvider::WaitForDataFileBatch(idx_t batch_idx) {
	return store.WaitForDataFileBatch(batch_idx);
}

void ClientSideScanPlanProvider::StartDataManifestScan(const vector<bool> &matching_manifests, idx_t filter_count) {
	store.StartDataManifestScan(matching_manifests, filter_count);
}

void ClientSideScanPlanProvider::ReadDeleteManifests(const vector<idx_t> &manifest_indexes, idx_t filter_count) {
	store.ReadDeleteManifests(manifest_indexes, filter_count);
}

vector<IcebergDeleteManifestHandle>
ClientSideScanPlanProvider::GetDeleteIndexes(const vector<idx_t> &manifest_indexes) {
	return store.GetDeleteIndexes(manifest_indexes);
}

bool ClientSideScanPlanProvider::TryGetNextBatch(IcebergDataViewCursor &cursor) {
	return store.TryGetNextBatch(cursor);
}

bool ClientSideScanPlanProvider::TryFinishScanTasks() {
	return store.TryFinishScanTasks();
}

const vector<IcebergManifestListEntry> &ClientSideScanPlanProvider::DataManifests() {
	return store.DataManifests();
}

const vector<IcebergManifestListEntry> &ClientSideScanPlanProvider::DeleteManifests() {
	return store.DeleteManifests();
}

vector<reference<const IcebergManifestListEntry>> ClientSideScanPlanProvider::TransactionDataManifests() {
	return store.TransactionDataManifests();
}

vector<reference<const IcebergManifestListEntry>> ClientSideScanPlanProvider::TransactionDeleteManifests() {
	return store.TransactionDeleteManifests();
}

bool ClientSideScanPlanProvider::DeleteFileAppliesToDataFile(const string &data_file_path,
                                                             const IcebergFileIdentity &delete_file) const {
	return !store.DeleteFileIsInvalidated(delete_file);
}

} // namespace duckdb
