#pragma once

#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "catalog/rest/api/iceberg_scan_planning.hpp"
#include "planning/deletes/iceberg_delete_planner.hpp"
#include "planning/iceberg_manifest_read_state.hpp"
#include "planning/scan_plan/iceberg_scan_plan_state.hpp"
#include "planning/scan_plan/iceberg_manifest_store.hpp"

namespace duckdb {

class ClientContext;
class FileSystem;
class IcebergTableSchemaVersion;
class IcebergScanOrder;
struct IcebergTableFilters;
struct IcebergTransactionData;

//! One filtered view's data-manifest selection and inheritance cursors.
struct IcebergDataFileScan {
	vector<BoundIcebergManifestListEntry> manifests;
	//! Batch index order: committed Avro, transaction-local, then the Parquet root and its leaves.
	vector<bool> matching_manifests;
	bool started = false;
	IcebergDataViewCursor manifest_cursor;
	vector<IcebergResolvedDataFile> files;
	idx_t next_file = 0;
};

class IcebergScanPlanProvider {
public:
	virtual ~IcebergScanPlanProvider() = default;

	static unique_ptr<IcebergScanPlanProvider>
	Create(IcebergScanPlanState &shared_state, IcebergScanPlanContext context,
	       optional_ptr<IcebergTableSchemaVersion> table_entry, const IcebergTableFilters &table_filters,
	       const IcebergScanOrder &scan_order, bool server_side_planning_enabled);

	virtual void LoadManifestList() = 0;
	virtual void AppendParquetManifestMatches(const IcebergFilePruner &pruner, vector<bool> &matches) const {
	}
	virtual optional<idx_t> EstimateParquetRows(const IcebergTableFilters &filters, const vector<bool> &matches) const {
		return 0;
	}
	virtual void StartDataManifestScan(const vector<bool> &matching_manifests, idx_t filter_count) = 0;
	virtual void ReadDeleteManifests(const vector<idx_t> &manifest_indexes, idx_t filter_count) = 0;
	//! Acquire immutable owned content after ReadDeleteManifests. The selected
	//! manifest indexes carry inheritance; bucket entry indexes do not.
	virtual vector<IcebergDeleteManifestHandle> GetDeleteIndexes(const vector<idx_t> &manifest_indexes) = 0;
	//! Fill the view's next batch of files with resolved partition and lineage metadata.
	//! When empty, WaitForDataFileBatch reports whether another batch can be consumed.
	virtual void GetDataFileBatch(IcebergDataFileScan &scan);
	virtual bool WaitForDataFileBatch(idx_t batch_idx) {
		return false;
	}
	virtual bool TryFinishScanTasks() {
		return true;
	}
	virtual bool DeleteFileAppliesToDataFile(const string &data_file_path,
	                                         const IcebergFileIdentity &delete_file) const = 0;
	virtual const vector<IcebergManifestListEntry> &DataManifests() = 0;
	virtual const vector<IcebergManifestListEntry> &DeleteManifests() = 0;
	virtual vector<reference<const IcebergManifestListEntry>> TransactionDataManifests() {
		return {};
	}
	virtual vector<reference<const IcebergManifestListEntry>> TransactionDeleteManifests() {
		return {};
	}

protected:
	virtual bool TryGetNextBatch(IcebergDataViewCursor &cursor) = 0;
};

class ClientSideScanPlanProvider final : public IcebergScanPlanProvider {
public:
	ClientSideScanPlanProvider(IcebergScanPlanState &shared_state, IcebergScanPlanContext context);

	void LoadManifestList() override DUCKDB_REQUIRES(store.lock);
	void GetDataFileBatch(IcebergDataFileScan &scan) override;
	void AppendParquetManifestMatches(const IcebergFilePruner &pruner, vector<bool> &matches) const override
	    DUCKDB_REQUIRES(store.lock);
	optional<idx_t> EstimateParquetRows(const IcebergTableFilters &filters, const vector<bool> &matches) const override
	    DUCKDB_REQUIRES(store.lock);
	bool WaitForDataFileBatch(idx_t batch_idx) override;
	void StartDataManifestScan(const vector<bool> &matching_manifests, idx_t filter_count) override
	    DUCKDB_REQUIRES(store.lock);
	void ReadDeleteManifests(const vector<idx_t> &manifest_indexes, idx_t filter_count) override;
	vector<IcebergDeleteManifestHandle> GetDeleteIndexes(const vector<idx_t> &manifest_indexes) override
	    DUCKDB_REQUIRES(store.lock);
	bool DeleteFileAppliesToDataFile(const string &data_file_path,
	                                 const IcebergFileIdentity &delete_file) const override;
	const vector<IcebergManifestListEntry> &DataManifests() override DUCKDB_REQUIRES(store.lock);
	const vector<IcebergManifestListEntry> &DeleteManifests() override DUCKDB_REQUIRES(store.lock);

	vector<reference<const IcebergManifestListEntry>> TransactionDataManifests() override DUCKDB_REQUIRES(store.lock);
	vector<reference<const IcebergManifestListEntry>> TransactionDeleteManifests() override DUCKDB_REQUIRES(store.lock);

private:
	bool TryGetNextBatch(IcebergDataViewCursor &cursor) override DUCKDB_REQUIRES(store.lock);
	bool TryFinishScanTasks() override DUCKDB_REQUIRES(store.lock);

	IcebergManifestStore &store;
};

class ServerSideScanPlanProvider final : public IcebergScanPlanProvider {
public:
	ServerSideScanPlanProvider(IcebergServerSideScanPlan plan, const IcebergTableMetadata &metadata,
	                           ClientContext &context);

	void LoadManifestList() override;
	void StartDataManifestScan(const vector<bool> &matching_manifests, idx_t filter_count) override;
	void ReadDeleteManifests(const vector<idx_t> &manifest_indexes, idx_t filter_count) override;
	vector<IcebergDeleteManifestHandle> GetDeleteIndexes(const vector<idx_t> &manifest_indexes) override;
	bool DeleteFileAppliesToDataFile(const string &data_file_path,
	                                 const IcebergFileIdentity &delete_file) const override;
	const vector<IcebergManifestListEntry> &DataManifests() override;
	const vector<IcebergManifestListEntry> &DeleteManifests() override;

private:
	bool TryGetNextBatch(IcebergDataViewCursor &cursor) override;

	//! Declared before parsed delete data so its manifest-entry references are destroyed first.
	IcebergServerSideScanPlan plan;
	const IcebergTableMetadata &metadata;
	ClientContext &context;
	mutex index_lock;
	vector<shared_ptr<const IcebergDeleteCandidateIndex>> delete_indexes;
	ManifestEntryReadState read_state;
	bool data_manifest_scan_started = false;
};

} // namespace duckdb
