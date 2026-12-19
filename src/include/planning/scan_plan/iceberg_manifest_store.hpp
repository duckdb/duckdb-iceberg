#pragma once

#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "planning/scan_plan/iceberg_scan_plan_context.hpp"
#include "planning/deletes/iceberg_delete_candidate_index.hpp"
#include "planning/iceberg_manifest_read_state.hpp"

namespace duckdb {

struct IcebergDeleteManifestLoadState;
class AvroScan;
struct IcebergFilePruner;
struct IcebergTableFilters;
struct IcebergDataManifestRef;
class IcebergParsedRootManifest;
class IcebergParsedLeafManifest;

struct IcebergLeafManifestScan {
	reference<const IcebergDataManifestRef> ref;
	//! One worker sets this before publishing any files from this leaf.
	shared_ptr<const IcebergParsedLeafManifest> parsed;
};

//! Client-side manifest storage and I/O shared by filtered scan views.
//! The caller's planning lock protects publication; delete I/O runs outside it.
//! Owns background data-read tasks and drains them before releasing their storage.
class IcebergManifestStore {
	friend struct IcebergManifestStoreTest;

public:
	IcebergManifestStore(annotated_mutex &lock, IcebergScanPlanContext context);
	~IcebergManifestStore();

	void LoadManifestList() DUCKDB_REQUIRES(lock);
	//! The latest staged vector contains all positions deleted from its target file.
	unordered_map<string, shared_ptr<const IcebergDeleteFile>> pending_deletion_vectors;
	void AppendParquetManifestMatches(const IcebergFilePruner &pruner, vector<bool> &matches) const
	    DUCKDB_REQUIRES(lock);
	optional<idx_t> EstimateParquetRows(const IcebergTableFilters &filters, const vector<bool> &matches) const
	    DUCKDB_REQUIRES(lock);
	bool WaitForDataFileBatch(idx_t batch_idx);
	void StartDataManifestScan(const vector<bool> &matching_manifests, idx_t filter_count) DUCKDB_REQUIRES(lock);
	void ReadDeleteManifests(const vector<idx_t> &manifest_indexes, idx_t filter_count);
	vector<IcebergDeleteManifestHandle> GetDeleteIndexes(const vector<idx_t> &manifest_indexes) DUCKDB_REQUIRES(lock);
	bool DeleteFileIsInvalidated(const IcebergFileIdentity &file) const;
	bool TryGetNextBatch(IcebergDataViewCursor &cursor) DUCKDB_REQUIRES(lock);
	bool TryFinishScanTasks() DUCKDB_REQUIRES(lock);
	const vector<IcebergManifestListEntry> &DataManifests() DUCKDB_REQUIRES(lock);
	const vector<IcebergManifestListEntry> &DeleteManifests() DUCKDB_REQUIRES(lock);
	vector<reference<const IcebergManifestListEntry>> TransactionDataManifests() const DUCKDB_REQUIRES(lock);
	vector<reference<const IcebergManifestListEntry>> TransactionDeleteManifests() const DUCKDB_REQUIRES(lock);

	// Shared with the planner so manifest publication and view binding use the same lock.
	annotated_mutex &lock;

private:
	void AddCommittedManifest(IcebergManifestListEntry entry) DUCKDB_REQUIRES(lock);
	void LoadRootManifest(const IcebergRootManifestRef &root) DUCKDB_REQUIRES(lock);
	void ScheduleDataManifests(const vector<bool> &to_read) DUCKDB_REQUIRES(lock);
	void ScheduleLeafManifests(TaskExecutor &executor, vector<idx_t> selected) DUCKDB_REQUIRES(lock);
	IcebergScanPlanContext context;
	annotated_mutex delete_manifest_lock DUCKDB_ACQUIRED_AFTER(lock);
	ManifestEntryReadState read_state;
	optional<string> parquet_binding_key;
	shared_ptr<const IcebergParsedRootManifest> root_manifest DUCKDB_GUARDED_BY(lock);
	vector<IcebergResolvedDataFile> root_data_files DUCKDB_GUARDED_BY(lock);
	//! Slots are fixed before scheduling. Each worker claims a distinct slot.
	vector<IcebergLeafManifestScan> leaf_manifests;

	bool manifest_list_loaded DUCKDB_GUARDED_BY(lock) = false;
	vector<bool> scheduled_data_manifests DUCKDB_GUARDED_BY(lock);

	vector<IcebergManifestListEntry> committed_delete_manifests DUCKDB_GUARDED_BY(lock);
	//! Owns the scan views of pending content; these never refer to Avro files.
	vector<IcebergManifestListEntry> transaction_delete_manifests DUCKDB_GUARDED_BY(lock);
	//! Completed content owns its entries independently of manifest-list inheritance.
	vector<shared_ptr<const IcebergDeleteCandidateIndex>> delete_indexes DUCKDB_GUARDED_BY(lock);
	vector<shared_ptr<IcebergDeleteManifestLoadState>> delete_manifest_loads DUCKDB_GUARDED_BY(delete_manifest_lock);

	vector<IcebergManifestListEntry> committed_data_manifests DUCKDB_GUARDED_BY(lock);
	//! Keep track of which manifests we had to eagerly load, so we can emit batches for them once the data scan is
	//! started
	vector<bool> eagerly_loaded_data_manifests DUCKDB_GUARDED_BY(lock);
	vector<IcebergManifestListEntry> transaction_data_manifests DUCKDB_GUARDED_BY(lock);
	//! A later view can schedule additional manifests. Each Avro scan owns a disjoint set of descriptors.
	vector<unique_ptr<AvroScan>> data_avro_scans DUCKDB_GUARDED_BY(lock);
	//! Set once at scan start, then shared with callers waiting outside the planning lock.
	unique_ptr<TaskExecutor> data_executor;
};

} // namespace duckdb
