//===----------------------------------------------------------------------===//
//                         DuckDB
//
// planning/scan_plan/iceberg_scan_planner.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iceberg_options.hpp"
#include "storage/iceberg_file_secret.hpp"
#include "storage/metadata/iceberg_snapshot_selection.hpp"
#include "duckdb/common/types/batched_data_collection.hpp"
#include "duckdb/function/partition_stats.hpp"

#include "planning/deletes/iceberg_delete_planner.hpp"
#include "planning/pruning/iceberg_table_filter.hpp"
#include "planning/scan_order/iceberg_scan_order.hpp"
#include "planning/scan_plan/iceberg_scan_plan_provider.hpp"
#include "planning/scan_plan/iceberg_scan_plan_state.hpp"
#include "planning/scan_plan/iceberg_scan_task.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"

namespace duckdb {

class IcebergTableSchemaVersion;
struct IcebergScanPlanContext;

//! Plans Iceberg data-file scans independently of DuckDB's MultiFileReader API.
//! A planner represents one filtered view; filtered views share the underlying
//! provider and manifest read state but own their pruning, ordering, and cursors.
class IcebergScanPlanner {
public:
	IcebergScanPlanner(ClientContext &context, shared_ptr<IcebergScanInfo> scan_info, const string &path,
	                   const IcebergOptions &options);
	~IcebergScanPlanner();

	unique_ptr<IcebergScanPlanner> CreateView(IcebergTableFilters filters) const;

	void SetTable(IcebergTableSchemaVersion &table);
	optional_ptr<IcebergTableSchemaVersion> GetTable() const;
	void SetScanInfo(shared_ptr<IcebergScanInfo> scan_info);
	void SetOptions(const IcebergOptions &options);
	void SetScanOrder(unique_ptr<RowGroupOrderOptions> options);
	void DisableServerSidePlanning();
	void RequireRowIds();
	void RequireCompleteDeleteFiles();
	const IcebergScanConfiguration &Configuration() const;

	const IcebergTableFilters &Filters() const;

	const IcebergTableMetadata &GetMetadata() const;
	const IcebergFileSecret &GetFileSecret() const;
	const IcebergTableSchema &GetSchema() const;
	ClientContext &GetContext() const;
	const string &GetPath() const;
	const IcebergOptions &GetOptions() const;
	bool ShouldRelocateFiles() const;
	bool HasScanInfo() const;
	bool HasTransactionData() const;
	const IcebergSnapshotScanInfo &GetSnapshot() const;

	optional<IcebergFileScanTask> GetScanTask(idx_t file_id) const;
	//! File enumeration only: does not resolve partition constants or load delete manifests.
	optional<IcebergDataFileDescriptor> GetDataFileDescriptor(idx_t file_id) const;
	idx_t GetTotalFileCount() const;
	unique_ptr<NodeStatistics> GetCardinality() const;
	//! Statistics of a column of the scan, from the table statistics file of the scanned snapshot
	unique_ptr<BaseStatistics> GetColumnStatistics(column_t column_index) const;
	void GetStatistics(vector<PartitionStatistics> &result) const;
	IcebergDeleteTarget GetDeleteTarget(const string &file_path) const;

private:
	explicit IcebergScanPlanner(shared_ptr<IcebergScanPlanState> shared_state);

	IcebergScanPlanProvider &GetScanPlanProvider() const DUCKDB_REQUIRES(shared_state->lock);
	//! View manifest descriptors are frozen by InitializeView before use outside the lock.
	IcebergDeletePlanningContext GetDeletePlanningContext(IcebergScanPlanProvider &provider) const;
	bool DeleteEntryMatchesFilters(const IcebergDeletePlanningContext &delete_context,
	                               const IcebergDeleteManifestHandle &handle, idx_t entry_idx,
	                               const IcebergManifestEntry &entry) const;
	//! Whether an earlier statement of this transaction replaced files that the committed manifests still list
	bool HasInvalidatedFiles() const;

	void InitializeView() const DUCKDB_REQUIRES(shared_state->lock);
	optional<IcebergResolvedDataFile> GetDataFile(idx_t file_id) const;
	bool ConsumeDataFileBatches(idx_t file_id, IcebergScanPlanProvider &provider) const
	    DUCKDB_REQUIRES(shared_state->lock);
	IcebergDataFileDescriptor CreateDataFileDescriptor(const IcebergResolvedDataFile &entry) const;
	vector<IcebergDeleteFile> ResolveApplicableDeleteFiles(const IcebergResolvedDataFile &data) const;

private:
	shared_ptr<IcebergScanPlanState> shared_state;
	ClientContext &context;
	FileSystem &fs;
	IcebergTableFilters table_filters;

	mutable bool view_initialized DUCKDB_GUARDED_BY(shared_state->lock) = false;
	//! Written only by InitializeView under the planning lock, then immutable.
	//! Completed delete content is owned by index handles, not these descriptors.
	mutable vector<BoundIcebergManifestListEntry> delete_manifests;
	mutable vector<bool> delete_manifest_matches;
	//! Lazy per-view predicate answers keyed by stable manifest and entry indexes.
	//! Absence means uncomputed; both true and false are cached after successful evaluation.
	struct DeletePredicateResult {
		mutex lock;
		optional<bool> matches;
	};
	mutable mutex delete_predicate_lock;
	mutable unordered_map<idx_t, unordered_map<idx_t, unique_ptr<DeletePredicateResult>>> delete_entry_matches;
	mutable atomic<bool> has_matching_delete_manifests {true};
	mutable IcebergDataFileScan data_scan DUCKDB_GUARDED_BY(shared_state->lock);
	mutable vector<IcebergResolvedDataFile> data_files DUCKDB_GUARDED_BY(shared_state->lock);
	mutable IcebergScanOrder scan_order DUCKDB_GUARDED_BY(shared_state->lock);
	//! Lifetime totals for this filtered planner view, emitted once on destruction.
	//! Visits are added once per lookup; predicates count only cache initialization.
	mutable idx_t scan_tasks DUCKDB_GUARDED_BY(shared_state->lock) = 0;
	mutable atomic<idx_t> delete_candidate_visits {0};
	mutable atomic<idx_t> delete_predicate_evaluations {0};
};

} // namespace duckdb
