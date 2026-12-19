#pragma once

#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/function/copy_function.hpp"

#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/manifest/iceberg_manifest.hpp"
#include "core/metadata/snapshot/iceberg_snapshot.hpp"
#include "rest_catalog/objects/add_snapshot_update.hpp"
#include "catalog/transaction/iceberg_table_update.hpp"
#include "catalog/transaction/iceberg_table_requirement.hpp"
#include "catalog/transaction/iceberg_add_snapshot.hpp"
#include "catalog/transaction/table_update.hpp"
#include "catalog/rest/api/iceberg_create_table_request.hpp"
#include "catalog/transaction/iceberg_transaction_metadata.hpp"

namespace duckdb {

struct IcebergTable;
struct IcebergCreateTableRequest;
class IcebergMergeDeleteCollector;

struct IcebergTransactionData {
public:
	struct PendingManifest {
		PendingManifest(const IcebergPendingManifest &manifest, uint64_t scan_sequence_number)
		    : manifest(manifest), scan_sequence_number(scan_sequence_number) {
		}
		sequence_number_t GetScanSequenceNumber() const;
		const IcebergPendingManifest &manifest;

	private:
		//! Rollback can visit every produced file even when the provisional sequences exceed BIGINT.
		uint64_t scan_sequence_number;
	};

	IcebergTransactionData(IcebergTransaction &transaction, const IcebergTable &table_info);

public:
	int64_t GetCommitRetryCount() const;
	bool SupportsAppendRetry() const;
	bool RetryStateMatches(const IcebergTable &table_info) const;
	//! Whether an update of this type is part of the transaction
	bool HasUpdate(IcebergTableUpdateType type) const;
	bool HasPendingSnapshots() const;
	bool HasPendingV3Snapshot() const;
	optional<int64_t> GetBaseSnapshotId() const {
		return base_snapshot_id;
	}
	//! Capture groups in statement order. Their contents stay valid for the lifetime of this transaction.
	vector<PendingManifest> GetPendingManifests() const;
	const vector<IcebergManifestListEntry> &GetExistingManifestList() const;
	vector<IcebergManifestListEntry> TakeExistingManifestList();
	//! Whether this transaction stages a DELETE snapshot; gates the commit-retry safety check.
	bool ContainsDelete() const;
	void VerifySnapshotExpirationAllowed() const;
	bool IsFileInvalidated(const IcebergFileIdentity &file) const;
	bool HasInvalidatedFiles() const;
	shared_ptr<IcebergMergeDeleteCollector> GetMergeDeleteCollector(ClientContext &context, idx_t action_count);
	void VerifyMergeDeletesComplete() const;
	//! Check restrictions left by earlier operations. Caller must hold lock.
	void VerifyCanAddSnapshot() const;

	void AddSnapshot(ClientContext &context, IcebergSnapshotOperationType operation,
	                 vector<IcebergManifestEntry> &&data_files, IcebergManifestDeletes &&altered_manifests,
	                 bool merge_action = false);
	void AddDeleteSnapshot(ClientContext &context, partitioned_manifest_entry_map_t &&delete_files,
	                       IcebergManifestDeletes &&altered_manifests, bool merge_action = false,
	                       unordered_set<string> updated_leaves = {});
	void AddUpdateSnapshot(ClientContext &context, partitioned_manifest_entry_map_t &&delete_files,
	                       vector<IcebergManifestEntry> &&data_files, IcebergManifestDeletes &&altered_manifests,
	                       bool merge_action, unordered_set<string> updated_leaves);
	//! INSERT OVERWRITE: one snapshot that removes 'replaced_files' and adds 'data_files', a DELETE without data
	//! files. 'replace_partitions' marks the snapshot of a dynamic overwrite. 'manifest_list' is the manifest list of
	//! the table's snapshot, which the caller read to find the replaced files: it is not read again.
	void AddOverwriteSnapshot(ClientContext &context, vector<IcebergManifestEntry> &&data_files,
	                          IcebergManifestDeletes &&replaced_files, bool replace_partitions,
	                          optional_ptr<const vector<IcebergManifestListEntry>> manifest_list);
	// add a schema update for a table
	void TableAddSchema(int32_t schema_id);
	void TableSetCurrentSchema(int32_t schema_id);
	void TableAddAssertCreate();
	void TableAddAssertUUID();
	void TableAddAssertCurrentSchemaId();
	void TableAssignUUID();
	void TableAddUpradeFormatVersion();
	void TableAddPartitionSpec();
	void TableAddSortOrder();
	void TableSetDefaultSortOrder();
	void TableSetDefaultSpec();
	void TableSetProperties(const case_insensitive_map_t<string> &properties);
	void TableRemoveProperties(const vector<string> &properties);
	void TableRemoveSnapshots(const vector<int64_t> &snapshot_ids, bool clean_expired_files);
	void TableSetLocation();
	//! Roll main back to an ancestor snapshot (Spark rollback_to_snapshot semantics).
	void TableRollbackToSnapshot(int64_t snapshot_id);
	//! Detach main without removing historical snapshots or enumerating their files.
	void TableReplaceContents(IcebergTableMetadata &metadata);

private:
	//! 'manifest_list': the manifest list of the table's snapshot, when the caller has read it
	void CacheExistingManifestList(ClientContext &context, lock_guard<mutex> &guard,
	                               const IcebergTableMetadata &metadata,
	                               optional_ptr<const vector<IcebergManifestListEntry>> manifest_list = nullptr);
	//! Retains one pending delete manifest per partition spec present in 'delete_files'.
	void AddPendingDeleteManifests(IcebergAddSnapshot &add_snapshot, partitioned_manifest_entry_map_t &&delete_files);
	//! Called with lock held, since MERGE action pipelines may finalize concurrently.
	void AddSnapshotUpdate(ClientContext &context, unique_ptr<IcebergAddSnapshot> add_snapshot,
	                       IcebergManifestDeletes &&altered_manifests, bool merge_action);

	//! Cached manifest list from the source snapshot, transferred to the first commit attempt.
	vector<IcebergManifestListEntry> existing_manifest_list;
	//! Tip when the base manifest list was captured, used to validate DELETE retries.
	optional<int64_t> base_snapshot_id;
	//! First provisional sequence, captured with the base manifest list.
	sequence_number_t scan_sequence_number = 0;
	//! Index of the snapshot updates in statement order. All actions of a MERGE share one alter.
	vector<reference<IcebergAddSnapshot>> alters;
	//! A pending V3 snapshot assigns lineage at commit, including to retained files from before an upgrade.
	bool has_pending_v3_snapshot = false;
	//! File identities tagged with the alter that first invalidated them.
	IcebergManifestDeletes manifest_deletes;
	//! Query IDs distinguish MERGE executions within the same transaction.
	optional<transaction_t> merge_query_id;
	//! Index in alters shared by the current MERGE's manifests and file invalidations.
	idx_t merge_alter_index = 0;
	//! The collector is per table and execution, independently of whether the MERGE writes a snapshot.
	optional<transaction_t> merge_delete_query_id;
	shared_ptr<IcebergMergeDeleteCollector> merge_delete_collector;

public:
	string initial_table_uuid;
	int32_t initial_format_version;
	int32_t initial_schema_id;
	optional_idx initial_last_column_id;
	int32_t initial_last_partition_field_id;
	int32_t initial_default_spec_id = 0;
	optional_idx initial_default_sort_order_id;
	optional<int64_t> initial_snapshot_id;
	bool replaces_table = false;

	IcebergTransaction &transaction;
	const IcebergTable &table_info;
	//! schema updates etc.
	vector<unique_ptr<IcebergTableUpdate>> updates;
	vector<unique_ptr<IcebergTableRequirement>> requirements;
	//! Snapshots iceberg_expire_snapshots removes, for the file cleanup after the commit
	vector<IcebergSnapshot> expired_snapshots;
	bool clean_expired_files = true;

	//! If we perform an update that relies on the current schema id staying unchanged
	bool assert_schema_id = false;
	//! A replacement definition depends on the last assigned field ID even if it reuses an existing schema.
	bool assert_last_assigned_field_id = false;
	//! A dropped field must still be unused by the default partition spec and sort order at commit.
	bool drops_field = false;
	//! Whether this transaction explicitly requires the table to be newly created.
	bool has_assert_create = false;
	//! Whether this transaction rolls main back (TableRollbackToSnapshot)
	bool rolls_back = false;
	//! Set explicitly by maintenance; its committed-table plan cannot be combined with later row changes.
	bool has_maintenance_rewrite = false;
	//! A MERGE chose its actions against the snapshot it read, so its commit can't be re-applied to a newer one.
	bool contains_merge = false;
	//! An INSERT OVERWRITE chose the files it replaces against the snapshot it read: its commit can't be re-applied.
	bool contains_overwrite = false;
	mutable mutex lock;
};

} // namespace duckdb
