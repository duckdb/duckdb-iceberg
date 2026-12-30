#pragma once

#include <functional>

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
	IcebergRetryPolicy GetRetryPolicy() const;
	bool HasAssertCreate() const;
	bool ReplacesTable() const;
	optional_ptr<RemoveSnapshots> GetSnapshotExpiration();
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
	void VerifySnapshotExpirationAllowed() const;
	bool IsFileInvalidated(const IcebergFileIdentity &file) const;
	bool HasInvalidatedFiles() const;
	shared_ptr<IcebergMergeDeleteCollector> GetMergeDeleteCollector(ClientContext &context, idx_t action_count);
	void VerifyMergeDeletesComplete() const;
	//! Check restrictions left by earlier operations. Caller must hold lock.
	void VerifyCanAddSnapshot() const;

	void AddSnapshot(ClientContext &context, IcebergSnapshotOperationType operation,
	                 vector<IcebergManifestEntry> &&data_files, IcebergManifestDeletes &&altered_manifests,
	                 IcebergSnapshotSource source);
	void AddDeleteSnapshot(ClientContext &context, partitioned_manifest_entry_map_t &&delete_files,
	                       IcebergManifestDeletes &&altered_manifests, IcebergSnapshotSource source,
	                       unordered_set<string> updated_leaves = {});
	void AddUpdateSnapshot(ClientContext &context, partitioned_manifest_entry_map_t &&delete_files,
	                       vector<IcebergManifestEntry> &&data_files, IcebergManifestDeletes &&altered_manifests,
	                       IcebergSnapshotSource source, unordered_set<string> updated_leaves);
	//! A REPLACE snapshot that removes 'replaced_files' (delete files) and adds 'delete_files', whose entries carry
	//! explicit data sequence numbers. 'delete_files' may be empty: then the snapshot only removes files.
	void AddRewriteDeletesSnapshot(ClientContext &context, partitioned_manifest_entry_map_t &&delete_files,
	                               IcebergManifestDeletes &&replaced_files);
	//! INSERT OVERWRITE: one snapshot that removes 'replaced_files' and adds 'data_files', a DELETE without data
	//! files. 'replace_partitions' marks the snapshot of a dynamic overwrite. 'manifest_list' is the manifest list of
	//! the table's snapshot, which the caller read to find the replaced files: it is not read again.
	void AddOverwriteSnapshot(ClientContext &context, vector<IcebergManifestEntry> &&data_files,
	                          IcebergManifestDeletes &&replaced_files, bool replace_partitions,
	                          optional_ptr<const vector<IcebergManifestListEntry>> manifest_list);
	// add a schema update for a table
	void TableAddSchema(int32_t schema_id, IcebergSchemaChange change = IcebergSchemaChange::ALTER);
	void TableSetCurrentSchema(int32_t schema_id, IcebergSchemaChange change);
	void TableAddAssertCreate();
	void TableAddAssertUUID();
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
	//! Capture the base manifest list once and register the prepared snapshot under the table-data lock.
	void StageSnapshot(ClientContext &context, IcebergSnapshotOperationType operation,
	                   IcebergManifestDeletes &&altered_manifests, IcebergSnapshotSource source,
	                   const std::function<void(IcebergAddSnapshot &, const IcebergTableMetadata &)> &prepare,
	                   optional_ptr<const vector<IcebergManifestListEntry>> manifest_list = nullptr);
	//! Called with lock held, since MERGE action pipelines may finalize concurrently.
	void AddSnapshotUpdate(ClientContext &context, unique_ptr<IcebergAddSnapshot> add_snapshot,
	                       IcebergManifestDeletes &&altered_manifests);

	//! Cached manifest list from the source snapshot, transferred to the first commit attempt.
	vector<IcebergManifestListEntry> existing_manifest_list;
	//! Tip when the base manifest list was captured, used to validate DELETE retries.
	optional<int64_t> base_snapshot_id;
	//! First provisional sequence, captured with the base manifest list.
	sequence_number_t scan_sequence_number = 0;
	//! Index of the snapshot updates in statement order. All actions of a MERGE share one alter.
	vector<reference<IcebergAddSnapshot>> alters;
	//! File identities tagged with the alter that first invalidated them.
	IcebergManifestDeletes manifest_deletes;
	//! The query whose MERGE actions share merge_alter_index.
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

	IcebergTransaction &transaction;
	const IcebergTable &table_info;
	//! schema updates etc.
	vector<unique_ptr<IcebergTableUpdate>> updates;
	vector<unique_ptr<IcebergTableRequirement>> requirements;
	mutable mutex lock;
};

} // namespace duckdb
