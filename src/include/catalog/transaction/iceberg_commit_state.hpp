#pragma once

#include "catalog/iceberg_catalog_types.hpp"
#include "catalog/transaction/iceberg_table_requirement.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "storage/metadata/iceberg_row_id_allocator.hpp"
#include "core/metadata/snapshot/iceberg_snapshot.hpp"

namespace duckdb {

class DatabaseInstance;
class IcebergSnapshotWriter;
struct IcebergWrittenSnapshot;
struct VersionedIcebergManifestDeletes;

//! Per-attempt state for replaying one table's ordered updates into an IcebergTableChange.
struct IcebergCommitState {
private:
	//! Only transactions with format updates need a mutable serialization view.
	//! Other attempts use the refreshed catalog metadata directly, including retries.
	unique_ptr<IcebergTableMetadata> format_metadata;

public:
	IcebergCommitState(const IcebergTable &table_info, ClientContext &context, vector<string> &created_metadata_files);
	~IcebergCommitState();
	void LoadExistingManifests(DatabaseInstance &db, vector<IcebergManifestListEntry> &&existing_manifests);
	const IcebergTableMetadata &GetTableMetadata() const;
	void SetFormatVersion(int32_t format_version);
	optional_ptr<const IcebergSnapshot> GetLatestSnapshot() const;
	//! Start a snapshot and carry forward its existing manifests, applying this update's file invalidations.
	IcebergSnapshotWriter
	CreateSnapshotWriter(int32_t schema_id, IcebergSnapshotOperationType operation,
	                     optional_ptr<const VersionedIcebergManifestDeletes> manifest_deletes = nullptr);
	//! Adopt the written snapshot and its manifests together with the metadata update that publishes it.
	void AddWrittenSnapshot(IcebergWrittenSnapshot written);

public:
	const IcebergTable &table_info;
	ClientContext &context;
	vector<string> &created_metadata_files;

	IcebergTableChange table_change;
	//! Initial metadata values the staged updates rely on. Assert each once per commit attempt.
	unordered_set<IcebergTableRequirementType> initial_requirements;

private:
	int64_t ReconstructTotalFilesSize(int32_t schema_id);
	void WriteExistingManifests(IcebergSnapshotWriter &writer, int32_t schema_id,
	                            optional_ptr<const VersionedIcebergManifestDeletes> manifest_deletes);

	//! Owned here between snapshots; writer creation transfers them into the next manifest list.
	vector<IcebergManifestListEntry> manifests;
	//! Earlier snapshots are retained in table_change; only the latest is needed as the next parent.
	optional<IcebergSnapshot> written_snapshot;
	sequence_number_t last_sequence_number;
	IcebergRowIdAllocator row_ids;
};

} // namespace duckdb
