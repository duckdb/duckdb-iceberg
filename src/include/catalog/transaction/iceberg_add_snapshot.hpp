#pragma once

#include "duckdb/common/list.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/case_insensitive_map.hpp"

#include "catalog/transaction/iceberg_table_update.hpp"
#include "core/metadata/manifest/iceberg_manifest.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "storage/metadata/iceberg_pending_manifest.hpp"
#include "core/metadata/snapshot/iceberg_snapshot.hpp"
#include "catalog/transaction/iceberg_transaction_metadata.hpp"

namespace duckdb {

struct IcebergTableMetadata;

enum class IcebergSnapshotSource : uint8_t {
	INSERT,
	DELETE,
	UPDATE,
	MERGE,
	INSERT_OVERWRITE,
	REWRITE_DATA_FILES,
	REWRITE_POSITION_DELETE_FILES
};

struct IcebergAddSnapshot : public IcebergTableUpdate {
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::ADD_SNAPSHOT;

public:
	IcebergAddSnapshot(const IcebergTableMetadata &metadata, IcebergSnapshotOperationType operation,
	                   IcebergSnapshotSource source);

public:
	IcebergRetryPolicy GetRetryPolicy() const override;
	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;
	const list<IcebergPendingManifest> &GetPendingManifests() const;
	void AddDataFiles(const IcebergTableMetadata &metadata, vector<IcebergManifestEntry> &&data_files);
	void AddDeleteFiles(const IcebergTableMetadata &metadata, partitioned_manifest_entry_map_t &&delete_files);
	//! Moves another MERGE action's manifests here; the caller merges its file invalidations separately.
	void Merge(IcebergAddSnapshot &other);
	void SetManifestDeletes(VersionedIcebergManifestDeletes manifest_deletes);
	//! A property of the snapshot's summary besides the operation and the metrics
	void SetSummaryProperty(const string &key, const string &value);

	//! The statement that selected the files. An insert-only MERGE also writes an APPEND snapshot.
	const IcebergSnapshotSource source;
	const int32_t format_version;
	bool requires_current_schema = false;
	//! Data and delete manifests touched by the row delta in the scanned snapshot.
	unordered_set<string> updated_leaves;

private:
	//! Appending another MERGE action preserves references borrowed by a traversal.
	list<IcebergPendingManifest> pending_manifests;
	optional<VersionedIcebergManifestDeletes> manifest_deletes;
	case_insensitive_map_t<string> summary_properties;
	int32_t schema_id;
	IcebergSnapshotOperationType operation;
};

} // namespace duckdb
