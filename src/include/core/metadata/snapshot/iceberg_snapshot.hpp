#pragma once

#include "core/metadata/schema/iceberg_column_definition.hpp"
#include "core/metadata/snapshot/iceberg_snapshot_metrics.hpp"
#include "rest_catalog/objects/snapshot.hpp"

namespace duckdb {

struct IcebergTableMetadata;
struct IcebergTable;

enum class IcebergSnapshotOperationType : uint8_t { APPEND, REPLACE, OVERWRITE, DELETE };

//! Root manifest reference stored in a snapshot. Early writers omitted root-size-in-bytes.
struct IcebergRootManifestRef {
	string location;
	optional<int64_t> size_in_bytes;
	optional<string> key_id;
};

//! An Iceberg snapshot https://iceberg.apache.org/spec/#snapshots
class IcebergSnapshot {
public:
	IcebergSnapshot(optional<int32_t> schema_id, int64_t snapshot_id) : schema_id(schema_id), snapshot_id(snapshot_id) {
	}
	static int64_t NewSnapshotId();
	static int64_t NextSequenceNumber(int64_t last_sequence_number);
	static IcebergSnapshot ParseSnapshot(const rest_api_objects::Snapshot &snapshot, IcebergTableMetadata &metadata);
	//! The snapshot of a new commit, which has to follow the table's current format version
	rest_api_objects::Snapshot ToRESTObject(const IcebergTableMetadata &table_metadata) const;
	//! The snapshot as it was committed, for writing a table's metadata file
	rest_api_objects::Snapshot ToMetadataObject() const;

public:
	//! Throws if the snapshot doesn't record its schema-id
	int32_t GetSchemaId() const;
	bool HasSchemaId() const {
		return schema_id.has_value();
	}

private:
	//! The schema-id is optional, so a snapshot may not record the schema it was written with
	optional<int32_t> schema_id;

public:
	//! Required in every Iceberg format version.
	int64_t snapshot_id;
	optional<int64_t> parent_snapshot_id;
	optional<int64_t> sequence_number;
	optional<int64_t> first_row_id;
	optional<int64_t> added_rows;
	IcebergSnapshotOperationType operation;
	timestamp_ms_t timestamp_ms;
	string manifest_list;
	//! V1 snapshots may embed manifest file paths instead of referencing a manifest list.
	vector<string> manifests;
	optional<IcebergRootManifestRef> root_manifest;
	IcebergSnapshotMetrics metrics;
	//! The snapshot summary as read from the metadata, without 'operation'
	case_insensitive_map_t<string> summary;
};

} // namespace duckdb
