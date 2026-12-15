#include "core/metadata/snapshot/iceberg_snapshot.hpp"

#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/operator/subtract.hpp"

#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "common/iceberg_utils.hpp"

namespace duckdb {

bool IcebergSnapshotScanInfo::HasRootManifest() const {
	return snapshot && snapshot->root_manifest.has_value();
}

int64_t IcebergSnapshot::NewSnapshotId() {
	auto random_number = UUID::GenerateRandomUUID().upper;
	if (random_number < 0) {
		// Flip the sign bit using XOR with 1LL shifted left 63 bits
		random_number ^= (1LL << 63);
	}
	return random_number;
}

int64_t IcebergSnapshot::NextSequenceNumber(int64_t last_sequence_number) {
	int64_t next;
	if (last_sequence_number < 0 || !TryAddOperator::Operation(last_sequence_number, int64_t(1), next)) {
		throw InvalidConfigurationException("Iceberg sequence number exceeds the nonnegative BIGINT range");
	}
	return next;
}

static string OperationTypeToString(IcebergSnapshotOperationType type) {
	switch (type) {
	case IcebergSnapshotOperationType::APPEND:
		return "append";
	case IcebergSnapshotOperationType::REPLACE:
		return "replace";
	case IcebergSnapshotOperationType::OVERWRITE:
		return "overwrite";
	case IcebergSnapshotOperationType::DELETE:
		return "delete";
	default:
		throw InvalidConfigurationException("Operation type not implemented: %d", static_cast<uint8_t>(type));
	}
}

rest_api_objects::Snapshot IcebergSnapshot::ToMetadataObject() const {
	rest_api_objects::Snapshot res;

	res.snapshot_id = snapshot_id;
	res.timestamp_ms = timestamp_ms.value;
	if (root_manifest) {
		res.root_manifest = root_manifest->location;
		res.root_size_in_bytes = root_manifest->size_in_bytes;
		res.key_id = root_manifest->key_id;
	} else if (!manifest_list.empty()) {
		res.manifest_list = manifest_list;
	} else if (!manifests.empty()) {
		res.manifests = manifests;
	} else {
		throw InvalidConfigurationException("Snapshot must contain 'root-manifest', 'manifest-list' or 'manifests'");
	}

	res.summary.operation = OperationTypeToString(operation);
	// Keep the summary as committed (it may hold properties of other engines), unless there is none yet
	res.summary.additional_properties = summary.empty() ? metrics.ToString() : summary;

	if (parent_snapshot_id) {
		res.parent_snapshot_id = *parent_snapshot_id;
	}

	if (added_rows) {
		res.added_rows = *added_rows;
	}

	res.sequence_number = sequence_number;

	res.schema_id = schema_id;

	// Snapshots committed before a table was upgraded to v3 have no first-row-id
	if (first_row_id) {
		res.first_row_id = *first_row_id;
	}

	return res;
}

rest_api_objects::Snapshot IcebergSnapshot::ToRESTObject(const IcebergTableMetadata &table_metadata) const {
	if (manifest_list.empty()) {
		throw InvalidConfigurationException("Writing snapshots without a manifest list is not supported");
	}
	auto res = ToMetadataObject();
	res.summary.additional_properties = metrics.ToString();
	if (!first_row_id && table_metadata.iceberg_version >= 3) {
		throw InvalidConfigurationException("first-row-id required for V3 tables!");
	}
	return res;
}

IcebergSnapshot IcebergSnapshot::ParseSnapshot(const rest_api_objects::Snapshot &snapshot,
                                               IcebergTableMetadata &metadata) {
	//! The schema-id is optional, so it stays unset if the snapshot doesn't record it
	IcebergSnapshot ret(snapshot.schema_id, snapshot.snapshot_id);
	if (metadata.iceberg_version == 1) {
		//! SPEC: Snapshot field sequence-number must default to 0
		ret.sequence_number = 0;
	} else if (metadata.iceberg_version >= 2) {
		if (!snapshot.sequence_number || *snapshot.sequence_number < 0) {
			throw InvalidConfigurationException("Snapshot %d must have a non-negative 'sequence-number'",
			                                    snapshot.snapshot_id);
		}
		ret.sequence_number = *snapshot.sequence_number;
	}
	if (snapshot.schema_id && *snapshot.schema_id < 0) {
		throw InvalidConfigurationException("Snapshot %d has an invalid 'schema-id': %d", snapshot.snapshot_id,
		                                    *snapshot.schema_id);
	}

	ret.timestamp_ms = timestamp_ms_t(snapshot.timestamp_ms);
	if (snapshot.root_manifest) {
		if (metadata.iceberg_version < 4 || snapshot.manifests || snapshot.manifest_list ||
		    snapshot.root_manifest->empty() || snapshot.root_size_in_bytes.value_or(0) < 0) {
			throw InvalidConfigurationException("Invalid root-manifest reference in snapshot %lld",
			                                    snapshot.snapshot_id);
		}
		ret.root_manifest =
		    IcebergRootManifestRef {*snapshot.root_manifest, snapshot.root_size_in_bytes, snapshot.key_id};
	} else if (snapshot.root_size_in_bytes) {
		throw InvalidConfigurationException("Snapshot %lld has root-size-in-bytes without root-manifest",
		                                    snapshot.snapshot_id);
	} else if (snapshot.manifest_list) {
		ret.manifest_list = *snapshot.manifest_list;
	} else if (snapshot.manifests) {
		ret.manifests = *snapshot.manifests;
	} else if (metadata.iceberg_version < 4) {
		throw InvalidConfigurationException("Snapshot must contain either 'manifest-list' or 'manifests'");
	} else {
		throw InvalidConfigurationException("Snapshot must contain 'root-manifest', 'manifest-list' or 'manifests'");
	}
	ret.metrics = IcebergSnapshotMetrics(snapshot.summary.additional_properties);
	ret.summary = snapshot.summary.additional_properties;

	if (snapshot.parent_snapshot_id) {
		ret.parent_snapshot_id = *snapshot.parent_snapshot_id;
	}

	auto &op = snapshot.summary.operation;
	if (op == "append") {
		ret.operation = IcebergSnapshotOperationType::APPEND;
	} else if (op == "replace") {
		ret.operation = IcebergSnapshotOperationType::REPLACE;
	} else if (op == "overwrite") {
		ret.operation = IcebergSnapshotOperationType::OVERWRITE;
	} else if (op == "delete") {
		ret.operation = IcebergSnapshotOperationType::DELETE;
	} else {
		throw InvalidConfigurationException("Unknown snapshot operation type: '%s'", op);
	}

	if (snapshot.first_row_id) {
		ret.first_row_id = *snapshot.first_row_id;
	}

	if (snapshot.added_rows) {
		ret.added_rows = *snapshot.added_rows;
	}
	return ret;
}

int32_t IcebergSnapshot::GetSchemaId() const {
	if (!schema_id) {
		throw InvalidConfigurationException(
		    "Snapshot %s doesn't record its 'schema-id', so the schema it was written with is unknown",
		    std::to_string(snapshot_id));
	}
	return *schema_id;
}

} // namespace duckdb
