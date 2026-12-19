#include "core/metadata/iceberg_table_metadata.hpp"
#include "iceberg_options.hpp"

namespace duckdb {

IcebergSnapshotLookup IcebergSnapshotLookup::FromTimestamp(timestamp_ms_t snapshot_timestamp) {
	//! Throw if the timestamp is in the future.
	auto now = Value::TIMESTAMP(Timestamp::GetCurrentTimestamp())
	               .DefaultCastAs(LogicalType::TIMESTAMP_MS)
	               .GetValue<timestamp_ms_t>();
	if (snapshot_timestamp > now) {
		throw InvalidInputException(
		    "Can not time travel to '%s', it lies in the future (the current timestamp is '%s')",
		    Value::TIMESTAMPMS(snapshot_timestamp).ToString(), Value::TIMESTAMPMS(now).ToString());
	}
	return IcebergSnapshotLookup(SnapshotFromTimestamp(snapshot_timestamp));
}

IcebergSnapshotLookup IcebergSnapshotLookup::FromAtClause(optional_ptr<BoundAtClause> at) {
	if (!at) {
		return FromLatest();
	}

	auto &unit = at->Unit();
	auto &value = at->GetValue();

	if (value.IsNull()) {
		throw InvalidInputException("NULL values can not be used as the 'unit' of a time travel clause");
	}
	if (unit == "version") {
		return FromSnapshotId(value.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>());
	} else if (unit == "timestamp") {
		return FromTimestamp(value.DefaultCastAs(LogicalType::TIMESTAMP_MS).GetValue<timestamp_ms_t>());
	} else {
		throw InvalidInputException(
		    "Unit '%s' for time travel is not valid, supported options are 'version' and 'timestamp'",
		    unit.GetIdentifierName());
	}
}

IcebergSnapshotScanInfo ResolveIcebergSnapshot(const IcebergTableMetadata &metadata,
                                               const IcebergSnapshotLookup &lookup) {
	IcebergSnapshotScanInfo snapshot_info;
	switch (lookup.GetSource()) {
	case SnapshotSource::LATEST:
		snapshot_info.snapshot = metadata.GetLatestSnapshot();
		snapshot_info.schema_id = metadata.GetCurrentSchemaId();
		return snapshot_info;
	case SnapshotSource::FROM_ID:
		snapshot_info.snapshot = metadata.GetSnapshotById(lookup.GetSnapshotId());
		snapshot_info.schema_id = snapshot_info.snapshot->GetSchemaId();
		return snapshot_info;
	case SnapshotSource::FROM_TIMESTAMP:
		snapshot_info.snapshot = metadata.GetSnapshotByTimestampMS(lookup.GetSnapshotTimestamp());
		if (!snapshot_info.snapshot) {
			throw InvalidConfigurationException("Could not find snapshot at or before timestamp '%s'",
			                                    Value::TIMESTAMPMS(lookup.GetSnapshotTimestamp()).ToString());
		}
		snapshot_info.schema_id = snapshot_info.snapshot->GetSchemaId();
		return snapshot_info;
	default:
		throw InternalException("SnapshotSource type not implemented");
	}
}

bool IcebergSnapshotScanInfo::HasRootManifest() const {
	return snapshot && snapshot->root_manifest.has_value();
}

} // namespace duckdb
