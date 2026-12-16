#include "iceberg_options.hpp"

#include "duckdb/common/operator/cast_operators.hpp"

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

//! Parses 'version' as Java's Long.parseLong does: an optional sign and decimal digits, nothing else. DuckDB's cast
//! also accepts e.g. '0x10', '1e3', '1_000' and surrounding spaces, which are valid ref names in Spark.
static bool TryParseSnapshotId(const string &version, int64_t &snapshot_id) {
	idx_t start = !version.empty() && (version[0] == '+' || version[0] == '-') ? 1 : 0;
	if (start == version.size()) {
		return false;
	}
	for (idx_t i = start; i < version.size(); i++) {
		if (!StringUtil::CharacterIsDigit(version[i])) {
			return false;
		}
	}
	return TryCast::Operation<string_t, int64_t>(string_t(version), snapshot_id, true);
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
		//! Like Spark's VERSION AS OF: a string that parses as a number is a snapshot id, any other string names a
		//! branch or tag
		if (value.type().id() == LogicalTypeId::VARCHAR) {
			auto version = StringValue::Get(value);
			int64_t snapshot_id;
			if (!TryParseSnapshotId(version, snapshot_id)) {
				return FromRef(version);
			}
			return FromSnapshotId(snapshot_id);
		}
		return FromSnapshotId(value.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>());
	} else if (unit == "timestamp") {
		return FromTimestamp(value.DefaultCastAs(LogicalType::TIMESTAMP_MS).GetValue<timestamp_ms_t>());
	} else {
		throw InvalidInputException(
		    "Unit '%s' for time travel is not valid, supported options are 'version' and 'timestamp'",
		    unit.GetIdentifierName());
	}
}

} // namespace duckdb
