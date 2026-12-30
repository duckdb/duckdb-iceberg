#pragma once

#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

struct IcebergPartitionInfo {
	//! The partition field_id
	uint64_t field_id;
	//! The actual partition value for this data file
	Value value;

	bool operator==(const IcebergPartitionInfo &other) const {
		return field_id == other.field_id && value == other.value;
	}
	bool operator!=(const IcebergPartitionInfo &other) const {
		return !(*this == other);
	}
};

//! The partition a file belongs to: the per-field values, plus the spec they were produced with.
//! Partition values are only meaningful together with their spec, so the two travel as a pair.
struct IcebergPartition {
	int32_t partition_spec_id = 0;
	vector<IcebergPartitionInfo> fields;

public:
	//! Equal for two value lists exactly when they hold the same values by partition field id, in any order. A NULL
	//! value is kept apart from an empty string.
	static string ValuesKey(const vector<IcebergPartitionInfo> &fields);
};

} // namespace duckdb
