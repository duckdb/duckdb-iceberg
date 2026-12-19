#pragma once

#include "duckdb/common/types.hpp"
#include "duckdb/common/map.hpp"

namespace duckdb {

struct IcebergTableMetadata;
struct IcebergAvroManifestSchema {
	static LogicalType PartitionStructType(const map<idx_t, LogicalType> &partition_field_id_to_type);
	static LogicalType GetType(const IcebergTableMetadata &metadata, const LogicalType &partition_type);
	static LogicalType FieldSummaryType();
};

} // namespace duckdb
