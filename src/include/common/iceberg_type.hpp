#pragma once

#include "duckdb/common/types.hpp"

namespace duckdb {

struct IcebergTypeHelper {
	static string LogicalTypeToIcebergType(const LogicalType &type);
	//! DuckDB compares CRS names exactly, but a catalog may spell one in any letter case, e.g. geometry(ogc:crs84). Use
	//! DuckDB's spelling for the CRSs it ships; identifying any other CRS would need a ClientContext, so those are kept
	//! as the catalog spells them.
	static string DuckDBCRS(const string &crs);
	//! GEOMETRY or GEOGRAPHY, the types whose Iceberg bounds are a bounding box
	static bool IsSpatial(const LogicalType &type);
	//! The lowest format version whose spec allows this type, including any nested types
	static int32_t MinimumFormatVersion(const LogicalType &type);
};

} // namespace duckdb
