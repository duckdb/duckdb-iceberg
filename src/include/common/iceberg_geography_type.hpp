#pragma once

#include "duckdb/common/types.hpp"

namespace duckdb {

//! DuckDB's GEOGRAPHY has spherical edges only. A geography field with another edge algorithm is kept in the schema as
//! a BLOB aliased to its Iceberg type, e.g. `geography(OGC:CRS84, vincenty)`, so the rest of the table stays usable
//! and the field can't be read or written. The alias isn't a registered type, so it can't be declared in SQL.
struct IcebergGeographyType {
	//! The placeholder for `iceberg_type`, a geography with the non-spherical edge `algorithm` parsed from it
	static LogicalType Get(const string &iceberg_type, const string &algorithm);
	static bool IsGeography(const LogicalType &type);
	static bool ContainsGeography(const LogicalType &type);
	static string GetIcebergType(const LogicalType &type);
	//! GEOMETRY or GEOGRAPHY, the types whose Iceberg bounds are a bounding box
	static bool IsSpatial(const LogicalType &type);
};

} // namespace duckdb
