#pragma once

#include "duckdb/common/types.hpp"

namespace duckdb {

//! The edge-interpolation algorithms of an Iceberg geography type
enum class IcebergEdgeAlgorithm : uint8_t { SPHERICAL, VINCENTY, THOMAS, ANDOYER, KARNEY };

//! An Iceberg geography field is a DuckDB GEOGRAPHY with the field's CRS. DuckDB's type has no edge-interpolation
//! algorithm, and does not always name the CRS as the catalog does, so both are kept next to the type, in the
//! IcebergColumnDefinition.
struct IcebergGeographyType {
	//! Parse `geography`, `geography(<crs>)` or `geography(<crs>, <algorithm>)`. `catalog_crs` is set to the CRS as
	//! the catalog spells it when the returned type does not name it that way: DuckDB spells a CRS it ships in its own
	//! letter case, names a full definition by the name inside it, and has no CRS for text its CRS parser rejects.
	static LogicalType Parse(const string &iceberg_type, IcebergEdgeAlgorithm &algorithm, string &catalog_crs);
	//! The Iceberg type of a GEOGRAPHY type: `geography(<crs>, <algorithm>)`. The CRS is `catalog_crs` for a field
	//! that has one, and the identifier of the type's CRS otherwise.
	static string ToIcebergType(const LogicalType &type, IcebergEdgeAlgorithm algorithm,
	                            const string &catalog_crs = string());
	//! The name of the algorithm as written in an Iceberg type
	static const char *AlgorithmName(IcebergEdgeAlgorithm algorithm);
};

} // namespace duckdb
