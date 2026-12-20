//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/iceberg_constants.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <cstdint>

namespace duckdb {

//! Table format versions supported by each operation.
static constexpr uint64_t DEFAULT_ICEBERG_FORMAT_VERSION = 2;
static constexpr int32_t MAX_ICEBERG_READ_VERSION = 4;
static constexpr int32_t MAX_ICEBERG_WRITE_VERSION = 3;
static constexpr int32_t MAX_ICEBERG_APPEND_VERSION = 4;
static constexpr int32_t MAX_ICEBERG_DELETE_VERSION = 4;
static constexpr int32_t MAX_ICEBERG_UPDATE_VERSION = 4;
static constexpr int32_t MAX_ICEBERG_MERGE_VERSION = 4;

//! Maximum number of positions in a Mumbling v1 bitmap.
constexpr uint32_t MUMBLING_MAX_POSITIONS = 8192 * 256;

class IcebergConstants {
public:
	static constexpr const char *DefaultGeometryCRS = "OGC:CRS84";
	//! The edge interpolation algorithm of a geography type that doesn't name one, and the only one DuckDB supports
	static constexpr const char *DefaultGeographyAlgorithm = "spherical";
	//! The coordinate systems DuckDB identifies without an extension, by the names DuckDB gives them
	static constexpr const char *DuckDBCoordinateSystems[] = {DefaultGeometryCRS, "OGC:CRS83"};
	//! SQL dialect identifier DuckDB writes/reads for its own Iceberg View representations.
	//! Lowercase matches the convention used by other engines in the Iceberg View Spec (e.g. "spark", "trino").
	static constexpr const char *ViewDuckDBDialect = "duckdb";
	//! Representation `type` value for SQL views per the Iceberg View Spec.
	static constexpr const char *ViewSQLRepresentationType = "sql";
};

} // namespace duckdb
