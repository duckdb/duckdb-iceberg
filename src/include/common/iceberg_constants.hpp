//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/iceberg_constants.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

// store any constant Iceberg strings
class IcebergConstants {
public:
	static constexpr const char *DefaultGeometryCRS = "OGC:CRS84";
	//! The coordinate systems DuckDB identifies without an extension, by the names DuckDB gives them
	static constexpr const char *DuckDBCoordinateSystems[] = {DefaultGeometryCRS, "OGC:CRS83"};
	//! SQL dialect identifier DuckDB writes/reads for its own Iceberg View representations.
	//! Lowercase matches the convention used by other engines in the Iceberg View Spec (e.g. "spark", "trino").
	static constexpr const char *ViewDuckDBDialect = "duckdb";
	//! Representation `type` value for SQL views per the Iceberg View Spec.
	static constexpr const char *ViewSQLRepresentationType = "sql";
	//! The branch that holds the table's current snapshot
	static constexpr const char *MainBranch = "main";
	//! Snapshot reference types, as the table metadata spells them
	static constexpr const char *RefTypeBranch = "branch";
	static constexpr const char *RefTypeTag = "tag";
	//! Spark's table name suffixes that select a snapshot, such as 'ns.t.branch_x' (see IcebergTableSelector)
	static constexpr const char *BranchSelectorPrefix = "branch_";
	static constexpr const char *TagSelectorPrefix = "tag_";
};

} // namespace duckdb
