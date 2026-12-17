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
	//! A ref's retention, as the columns of Iceberg's refs metadata table name it. They are the columns of
	//! iceberg_refs and the named parameters of iceberg_create_branch and friends.
	static constexpr const char *RefMaxReferenceAge = "max_reference_age_in_ms";
	static constexpr const char *RefMinSnapshotsToKeep = "min_snapshots_to_keep";
	static constexpr const char *RefMaxSnapshotAge = "max_snapshot_age_in_ms";
	//! Spark's table name suffixes that select a snapshot, such as 'ns.t.branch_x' (see IcebergTableSelector)
	static constexpr const char *BranchSelectorPrefix = "branch_";
	static constexpr const char *TagSelectorPrefix = "tag_";
};

} // namespace duckdb
