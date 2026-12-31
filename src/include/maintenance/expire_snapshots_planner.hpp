#pragma once

#include "duckdb/common/optional.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/parser/qualified_name.hpp"

namespace duckdb {

struct IcebergTableMetadata;

struct ExpireSnapshotsPlanInput {
	QualifiedName table_name;
	optional<timestamp_t> older_than;
	optional<int64_t> retain_last;
	vector<int64_t> snapshot_ids;
	//! Delete the files only the expired snapshots reach once the commit succeeded
	bool clean_expired_files = true;
};

struct ExpireSnapshotsPlan {
	vector<int64_t> to_expire;
	//! Branches and tags (never main) whose snapshot is older than their max-ref-age-ms
	vector<string> refs_to_remove;
	int64_t retained_snapshots = 0;
};

//! Select snapshots to remove without mutating table metadata.
ExpireSnapshotsPlan PlanSnapshotExpiration(const IcebergTableMetadata &metadata, const ExpireSnapshotsPlanInput &input,
                                           timestamp_ms_t now);

} // namespace duckdb
