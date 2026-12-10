#pragma once

#include "core/metadata/manifest/iceberg_manifest.hpp"
#include "planning/iceberg_row_lineage.hpp"

namespace duckdb {

struct IcebergDeleteFile;

//! The provider owns the file and its metrics for the lifetime of the scan.
//! Inherited values belong to the snapshot reading it.
struct IcebergResolvedDataFile {
	const IcebergDataFile &file;
	int32_t partition_spec_id;
	//! A tombstone may lack a sequence number. A scan task requires one.
	optional<sequence_number_t> sequence_number;
	optional<int64_t> first_row_id;
	IcebergRowLineageMode row_lineage_mode;
	//! The planner records partition information for tombstones as well as live files.
	bool is_live;
	//! A live V4 tracked entry can supply its own row deletes without a delete manifest.
	shared_ptr<const IcebergDeleteFile> deletion_vector = nullptr;
	//! Owned by the root manifest. An UPDATE uses this to revisit only the affected leaves.
	optional_ptr<const string> leaf_location = nullptr;
};

} // namespace duckdb
