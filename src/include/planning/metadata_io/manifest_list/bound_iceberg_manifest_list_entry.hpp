#pragma once

#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "planning/scan_plan/iceberg_resolved_data_file.hpp"

namespace duckdb {

struct BoundIcebergManifestListEntry {
public:
	explicit BoundIcebergManifestListEntry(const IcebergManifestListEntry &entry,
	                                       IcebergRowLineageMode row_lineage_mode = IcebergRowLineageMode::COMMITTED);

public:
	//! Bind in physical entry order so inherited row IDs advance across masked files.
	IcebergResolvedDataFile BindEntry(idx_t position);

public:
	const IcebergManifestListEntry &entry;
	const IcebergRowLineageMode row_lineage_mode;

private:
	optional<int64_t> next_row_id;
};

} // namespace duckdb
