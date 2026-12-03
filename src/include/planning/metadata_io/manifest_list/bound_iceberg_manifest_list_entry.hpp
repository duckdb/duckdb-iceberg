#pragma once

#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "planning/scan_plan/iceberg_resolved_data_file.hpp"

namespace duckdb {

struct BoundIcebergManifestListEntry {
public:
	explicit BoundIcebergManifestListEntry(const IcebergManifestListEntry &entry,
	                                       IcebergRowLineageMode row_lineage_mode = IcebergRowLineageMode::COMMITTED);

public:
	IcebergResolvedDataFile BindEntry(const IcebergManifestEntry &entry);

public:
	const IcebergManifestListEntry &entry;
	const IcebergRowLineageMode row_lineage_mode;

private:
	optional<idx_t> next_row_id;
};

} // namespace duckdb
