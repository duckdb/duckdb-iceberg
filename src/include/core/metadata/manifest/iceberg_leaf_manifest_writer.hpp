#pragma once

#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "duckdb/common/array_ptr.hpp"

namespace duckdb {

struct ParquetManifestWriteContext;

//! A data row awaiting placement, with its explicit identity and the fields needed to summarize a leaf.
struct BufferedManifestDataFile {
	vector<Value> row;
	IcebergTracking tracking;
	int64_t record_count;
	optional<int32_t> spec_id;
};

//! Consume ADDED and EXISTING data rows for one immutable leaf and return its DATA_MANIFEST reference.
IcebergDataManifestRef WriteIcebergLeafManifest(const ParquetManifestWriteContext &write,
                                                array_ptr<BufferedManifestDataFile> files, int64_t first_new_row_id);

} // namespace duckdb
