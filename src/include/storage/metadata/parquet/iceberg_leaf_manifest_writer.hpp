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

//! Write one immutable leaf and summarize its data rows by tracking status.
IcebergDataManifestRef WriteIcebergLeafManifest(const ParquetManifestWriteContext &write,
                                                array_ptr<BufferedManifestDataFile> files, int64_t first_new_row_id);

//! Mask superseded entries of a Parquet or legacy Avro data manifest and write their live versions to a V4 leaf.
optional<IcebergDataManifestRef> UpdateIcebergLeafManifest(const ParquetManifestWriteContext &write,
                                                           IcebergDataManifestRef &ref);

//! Mask live Avro delete entries whose positions have been consolidated into a V4 data file's vector.
bool UpdateIcebergDeleteManifest(const ParquetManifestWriteContext &write, IcebergDeleteManifestRef &ref);

} // namespace duckdb
