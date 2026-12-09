#pragma once

#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "core/metadata/snapshot/iceberg_snapshot.hpp"

namespace duckdb {

//! Write one append attempt's root and return its final Parquet length, including the footer.
int64_t WriteIcebergRootManifest(ClientContext &context, CopyFunction &copy, const string &path,
                                 const IcebergTableMetadata &metadata, int32_t schema_id,
                                 const optional<IcebergRootManifestRef> &parent,
                                 const vector<IcebergManifestListEntry> &manifests,
                                 const vector<IcebergTrackedDataFile> &files);

} // namespace duckdb
