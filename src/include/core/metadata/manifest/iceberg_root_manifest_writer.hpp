#pragma once

#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "core/metadata/snapshot/iceberg_snapshot.hpp"

namespace duckdb {

//! Write one append attempt's root and leaves, tracking the metadata files created by this attempt.
int64_t WriteIcebergRootManifest(ClientContext &context, CopyFunction &copy, const string &path,
                                 const IcebergTableMetadata &metadata, const IcebergSnapshot &snapshot,
                                 const optional<IcebergRootManifestRef> &parent,
                                 const vector<IcebergManifestListEntry> &manifests,
                                 const vector<IcebergTrackedDataFile> &files, vector<string> &created_metadata_files);

} // namespace duckdb
