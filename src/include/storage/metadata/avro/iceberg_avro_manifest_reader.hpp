#pragma once

#include "storage/iceberg_file_secret.hpp"
#include "storage/metadata/iceberg_snapshot_selection.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"

#include <functional>

namespace duckdb {
class DataChunk;

class IcebergManifestFileScanInfo;

namespace manifest_file {

//! Read the original entries, including tombstones, without applying a root's mask or inherited row IDs.
IcebergManifestListEntry ReadManifest(const IcebergManifestFile &file, const IcebergTableMetadata &metadata,
                                      const IcebergSnapshotScanInfo &snapshot_info, ClientContext &context);
void ReadPaths(vector<IcebergManifestListEntry> &manifest_files, const IcebergTableMetadata &metadata,
               ClientContext &context, const IcebergFileSecret &file_secret,
               const std::function<void(const string &)> &visit_path);

//! Append the physical rows in a read_avro output chunk.
void DecodeEntries(DataChunk &chunk, ClientContext &context, const IcebergManifestFileScanInfo &scan_info,
                   const IcebergManifestMetadata &manifest, vector<IcebergManifestEntry> &result);

} // namespace manifest_file
} // namespace duckdb
