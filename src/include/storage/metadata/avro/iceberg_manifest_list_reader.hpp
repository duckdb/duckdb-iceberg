#pragma once

#include "storage/iceberg_file_secret.hpp"
#include "storage/metadata/iceberg_snapshot_selection.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"

namespace duckdb {
namespace manifest_list {

IcebergManifestList ReadManifestList(const IcebergSnapshotScanInfo &snapshot_info, const IcebergTableMetadata &metadata,
                                     ClientContext &context, const string &path, IcebergFileSecret file_secret);

void LoadManifestFiles(const IcebergSnapshotScanInfo &snapshot_info, const IcebergTableMetadata &metadata,
                       ClientContext &context, vector<IcebergManifestListEntry> &result,
                       IcebergFileSecret file_secret = {}, optional_ptr<const string> moved_table_location = nullptr);

} // namespace manifest_list
} // namespace duckdb
