#pragma once

#include "core/metadata/manifest/iceberg_manifest_list.hpp"

namespace duckdb {
namespace manifest_list {

void ReadManifestList(const IcebergSnapshotScanInfo &snapshot_info, const IcebergTableMetadata &metadata,
                      ClientContext &context, const string &path, vector<IcebergManifestListEntry> &result,
                      IcebergFileSecret file_secret);

} // namespace manifest_list
} // namespace duckdb
