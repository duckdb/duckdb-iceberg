#pragma once

#include "iceberg_options.hpp"
#include "storage/iceberg_file_secret.hpp"
#include "storage/metadata/iceberg_snapshot_selection.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"

namespace duckdb {

struct IcebergManifestListScan {
	static unique_ptr<IcebergLoadedManifestList> Load(const string &iceberg_path, const IcebergTableMetadata &metadata,
	                                                  const IcebergSnapshotScanInfo &snapshot_info,
	                                                  ClientContext &context, const IcebergOptions &options,
	                                                  IcebergFileSecret file_secret = {});
};

} // namespace duckdb
