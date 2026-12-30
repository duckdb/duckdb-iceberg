#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/unordered_map.hpp"

#include "core/metadata/manifest/iceberg_manifest.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"

namespace duckdb {

struct IcebergTableMetadata;

//! Every live data file of a snapshot by path, with the manifest and entry that hold it. Content file uniqueness
//! allows one live entry per path.
using LiveDataFiles = unordered_map<string, std::pair<const IcebergManifest *, const IcebergManifestEntry *>>;
LiveDataFiles CollectLiveDataFiles(const vector<IcebergManifestListEntry> &manifest_files);

enum class DeleteApplyMatch { NO, YES, AMBIGUOUS };
//! Whether a position delete file is written for the data file's spec and partition values, compared by partition
//! field id. A missing spec or partition value is ambiguous.
DeleteApplyMatch PositionDeletePartitionMatch(const IcebergTableMetadata &metadata,
                                              const IcebergManifest &delete_manifest,
                                              const IcebergManifestEntry &delete_entry,
                                              const IcebergManifest &data_manifest,
                                              const IcebergManifestEntry &data_entry);

} // namespace duckdb
