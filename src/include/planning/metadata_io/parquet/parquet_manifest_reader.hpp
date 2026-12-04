#pragma once

#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "duckdb/common/open_file_info.hpp"

namespace duckdb {

//! Read one resolved manifest with its table-scoped file options. Entry indexes are physical row positions.
//! Locations and inheritable tracking fields are returned as stored in the file.
class ParquetManifestReader {
public:
	static IcebergRootManifest ReadRoot(ClientContext &context, const OpenFileInfo &file);
	static IcebergLeafManifest ReadLeaf(ClientContext &context, const OpenFileInfo &file);
};

} // namespace duckdb
