#pragma once

#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "duckdb/common/open_file_info.hpp"

namespace duckdb {

struct ParquetManifestScan;

//! Read one resolved manifest with its table-scoped file options. Entry indexes are physical row positions.
//! Locations and inheritable tracking fields are returned as stored in the file.
class ParquetManifestReader {
public:
	ParquetManifestReader(ClientContext &context, const OpenFileInfo &file);
	~ParquetManifestReader();
	const IcebergTrackedManifestHeader header;
	//! Append the next physical Parquet chunk. Returns false at EOF.
	bool ReadEntries(vector<IcebergTrackedDataFile> &entries);
	idx_t RowsRead() const;

	static IcebergRootManifest ReadRoot(ClientContext &context, const OpenFileInfo &file);
	static IcebergLeafManifest ReadLeaf(ClientContext &context, const OpenFileInfo &file);

private:
	unique_ptr<ParquetManifestScan> scan;
};

} // namespace duckdb
