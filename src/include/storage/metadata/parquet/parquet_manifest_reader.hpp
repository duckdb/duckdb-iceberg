#pragma once

#include "storage/iceberg_file_secret.hpp"
#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/multi_file/multi_file_data.hpp"

namespace duckdb {
class DataChunk;

struct ParquetManifestScan;
struct IcebergFileSecret;
struct IcebergRootManifestRef;

//! Read one resolved manifest with its table-scoped file options. Entry indexes are physical row positions.
//! Locations and inheritable tracking fields are returned as stored in the file.
class ParquetManifestReader {
public:
	ParquetManifestReader(ClientContext &context, const OpenFileInfo &file,
	                      optional_ptr<vector<MultiFileColumnDefinition>> projected_columns = nullptr);
	~ParquetManifestReader();
	const IcebergTrackedManifestHeader header;
	//! Append the next physical Parquet chunk. Returns false at EOF.
	bool ReadEntries(vector<IcebergTrackedDataFile> &entries, IcebergMetadataReservation &memory);
	idx_t RowsRead() const;
	//! The append writer copies live rows in their physical schema, including nested optional metadata.
	optional_ptr<DataChunk> ReadRootChunk(vector<IcebergTrackedFile> &entries);
	optional_ptr<DataChunk> ReadLeafChunk(vector<IcebergTrackedDataFile> &entries);

	static OpenFileInfo ResolveFile(const string &table_location, const string &location, optional<int64_t> size,
	                                const IcebergFileSecret &file_secret);
	static OpenFileInfo ResolveRootFile(const string &table_location, const IcebergRootManifestRef &ref,
	                                    const IcebergFileSecret &file_secret);

	static IcebergRootManifest ReadRoot(ClientContext &context, const OpenFileInfo &file);
	static IcebergLeafManifest ReadLeaf(ClientContext &context, const OpenFileInfo &file);

private:
	unique_ptr<ParquetManifestScan> scan;
};

} // namespace duckdb
