#pragma once

#include "iceberg_options.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"

namespace duckdb {

struct IcebergTableMetadataIO {
	//! Version extraction and identification
	static bool UnsafeVersionGuessingEnabled(ClientContext &context);
	static string GetTableVersionFromHint(const string &path, FileSystem &fs, string version_format);
	static string GuessTableVersion(const string &meta_path, FileSystem &fs, const IcebergOptions &options);
	static string PickTableVersion(const vector<OpenFileInfo> &found_metadata, const string &glob);
	static string GetMetaDataPath(ClientContext &context, const string &path, FileSystem &fs,
	                              const IcebergOptions &options);
	//! Opens `file` with its extended information, such as its named secret
	static rest_api_objects::TableMetadata Parse(const OpenFileInfo &file, FileSystem &fs,
	                                             const string &metadata_compression_codec,
	                                             optional_ptr<Context> remote_cache_context = nullptr);
	static string GetDataPath(const IcebergTableMetadata &metadata, FileSystem &fs);
	static string GetMetadataPath(const IcebergTableMetadata &metadata, FileSystem &fs);
	static void WriteMetadata(const IcebergTableMetadata &metadata, ClientContext &context, const string &path);
	static bool WriteVersionHint(ClientContext &context, const string &path, const string &version_hint);
};

} // namespace duckdb
