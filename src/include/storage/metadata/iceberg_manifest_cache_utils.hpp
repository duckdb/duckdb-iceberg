#pragma once

#include "core/metadata/iceberg_table_metadata.hpp"
#include "storage/iceberg_file_secret.hpp"

namespace duckdb {

namespace manifest_cache {
idx_t ValueMemory(const Value &value);
void KeyPart(string &key, const string &part);
string ManifestFileKey(FileSystem &fs, const IcebergFileSecret &secret, const IcebergTableMetadata &metadata,
                       const string &location, optional<int64_t> length);
void AddPartitionSpecs(string &key, const IcebergTableMetadata &metadata);

template <class T>
idx_t MapMemory(idx_t buckets, idx_t entries) {
	return buckets * sizeof(void *) +
	       entries * (sizeof(typename unordered_map<int32_t, T>::value_type) + 3 * sizeof(void *));
}

template <class T>
idx_t MapMemory(const unordered_map<int32_t, T> &map) {
	return MapMemory<T>(map.bucket_count(), map.size());
}

} // namespace manifest_cache

bool ManifestCacheEnabled(ClientContext &context);

} // namespace duckdb
