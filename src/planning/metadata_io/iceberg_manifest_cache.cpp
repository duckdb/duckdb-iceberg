#include "storage/metadata/iceberg_manifest_cache_utils.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "planning/metadata_io/iceberg_manifest_cache.hpp"

#include "storage/metadata/avro/iceberg_avro_multi_file_list.hpp"
#include "storage/metadata/avro/avro_manifest_cache.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "iceberg_logging.hpp"
#include "planning/scan_plan/iceberg_scan_plan_context.hpp"

namespace duckdb {

void IcebergParsedRootManifest::EstimateMemory(idx_t key_size) {
	estimated_memory = sizeof(*this) + 2 * key_size + 128;
}

void IcebergParsedLeafManifest::EstimateMemory(idx_t key_size) {
	estimated_memory = sizeof(*this) + 2 * key_size + 128;
}

string ParquetManifestBindingKey(const IcebergScanPlanContext &context) {
	string key;
	manifest_cache::KeyPart(key, context.path);
	map<uint64_t, string> types;
	for (auto &field : context.schema.GetSourceIdMap()) {
		types.emplace(field.first,
		              IcebergTableSchema::GetFromColumnIndex(context.schema.columns, field.second, 0).type.ToString());
	}
	for (auto &field : types) {
		manifest_cache::KeyPart(key, std::to_string(field.first));
		manifest_cache::KeyPart(key, field.second);
	}
	manifest_cache::KeyPart(key, "specs");
	manifest_cache::AddPartitionSpecs(key, context.metadata);
	return key;
}

string ParquetManifestCacheKey(const IcebergScanPlanContext &context, const string &binding_key, const string &path,
                               optional<int64_t> size) {
	return manifest_cache::ManifestFileKey(context.fs, context.file_secret, context.metadata, path, size) + binding_key;
}

} // namespace duckdb
