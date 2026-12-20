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

namespace {

idx_t ColumnFilesMemory(const optional<vector<IcebergColumnFile>> &files) {
	if (!files) {
		return 0;
	}
	idx_t size = files->capacity() * sizeof(IcebergColumnFile);
	for (auto &file : *files) {
		size +=
		    file.location.capacity() + file.file_format.capacity() + 2 + file.field_ids.capacity() * sizeof(int32_t);
		size += file.key_metadata ? file.key_metadata->capacity() : 0;
	}
	return size;
}

idx_t TrackedFieldsMemory(const IcebergTrackedFileFields &entry) {
	idx_t size = entry.location.capacity() + entry.file_format.capacity() + 2;
	size += entry.key_metadata ? entry.key_metadata->capacity() : 0;
	size += entry.split_offsets ? entry.split_offsets->capacity() * sizeof(int64_t) : 0;
	if (entry.partition) {
		size += entry.partition->capacity() * sizeof(IcebergPartitionInfo);
		for (auto &field : *entry.partition) {
			size += manifest_cache::ValueMemory(field.value);
		}
	}
	if (entry.content_stats) {
		size += manifest_cache::MapMemory(*entry.content_stats);
		for (auto &field : *entry.content_stats) {
			size += manifest_cache::ValueMemory(field.second.lower_bound) +
			        manifest_cache::ValueMemory(field.second.upper_bound);
		}
	}
	return size;
}

idx_t TrackedEntryMemory(const IcebergTrackedDataFile &entry, idx_t table_path_size) {
	auto fields = TrackedFieldsMemory(entry);
	// Reserve for the shared scan projection too, even if the loading root masked this entry.
	// Binding can expand one stats map into three count maps and two bound maps.
	idx_t size = 2 * fields + sizeof(IcebergDataFile) + 2 * table_path_size + 64;
	if (entry.content_stats) {
		auto &stats = *entry.content_stats;
		size -= manifest_cache::MapMemory(stats);
		size += 3 * manifest_cache::MapMemory<int64_t>(stats.bucket_count(), stats.size()) +
		        2 * manifest_cache::MapMemory<Value>(stats.bucket_count(), stats.size());
	}
	if (entry.deletion_vector) {
		size += entry.deletion_vector->location.capacity() + 1;
		size += entry.deletion_vector->key_metadata ? entry.deletion_vector->key_metadata->capacity() : 0;
	}
	return size + ColumnFilesMemory(entry.column_files);
}

idx_t ManifestRefMemory(const IcebergManifestRef &ref) {
	auto size = TrackedFieldsMemory(ref);
	for (auto bitmap : {&ref.manifest_info.dv, &ref.tracking.deleted_positions, &ref.tracking.replaced_positions}) {
		if (*bitmap) {
			size += 2 * (*bitmap)->getSizeInBytes() + 64;
		}
	}
	return size;
}

idx_t TrackedEntryMemory(const IcebergDataManifestRef &ref, idx_t) {
	auto leaf = std::get_if<IcebergLeafManifestRef>(&ref.target);
	return ManifestRefMemory(ref) + (leaf ? ColumnFilesMemory(leaf->column_files) : 0);
}

idx_t TrackedEntryMemory(const IcebergDeleteManifestRef &ref, idx_t) {
	return ManifestRefMemory(ref);
}

} // namespace

void IcebergParsedRootManifest::EstimateMemory(idx_t key_size, idx_t table_path_size) {
	estimated_memory = sizeof(*this) + 2 * key_size + 128 +
	                   manifest.entries.capacity() * (sizeof(IcebergTrackedFile) + 2 * sizeof(void *));
	for (auto &entry : manifest.entries) {
		estimated_memory +=
		    std::visit([&](const auto &file) { return TrackedEntryMemory(file, table_path_size); }, entry);
	}
}

void IcebergParsedLeafManifest::EstimateMemory(idx_t key_size, idx_t table_path_size) {
	estimated_memory = sizeof(*this) + 2 * key_size + 128 +
	                   manifest.entries.capacity() * (sizeof(IcebergTrackedDataFile) + 2 * sizeof(void *));
	for (auto &entry : manifest.entries) {
		estimated_memory += TrackedEntryMemory(entry, table_path_size);
	}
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
