#include "duckdb/main/client_context.hpp"
#include "storage/metadata/avro/avro_manifest_cache.hpp"
#include "storage/metadata/iceberg_manifest_cache_utils.hpp"
#include "storage/metadata/avro/iceberg_avro_multi_file_list.hpp"
#include "iceberg_logging.hpp"
#include "duckdb/logging/logger.hpp"

namespace duckdb {

idx_t EstimateManifestEntries(const vector<IcebergManifestEntry> &entries) {
	idx_t size = sizeof(entries) + entries.capacity() * sizeof(IcebergManifestEntry);
	for (auto &entry : entries) {
		auto &file = entry.data_file;
		size += file.file_path.capacity() + file.file_format.capacity() + 2;
		if (file.referenced_data_file) {
			size += file.referenced_data_file->capacity() + 1;
		}
		size += file.partition_info.capacity() * sizeof(IcebergPartitionInfo);
		for (auto &field : file.partition_info) {
			size += manifest_cache::ValueMemory(field.value);
		}
		size += file.equality_ids.capacity() * sizeof(int32_t) + file.split_offsets.capacity() * sizeof(int64_t);
		size += manifest_cache::MapMemory(file.column_sizes) + manifest_cache::MapMemory(file.value_counts) +
		        manifest_cache::MapMemory(file.null_value_counts) + manifest_cache::MapMemory(file.nan_value_counts) +
		        manifest_cache::MapMemory(file.lower_bounds) + manifest_cache::MapMemory(file.upper_bounds);
		for (auto &bound : file.lower_bounds) {
			size += manifest_cache::ValueMemory(bound.second);
		}
		for (auto &bound : file.upper_bounds) {
			size += manifest_cache::ValueMemory(bound.second);
		}
	}
	return size;
}

string ManifestCacheKey(const IcebergManifestFileScanInfo &scan, idx_t manifest_idx) {
	auto &file = scan.manifest_files[manifest_idx].GetFile();
	auto key = manifest_cache::ManifestFileKey(scan.fs, scan.file_secret, scan.metadata,
	                                           scan.GetManifestPath(manifest_idx), file.manifest_length);
	manifest_cache::KeyPart(key, std::to_string(file.partition_spec_id));
	// A manifest without a content header uses the descriptor to decide whether to build a delete index.
	manifest_cache::KeyPart(key, std::to_string(static_cast<int32_t>(file.content)));
	manifest_cache::KeyPart(key, std::to_string(scan.metadata.iceberg_version));
	// Use the actual merged Avro target types, not a table-local numeric schema ID.
	for (auto &field : scan.partition_field_id_to_type) {
		manifest_cache::KeyPart(key, std::to_string(field.first));
		manifest_cache::KeyPart(key, field.second.ToString());
		if (field.second.id() == LogicalTypeId::VARIANT) {
			for (auto &spec : scan.partition_types_by_spec) {
				auto type = spec.second.find(field.first);
				if (type != spec.second.end()) {
					manifest_cache::KeyPart(key, std::to_string(spec.first));
					manifest_cache::KeyPart(key, type->second.ToString());
				}
			}
		}
	}
	manifest_cache::KeyPart(key, "specs");
	// All specs affect v1 header resolution and whether DATE-to-INTEGER day casts are enabled.
	manifest_cache::AddPartitionSpecs(key, scan.metadata);
	return key;
}

IcebergParsedManifest::IcebergParsedManifest(IcebergManifestListEntry &source, const IcebergTableMetadata &metadata,
                                             idx_t key_size)
    : header(source.manifest_header), estimated_memory(sizeof(*this) + 2 * key_size + 128) {
	auto entries = source.ShareManifestEntries();
	estimated_memory += EstimateManifestEntries(*entries);
	// The ordered map has both a vector and a hash directory, with private capacities.
	// Conservatively allow 2x growth in both containers and two copies of each key.
	estimated_memory += header.size() * 4 * (sizeof(pair<string, Value>) + 4 * sizeof(void *));
	for (auto &field : header) {
		estimated_memory += 2 * (field.first.capacity() + 1) + manifest_cache::ValueMemory(field.second);
	}
	auto &manifest_metadata = *source.manifest_metadata;
	if (manifest_metadata.content == IcebergManifestContentType::DELETE) {
		auto spec_id = manifest_metadata.partition_spec_id;
		auto spec = metadata.FindPartitionSpecById(spec_id);
		if (!spec) {
			throw InvalidConfigurationException("Manifest file '%s' key-value metadata references partition-spec-id: "
			                                    "%d, but no spec with that ID exists in the metadata",
			                                    source.GetFile().manifest_path, spec_id);
		}
		auto deletes = make_shared_ptr<const IcebergAvroDeleteManifest>(manifest_metadata, std::move(entries));
		estimated_memory += sizeof(IcebergAvroDeleteManifest);
		contents = std::move(deletes);
	} else {
		contents = make_shared_ptr<const IcebergAvroDataManifest>(manifest_metadata, std::move(entries));
		estimated_memory += sizeof(IcebergAvroDataManifest);
	}
}

IcebergManifestMetadata IcebergParsedManifest::Validate(const IcebergManifestFileScanInfo &scan,
                                                        const IcebergManifestListEntry &manifest,
                                                        bool streaming) const {
	auto &file = manifest.GetFile();
	auto metadata = IcebergManifestMetadata::FromAvroMetadata(header, file.manifest_path, scan.metadata, file);
	file.ValidateHeader(metadata);
	file.ValidateRootEntryCount(Entries().size());
	if (metadata.format_version > scan.metadata.iceberg_version) {
		throw InvalidConfigurationException(
		    "Manifest file has format-version %d, which is newer than the table's format-version %d",
		    metadata.format_version, scan.metadata.iceberg_version);
	}
	if (!scan.metadata.FindPartitionSpecById(metadata.partition_spec_id)) {
		throw InvalidConfigurationException("Manifest file '%s' key-value metadata references partition-spec-id: "
		                                    "%d, but no spec with that ID exists in the metadata",
		                                    file.manifest_path, metadata.partition_spec_id);
	}
	// Streaming misses enforce this before publishing references; hits must enforce it too.
	if (streaming && file.counts && file.counts->FilesComplete()) {
		auto count =
		    *file.counts->added_files_count + *file.counts->existing_files_count + *file.counts->deleted_files_count;
		if (Entries().size() > count) {
			throw InvalidConfigurationException("Manifest '%s' contains more entries than its manifest-list counts",
			                                    file.manifest_path);
		}
	}
	return metadata;
}

AvroManifestCache::AvroManifestCache(ClientContext &context, IcebergManifestFileScanInfo &info, bool streaming)
    : context(context), info(info), enabled(ManifestCacheEnabled(context)),
      streaming(streaming), metrics {context, info} {
}

AvroManifestReadMetrics::~AvroManifestReadMetrics() {
	DUCKDB_LOG(context, IcebergLogType,
	           "Iceberg metadata phase=manifest_parse scope=avro_scan manifest_parses=%llu "
	           "manifest_entries_converted=%llu",
	           info.manifest_parses.load(), info.manifest_entries_converted.load());
	DUCKDB_LOG(context, IcebergLogType,
	           "Iceberg metadata phase=manifest_cache scope=avro_scan parsed_manifest_hits=%llu "
	           "parsed_manifest_misses=%llu",
	           cache_hits, cache_misses);
}

bool AvroManifestCache::TryGet(idx_t index) {
	if (!enabled) {
		return false;
	}
	auto key = ManifestCacheKey(info, index);
	auto cached = ObjectCache::GetObjectCache(context).GetWithTypePrefix<IcebergParsedManifest>(key);
	if (!cached) {
		misses.emplace_back(index, std::move(key));
		metrics.cache_misses++;
		return false;
	}
	auto &manifest = info.manifest_files[index];
	auto metadata = cached->Validate(info, manifest, streaming);
	manifest.ResetManifestEntries();
	info.SetManifestMetadata(index, std::move(metadata));
	manifest.parsed_manifest = std::move(cached);
	metrics.cache_hits++;
	return true;
}

void AvroManifestCache::Publish() {
	context.InterruptCheck();
	// Cached payloads validate their count below. An uncached root scan must check it as well.
	if (!enabled) {
		for (auto index : info.manifest_indexes) {
			auto &manifest = info.manifest_files[index];
			manifest.GetFile().ValidateRootEntryCount(
			    manifest.HasManifestEntries() ? manifest.GetManifestEntries().size() : 0);
		}
	}
	// Build and validate the entire load before touching the shared cache.
	vector<shared_ptr<IcebergParsedManifest>> payloads;
	for (auto &miss : misses) {
		auto &manifest = info.manifest_files[miss.first];
		auto payload = make_shared_ptr<IcebergParsedManifest>(manifest, info.metadata, miss.second.size());
		payload->Validate(info, manifest, streaming);
		payloads.push_back(std::move(payload));
	}
	context.InterruptCheck();
	for (idx_t i = 0; i < payloads.size(); i++) {
		auto &miss = misses[i];
		auto &manifest = info.manifest_files[miss.first];
		manifest.parsed_manifest = payloads[i];
		ObjectCache::GetObjectCache(context).PutWithTypePrefix<IcebergParsedManifest>(miss.second, payloads[i]);
	}
}

} // namespace duckdb
