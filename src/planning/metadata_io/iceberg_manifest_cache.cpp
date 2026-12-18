#include "planning/metadata_io/iceberg_manifest_cache.hpp"

#include "core/metadata/manifest/avro/iceberg_avro_multi_file_list.hpp"
#include "core/metadata/manifest/avro/avro_manifest_cache.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "iceberg_logging.hpp"
#include "planning/scan_plan/iceberg_scan_plan_context.hpp"

namespace duckdb {

namespace {

idx_t ValueMemory(const Value &value) {
	// Include the logical type/extra-info allocation, even for shared types.
	idx_t size = 64 + value.type().ToString().size();
	if (value.IsNull()) {
		return size;
	}
	if (value.type().InternalType() == PhysicalType::VARCHAR) {
		return size + sizeof(string) + StringValue::Get(value).capacity() + 1;
	}
	optional_ptr<const vector<Value>> children;
	switch (value.type().id()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::UNION:
		children = &StructValue::GetChildren(value);
		break;
	case LogicalTypeId::LIST:
	case LogicalTypeId::MAP:
		children = &ListValue::GetChildren(value);
		break;
	case LogicalTypeId::ARRAY:
		children = &ArrayValue::GetChildren(value);
		break;
	default:
		break;
	}
	if (children) {
		size += sizeof(vector<Value>) + children->capacity() * sizeof(Value);
		for (auto &child : *children) {
			size += ValueMemory(child);
		}
	}
	return size;
}

template <class T>
idx_t MapMemory(idx_t buckets, idx_t entries) {
	return buckets * sizeof(void *) +
	       entries * (sizeof(typename unordered_map<int32_t, T>::value_type) + 3 * sizeof(void *));
}

template <class T>
idx_t MapMemory(const unordered_map<int32_t, T> &map) {
	return MapMemory<T>(map.bucket_count(), map.size());
}

void KeyPart(string &key, const string &part) {
	key += std::to_string(part.size()) + ":" + part;
}

string ManifestFileKey(FileSystem &fs, const IcebergFileSecret &secret, const IcebergTableMetadata &metadata,
                       const string &location, optional<int64_t> length) {
	auto path = fs.ExpandPath(location);
	if (!FileSystem::IsRemoteFile(path) && !fs.IsPathAbsolute(path)) {
		path = fs.JoinPath(FileSystem::GetWorkingDirectory(), path);
	}
	string key;
	KeyPart(key, secret.cache_scope);
	KeyPart(key, metadata.table_uuid);
	KeyPart(key, metadata.location);
	KeyPart(key, path);
	KeyPart(key, length ? std::to_string(*length) : string());
	return key;
}

void AddPartitionSpecs(string &key, const IcebergTableMetadata &metadata) {
	map<int32_t, string> specs;
	for (auto &spec : metadata.partition_specs) {
		specs.emplace(spec.first, spec.second.FieldsToJSONString());
	}
	for (auto &spec : specs) {
		KeyPart(key, std::to_string(spec.first));
		KeyPart(key, spec.second);
	}
}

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
			size += ValueMemory(field.value);
		}
	}
	if (entry.content_stats) {
		size += MapMemory(*entry.content_stats);
		for (auto &field : *entry.content_stats) {
			size += ValueMemory(field.second.lower_bound) + ValueMemory(field.second.upper_bound);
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
		size -= MapMemory(stats);
		size += 3 * MapMemory<int64_t>(stats.bucket_count(), stats.size()) +
		        2 * MapMemory<Value>(stats.bucket_count(), stats.size());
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

bool ManifestCacheEnabled(ClientContext &context) {
	Value setting;
	return context.TryGetCurrentSetting(ENABLE_MANIFEST_CACHE_CONFIG_VARIABLE, setting) && setting.GetValue<bool>();
}

string ParquetManifestBindingKey(const IcebergScanPlanContext &context) {
	string key;
	KeyPart(key, context.path);
	map<uint64_t, string> types;
	for (auto &field : context.schema.GetSourceIdMap()) {
		types.emplace(field.first,
		              IcebergTableSchema::GetFromColumnIndex(context.schema.columns, field.second, 0).type.ToString());
	}
	for (auto &field : types) {
		KeyPart(key, std::to_string(field.first));
		KeyPart(key, field.second);
	}
	KeyPart(key, "specs");
	AddPartitionSpecs(key, context.metadata);
	return key;
}

string ParquetManifestCacheKey(const IcebergScanPlanContext &context, const string &binding_key, const string &path,
                               optional<int64_t> size) {
	return ManifestFileKey(context.fs, context.file_secret, context.metadata, path, size) + binding_key;
}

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
			size += ValueMemory(field.value);
		}
		size += file.equality_ids.capacity() * sizeof(int32_t) + file.split_offsets.capacity() * sizeof(int64_t);
		size += MapMemory(file.column_sizes) + MapMemory(file.value_counts) + MapMemory(file.null_value_counts) +
		        MapMemory(file.nan_value_counts) + MapMemory(file.lower_bounds) + MapMemory(file.upper_bounds);
		for (auto &bound : file.lower_bounds) {
			size += ValueMemory(bound.second);
		}
		for (auto &bound : file.upper_bounds) {
			size += ValueMemory(bound.second);
		}
	}
	return size;
}

string ManifestCacheKey(const IcebergManifestFileScanInfo &scan, idx_t manifest_idx) {
	auto &file = scan.manifest_files[manifest_idx].GetFile();
	auto key = ManifestFileKey(scan.fs, scan.file_secret, scan.metadata, scan.GetManifestPath(manifest_idx),
	                           file.manifest_length);
	KeyPart(key, std::to_string(file.partition_spec_id));
	// A manifest without a content header uses the descriptor to decide whether to build a delete index.
	KeyPart(key, std::to_string(static_cast<int32_t>(file.content)));
	KeyPart(key, std::to_string(scan.metadata.iceberg_version));
	// Use the actual merged Avro target types, not a table-local numeric schema ID.
	for (auto &field : scan.partition_field_id_to_type) {
		KeyPart(key, std::to_string(field.first));
		KeyPart(key, field.second.ToString());
		if (field.second.id() == LogicalTypeId::VARIANT) {
			for (auto &spec : scan.partition_types_by_spec) {
				auto type = spec.second.find(field.first);
				if (type != spec.second.end()) {
					KeyPart(key, std::to_string(spec.first));
					KeyPart(key, type->second.ToString());
				}
			}
		}
	}
	KeyPart(key, "specs");
	// All specs affect v1 header resolution and whether DATE-to-INTEGER day casts are enabled.
	AddPartitionSpecs(key, scan.metadata);
	return key;
}

IcebergAvroDeleteManifest::IcebergAvroDeleteManifest(IcebergManifestMetadata metadata_p,
                                                     shared_ptr<const vector<IcebergManifestEntry>> entries_p,
                                                     ClientContext &context, const IcebergPartitionSpec &spec)
    : IcebergAvroManifest(std::move(metadata_p), std::move(entries_p)),
      delete_index(make_shared_ptr<IcebergDeleteCandidateIndex>(context, entries, spec)) {
}

IcebergParsedManifest::IcebergParsedManifest(ClientContext &context, IcebergManifestListEntry &source,
                                             const IcebergTableMetadata &metadata, idx_t key_size)
    : header(source.manifest_header), estimated_memory(sizeof(*this) + 2 * key_size + 128) {
	auto entries = source.ShareManifestEntries();
	estimated_memory += EstimateManifestEntries(*entries);
	// The ordered map has both a vector and a hash directory, with private capacities.
	// Conservatively allow 2x growth in both containers and two copies of each key.
	estimated_memory += header.size() * 4 * (sizeof(pair<string, Value>) + 4 * sizeof(void *));
	for (auto &field : header) {
		estimated_memory += 2 * (field.first.capacity() + 1) + ValueMemory(field.second);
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
		auto deletes =
		    make_shared_ptr<const IcebergAvroDeleteManifest>(manifest_metadata, std::move(entries), context, *spec);
		estimated_memory += sizeof(IcebergAvroDeleteManifest) + deletes->delete_index->EstimatedIndexMemory();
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
		auto payload = make_shared_ptr<IcebergParsedManifest>(context, manifest, info.metadata, miss.second.size());
		payload->Validate(info, manifest, streaming);
		payloads.push_back(std::move(payload));
	}
	context.InterruptCheck();
	for (idx_t i = 0; i < payloads.size(); i++) {
		auto &miss = misses[i];
		auto &manifest = info.manifest_files[miss.first];
		manifest.parsed_manifest = payloads[i];
		ObjectCache::GetObjectCache(context).PutWithTypePrefix<IcebergParsedManifest>(miss.second, payloads[i]);
		if (payloads[i]->DeleteIndex()) {
			DUCKDB_LOG(context, IcebergLogType,
			           "Iceberg metadata phase=delete_candidate_index scope=manifest_cache delete_index_builds=1");
		}
	}
}

const vector<IcebergManifestEntry> &IcebergManifestListEntry::GetManifestEntries() const {
	if (parsed_manifest) {
		return parsed_manifest->Entries();
	}
	if (shared_entries) {
		return *shared_entries;
	}
	D_ASSERT(manifest_entries);
	return *manifest_entries;
}

vector<IcebergManifestEntry> &IcebergManifestListEntry::GetOrCreateManifestEntries() {
	if (parsed_manifest) {
		manifest_entries = parsed_manifest->Entries();
		parsed_manifest.reset();
		shared_entries.reset();
	} else if (shared_entries) {
		manifest_entries = *shared_entries;
		shared_entries.reset();
	}
	if (!manifest_entries) {
		manifest_entries.emplace();
	}
	return *manifest_entries;
}

vector<IcebergManifestEntry> IcebergManifestListEntry::TakeManifestEntries() {
	auto result = std::move(GetOrCreateManifestEntries());
	manifest_entries.reset();
	return result;
}

shared_ptr<const vector<IcebergManifestEntry>> IcebergManifestListEntry::ShareManifestEntries() {
	if (parsed_manifest) {
		return parsed_manifest->SharedEntries();
	}
	if (!shared_entries) {
		// Allocate the owner before moving. If allocation, index construction or
		// validation throws, this descriptor still owns every streamed entry.
		auto &entries = GetOrCreateManifestEntries();
		shared_entries = make_shared_ptr<const vector<IcebergManifestEntry>>(std::move(entries));
		manifest_entries.reset();
	}
	return shared_entries;
}

void IcebergManifestListEntry::ResetManifestEntries() {
	manifest_entries.reset();
	shared_entries.reset();
	parsed_manifest.reset();
	manifest_header.clear();
	manifest_metadata.reset();
}

} // namespace duckdb
