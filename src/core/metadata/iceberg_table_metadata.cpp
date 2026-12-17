#include "core/metadata/iceberg_table_metadata.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/operator/cast_operators.hpp"

#include "common/iceberg_utils.hpp"
#include "catalog/rest/api/catalog_utils.hpp"
#include "core/metadata/snapshot/iceberg_snapshot.hpp"
#include "rest_catalog/objects/list.hpp"
#include "catalog/rest/api/iceberg_create_table_request.hpp"
#include "iceberg_options.hpp"

namespace duckdb {

//! Puffin blob type of a column's distinct-value sketch; the writer records the estimate in the 'ndv' property
static constexpr const char *THETA_SKETCH_BLOB_TYPE = "apache-datasketches-theta-v1";
static constexpr const char *NDV_PROPERTY = "ndv";

optional<int64_t> IcebergStatisticsBlob::GetDistinctCount() const {
	if (type != THETA_SKETCH_BLOB_TYPE || fields.size() != 1) {
		return optional<int64_t>();
	}
	auto property = properties.find(NDV_PROPERTY);
	if (property == properties.end()) {
		return optional<int64_t>();
	}
	int64_t distinct_count;
	if (!TryCast::Operation<string_t, int64_t>(string_t(property->second), distinct_count, true) ||
	    distinct_count < 0) {
		return optional<int64_t>();
	}
	return distinct_count;
}

optional<int64_t> IcebergStatisticsFile::GetDistinctCount(int32_t field_id) const {
	for (auto &blob : blobs) {
		if (blob.fields.size() != 1 || blob.fields[0] != field_id) {
			continue;
		}
		auto distinct_count = blob.GetDistinctCount();
		if (distinct_count) {
			return distinct_count;
		}
	}
	return optional<int64_t>();
}

optional_ptr<const IcebergTableSchema> IcebergTableMetadataSchemas::FindSchemaWithFieldId(int32_t field_id) const {
	for (auto it = schemas.rbegin(); it != schemas.rend(); ++it) {
		if (it->second->GetSourceIdMap().count(field_id)) {
			return it->second;
		}
	}
	return nullptr;
}

optional_ptr<const IcebergColumnDefinition> IcebergTableMetadataSchemas::FindColumnByFieldId(int32_t field_id) const {
	auto schema = FindSchemaWithFieldId(field_id);
	return schema ? schema->TryGetColumnByFieldId(field_id) : nullptr;
}

const IcebergTableSchema &IcebergTableMetadataSchemas::GetSchemaFromId(int32_t schema_id) const {
	auto it = schemas.find(schema_id);
	if (it == schemas.end()) {
		throw InvalidConfigurationException("Schema id %d not found in Iceberg metadata", schema_id);
	}
	if (it->second->columns.empty()) {
		throw InvalidConfigurationException("Iceberg schema %d contains no fields", schema_id);
	}
	return *it->second;
}

void IcebergTableMetadataSchemas::ForEachSchema(const std::function<void(const IcebergTableSchema &)> &callback) const {
	for (auto &entry : schemas) {
		callback(*entry.second);
	}
}

bool IcebergTableMetadataSchemas::IsEmpty() const {
	return schemas.empty();
}

//! ----------- Select Snapshot -----------

optional_ptr<const IcebergSnapshot> IcebergTableMetadata::FindSnapshotByIdInternal(int64_t target_id) const {
	auto it = snapshots.find(target_id);
	if (it == snapshots.end()) {
		return nullptr;
	}
	return it->second;
}

optional_ptr<const IcebergSnapshot> IcebergTableMetadata::GetSnapshotByTimestampMS(timestamp_ms_t timestamp) const {
	// Per Iceberg spec, point-in-time resolution should use snapshot-log (the
	// history of refs.main). Searching the global snapshots map would incorrectly
	// pick side-branch tips - see duckdb-iceberg#969.
	//
	// All comparisons below are in raw epoch-millis: snapshot_log stores ms, and
	// we convert the incoming lookup timestamp to ms once here.
	if (!snapshot_log.empty()) {
		// snapshot_log is sorted ascending by timestamp_ms; walk newest-first and
		// return the first entry whose snapshot still exists in the snapshots map
		// (spec allows expired snapshots to leave dangling log entries).
		for (auto it = snapshot_log.rbegin(); it != snapshot_log.rend(); ++it) {
			if (it->second <= timestamp) {
				if (auto snap = FindSnapshotByIdInternal(it->first)) {
					return snap;
				}
			}
		}
		return nullptr;
	}

	// scan all snapshots for the largest timestamp_ms <= target.
	optional_ptr<const IcebergSnapshot> max_snapshot = nullptr;
	for (auto &it : snapshots) {
		auto &snapshot = it.second;
		const bool can_be_seen_by_transaction = snapshot.timestamp_ms <= timestamp;
		if (!can_be_seen_by_transaction) {
			continue;
		}
		if (!max_snapshot || snapshot.timestamp_ms >= max_snapshot->timestamp_ms) {
			max_snapshot = snapshot;
		}
	}
	return max_snapshot;
}

const IcebergTableSchema &IcebergTableMetadata::GetSchemaFromId(int32_t schema_id) const {
	return schemas.GetSchemaFromId(schema_id);
}

optional_ptr<const IcebergPartitionSpec> IcebergTableMetadata::FindPartitionSpecById(int32_t spec_id) const {
	auto it = partition_specs.find(spec_id);
	if (it == partition_specs.end()) {
		return nullptr;
	}
	return it->second;
}

optional_ptr<const IcebergPartitionSpec> IcebergTableMetadata::FindDataFilePartitionSpec(int32_t spec_id) const {
	if (iceberg_version >= 4 && spec_id == IcebergPartitionSpec::NO_SPEC_ID) {
		static const IcebergPartitionSpec unpartitioned(IcebergPartitionSpec::NO_SPEC_ID);
		return unpartitioned;
	}
	return FindPartitionSpecById(spec_id);
}

optional_ptr<const IcebergSortOrder> IcebergTableMetadata::FindSortOrderById(int32_t sort_id) const {
	auto it = sort_specs.find(sort_id);
	if (it == sort_specs.end()) {
		return nullptr;
	}
	return it->second;
}

optional_ptr<const IcebergStatisticsFile> IcebergTableMetadata::FindStatisticsFile(int64_t snapshot_id) const {
	for (auto &file : statistics) {
		if (file.snapshot_id == snapshot_id) {
			return &file;
		}
	}
	return nullptr;
}

const unordered_map<int32_t, IcebergSortOrder> &IcebergTableMetadata::GetSortOrderSpecs() const {
	return sort_specs;
}

const unordered_map<int32_t, IcebergPartitionSpec> &IcebergTableMetadata::GetPartitionSpecs() const {
	return partition_specs;
}

optional_ptr<const IcebergSnapshot> IcebergTableMetadata::GetLatestSnapshot() const {
	if (!current_snapshot_id) {
		return nullptr;
	}
	return GetSnapshotById(*current_snapshot_id);
}

const IcebergTableSchema &IcebergTableMetadata::GetLatestSchema() const {
	return GetSchemaFromId(current_schema_id);
}

bool IcebergTableMetadata::HasPartitionSpec() const {
	auto spec = GetLatestPartitionSpec();
	return !spec.fields.empty();
}

const IcebergPartitionSpec &IcebergTableMetadata::GetLatestPartitionSpec() const {
	auto res = FindPartitionSpecById(default_spec_id);
	if (!res) {
		throw InvalidConfigurationException("Partition spec id %d not found in Iceberg metadata", default_spec_id);
	}
	return *res;
}

bool IcebergTableMetadata::HasSortOrder() const {
	return default_sort_order_id.IsValid();
}

const IcebergSortOrder &IcebergTableMetadata::GetLatestSortOrder() const {
	if (!HasSortOrder()) {
		throw InvalidConfigurationException("Iceberg metadata has no default sort order");
	}
	auto sort_order_id = default_sort_order_id.GetIndex();
	auto res = FindSortOrderById(sort_order_id);
	if (!res) {
		throw InvalidConfigurationException("Sort order id %d not found in Iceberg metadata", sort_order_id);
	}
	return *res;
}

optional_ptr<const IcebergSnapshot> IcebergTableMetadata::GetSnapshotById(int64_t snapshot_id) const {
	auto snapshot = FindSnapshotByIdInternal(snapshot_id);
	if (!snapshot) {
		throw InvalidConfigurationException("Could not find snapshot with id " + to_string(snapshot_id));
	}
	return snapshot;
}

IcebergSnapshotScanInfo IcebergTableMetadata::GetSnapshot(const IcebergSnapshotLookup &lookup) const {
	IcebergSnapshotScanInfo snapshot_info;
	switch (lookup.GetSource()) {
	case SnapshotSource::LATEST:
		snapshot_info.snapshot = GetLatestSnapshot();
		snapshot_info.schema_id = GetCurrentSchemaId();
		return snapshot_info;
	case SnapshotSource::FROM_ID:
		snapshot_info.snapshot = GetSnapshotById(lookup.GetSnapshotId());
		snapshot_info.schema_id = snapshot_info.snapshot->GetSchemaId();
		return snapshot_info;
	case SnapshotSource::FROM_TIMESTAMP:
		snapshot_info.snapshot = GetSnapshotByTimestampMS(lookup.GetSnapshotTimestamp());
		if (!snapshot_info.snapshot) {
			throw InvalidConfigurationException("Could not find snapshot at or before timestamp '%s'",
			                                    Value::TIMESTAMPMS(lookup.GetSnapshotTimestamp()).ToString());
		}
		snapshot_info.schema_id = snapshot_info.snapshot->GetSchemaId();
		return snapshot_info;
	default:
		throw InternalException("SnapshotSource type not implemented");
	}
}

//! ----------- Find Metadata -----------

// Function to generate a metadata file url from version and format string
// default format is "v%s%s.metadata.json" -> v00###-xxxxxxxxx-.gz.metadata.json
static string GenerateMetaDataUrl(FileSystem &fs, const string &meta_path, string &table_version,
                                  const IcebergOptions &options) {
	// TODO: Need to URL Encode table_version
	string compression_suffix = "";
	string url;
	if (options.metadata_compression_codec == "gzip") {
		compression_suffix = ".gz";
	}
	auto version_name_formats = StringUtil::Split(options.version_name_format, ',');
	vector<string> tried_paths;
	for (auto try_format : version_name_formats) {
		url = fs.JoinPath(meta_path, StringUtil::Format(try_format, table_version, compression_suffix));
		tried_paths.push_back(url);
		if (fs.FileExists(url)) {
			return url;
		}
	}

	string error;
	error = StringUtil::Format("Iceberg metadata file not found for table version '%s' using '%s' compression and "
	                           "format(s): '%s', tried paths:\n",
	                           table_version, options.metadata_compression_codec, options.version_name_format);
	error += StringUtil::Join(tried_paths, "\n");
	throw InvalidConfigurationException(error);
}

string IcebergTableMetadata::GetTableVersionFromHint(const string &meta_path, FileSystem &fs,
                                                     string version_file = DEFAULT_VERSION_HINT_FILE) {
	auto version_file_path = fs.JoinPath(meta_path, version_file);
	auto version_file_content = IcebergUtils::FileToString(version_file_path, fs);

	try {
		return version_file_content;
	} catch (std::invalid_argument &e) {
		throw InvalidConfigurationException("Iceberg version hint file contains invalid value");
	} catch (std::out_of_range &e) {
		throw InvalidConfigurationException("Iceberg version hint file contains invalid value");
	}
}

bool IcebergTableMetadata::UnsafeVersionGuessingEnabled(ClientContext &context) {
	Value result;
	(void)context.TryGetCurrentSetting(VERSION_GUESSING_CONFIG_VARIABLE, result);
	return !result.IsNull() && result.GetValue<bool>();
}

string IcebergTableMetadata::GuessTableVersion(const string &meta_path, FileSystem &fs, const IcebergOptions &options) {
	string selected_metadata;
	string version_pattern = "*"; // TODO: Different "table_version" strings could customize this
	string compression_suffix = "";

	auto &metadata_compression_codec = options.metadata_compression_codec;
	auto &version_format = options.version_name_format;

	if (metadata_compression_codec == "gzip") {
		compression_suffix = ".gz";
	}

	for (auto try_format : StringUtil::Split(version_format, ',')) {
		auto glob_pattern = StringUtil::Format(try_format, version_pattern, compression_suffix);

		auto found_versions = fs.Glob(fs.JoinPath(meta_path, glob_pattern));
		if (found_versions.size() > 0) {
			selected_metadata = PickTableVersion(found_versions, glob_pattern);
			if (!selected_metadata.empty()) { // Found one
				return selected_metadata;
			}
		}
	}

	throw InvalidConfigurationException(
	    "Could not guess Iceberg table version using '%s' compression and format(s): '%s'", metadata_compression_codec,
	    version_format);
}

//! The number matched by the glob's wildcard, before any '-'
static optional<int64_t> ParseMetadataVersion(const string &path, const string &glob) {
	auto wildcard = glob.find('*');
	if (wildcard == string::npos) {
		return optional<int64_t>();
	}
	auto prefix = glob.substr(0, wildcard);
	auto suffix = glob.substr(wildcard + 1);
	auto file_name = StringUtil::GetFileName(path);
	if (file_name.size() < prefix.size() + suffix.size() || !StringUtil::StartsWith(file_name, prefix) ||
	    !StringUtil::EndsWith(file_name, suffix)) {
		return optional<int64_t>();
	}
	auto version = file_name.substr(prefix.size(), file_name.size() - prefix.size() - suffix.size());
	version = version.substr(0, version.find('-'));
	for (auto c : version) {
		if (!StringUtil::CharacterIsDigit(c)) {
			return optional<int64_t>();
		}
	}
	int64_t result;
	if (!TryCast::Operation<string_t, int64_t>(string_t(version), result, true)) {
		return optional<int64_t>();
	}
	return result;
}

//! The newest metadata file: the highest version, with files that have no version oldest, then the last path
string IcebergTableMetadata::PickTableVersion(const vector<OpenFileInfo> &found_metadata, const string &glob) {
	optional_ptr<const OpenFileInfo> newest;
	optional<int64_t> newest_version;
	for (auto &file : found_metadata) {
		auto version = ParseMetadataVersion(file.path, glob);
		if (!newest || version > newest_version || (version == newest_version && file.path > newest->path)) {
			newest = &file;
			newest_version = version;
		}
	}
	return newest ? newest->path : string();
}

string IcebergTableMetadata::GetMetaDataPath(ClientContext &context, const string &path, FileSystem &fs,
                                             const IcebergOptions &options) {
	string version_hint;
	string meta_path = fs.JoinPath(path, "metadata");

	auto &table_version = options.table_version;

	if (StringUtil::EndsWith(path, ".json")) {
		// We've been given a real metadata path. Nothing else to do.
		return path;
	}
	if (StringUtil::EndsWith(table_version, ".text") || StringUtil::EndsWith(table_version, ".txt")) {
		// We were given a hint filename
		version_hint = GetTableVersionFromHint(meta_path, fs, table_version);
		return GenerateMetaDataUrl(fs, meta_path, version_hint, options);
	}
	if (table_version != UNKNOWN_TABLE_VERSION) {
		// We were given an explicit version number
		version_hint = table_version;
		return GenerateMetaDataUrl(fs, meta_path, version_hint, options);
	}
	if (fs.FileExists(fs.JoinPath(meta_path, DEFAULT_VERSION_HINT_FILE))) {
		// We're guessing, but a version-hint.text exists so we'll use that
		version_hint = GetTableVersionFromHint(meta_path, fs, DEFAULT_VERSION_HINT_FILE);
		return GenerateMetaDataUrl(fs, meta_path, version_hint, options);
	}
	if (!options.version_explicitly_set && !UnsafeVersionGuessingEnabled(context)) {
		// Make sure we're allowed to guess versions
		throw InvalidConfigurationException(
		    "Failed to read iceberg table. No version was provided and no version-hint could be found, globbing the "
		    "filesystem to locate the latest version is disabled by default as this is considered unsafe and could "
		    "result in reading uncommitted data. To enable this use 'SET %s = true;'",
		    VERSION_GUESSING_CONFIG_VARIABLE);
	}

	// We are allowed to guess to guess from file paths
	return GuessTableVersion(meta_path, fs, options);
}

bool IcebergTableMetadata::HasLastColumnId() const {
	return last_column_id.IsValid();
}

idx_t IcebergTableMetadata::GetLastColumnId() const {
	if (!HasLastColumnId()) {
		throw InvalidConfigurationException("Iceberg metadata is missing 'last-column-id'");
	}
	return last_column_id.GetIndex();
}

void IcebergTableMetadata::SetCurrentSchemaId(int32_t value) {
	current_schema_id = value;
}

int32_t IcebergTableMetadata::GetCurrentSchemaId() const {
	return current_schema_id;
}

const IcebergTableSchema &IcebergTableMetadataSchemas::AddSchemaOrGetExisting(shared_ptr<IcebergTableSchema> schema) {
	if (!schema) {
		throw InternalException("Can't add NULL schema");
	}
	for (auto &it : schemas) {
		auto &item = *it.second;
		if (schema->Equals(item)) {
			return item;
		}
	}
	auto new_schema_id = schema->schema_id;
	auto res = schemas.emplace(new_schema_id, schema->Copy());
	if (!res.second) {
		throw InvalidConfigurationException("Attempted to add schema with id %d, but this already exists in the table!",
		                                    new_schema_id);
	}
	return *res.first->second;
}

const IcebergTableMetadataSchemas &IcebergTableMetadata::GetSchemas() const {
	return schemas;
}

IcebergTableMetadataSchemas &IcebergTableMetadata::GetSchemasMutable() {
	return schemas;
}

optional_ptr<const IcebergColumnDefinition> IcebergTableMetadata::FindColumnByFieldId(int32_t field_id) const {
	return schemas.FindColumnByFieldId(field_id);
}

bool IcebergTableMetadata::HasLastPartitionId() const {
	return last_partition_field_id.IsValid();
}

int32_t IcebergTableMetadata::GetLastPartitionFieldId() const {
	if (!HasLastPartitionId()) {
		throw InvalidConfigurationException("Iceberg metadata is missing 'last-partition-id'");
	}
	return static_cast<int32_t>(last_partition_field_id.GetIndex());
}

//! ----------- Parse the Metadata JSON -----------

rest_api_objects::TableMetadata IcebergTableMetadata::Parse(const OpenFileInfo &file, FileSystem &fs,
                                                            const string &metadata_compression_codec,
                                                            optional_ptr<Context> remote_cache_context) {
	// Metadata files are immutable, unlike version-hint.text. Reuse cached bytes without reopening for validation.
	// Preserve an explicit per-file validation policy.
	OpenFileInfo metadata_file = file;
	metadata_file.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	if (file.extended_info) {
		*metadata_file.extended_info = *file.extended_info;
	}
	metadata_file.extended_info->options.emplace("validate_external_file_cache", Value::BOOLEAN(false));

	string json_content;
	if (metadata_compression_codec == "gzip" || StringUtil::EndsWith(file.path, "gz.metadata.json")) {
		json_content = IcebergUtils::GzFileToString(metadata_file, fs, remote_cache_context);
	} else {
		json_content = IcebergUtils::FileToString(metadata_file, fs, remote_cache_context);
	}
	auto doc = JSONDocument::Parse(json_content.c_str(), json_content.size());
	return rest_api_objects::TableMetadata::FromJSON(doc->GetRoot());
}

IcebergTableMetadata::IcebergTableMetadata(IcebergTableMetadataSchemas schemas) : schemas(std::move(schemas)) {
}

void IcebergTableMetadata::RequireWritableVersion(int32_t max_version) const {
	if (iceberg_version > max_version) {
		throw NotImplementedException("This operation is not supported for Iceberg format-version %d tables",
		                              iceberg_version);
	}
}

IcebergTableMetadata IcebergTableMetadata::FromTableMetadata(const rest_api_objects::TableMetadata &table_metadata,
                                                             const string &fallback_location) {
	if (table_metadata.format_version < 1) {
		throw InvalidConfigurationException(
		    "'format-version' %d in the metadata.json file is not a valid Iceberg format version",
		    table_metadata.format_version);
	}
	if (table_metadata.format_version > MAX_ICEBERG_READ_VERSION) {
		throw NotImplementedException("Iceberg format-version %d is not supported, the highest supported version is %d",
		                              table_metadata.format_version, MAX_ICEBERG_READ_VERSION);
	}
	// Check before loading snapshots: empty encrypted tables must not accept plaintext writes either.
	if (table_metadata.properties && table_metadata.properties->count("encryption.key-id")) {
		throw NotImplementedException("Iceberg table encryption is not supported (encryption.key-id is set)");
	}
	if (table_metadata.encryption_keys && !table_metadata.encryption_keys->empty()) {
		throw NotImplementedException("Iceberg table encryption is not supported (encryption-keys is not empty)");
	}
	map<int32_t, shared_ptr<const IcebergTableSchema>> schemas;
	if (table_metadata.schemas) {
		for (auto &schema : *table_metadata.schemas) {
			if (!schema.object_1.schema_id) {
				throw InvalidConfigurationException(
				    "'schema-id' field is missing from a schema in the metadata.json file");
			}
			schemas.emplace(*schema.object_1.schema_id, IcebergTableSchema::ParseSchema(schema));
		}
	} else if (table_metadata.format_version == 1 && table_metadata.schema) {
		auto schema = table_metadata.schema->Copy();
		if (!schema.object_1.schema_id) {
			schema.object_1.schema_id = 0;
		}
		schemas.emplace(*schema.object_1.schema_id, IcebergTableSchema::ParseSchema(schema));
	}
	IcebergTableMetadata res(IcebergTableMetadataSchemas(std::move(schemas)));

	res.table_uuid = table_metadata.table_uuid;
	if (table_metadata.location) {
		res.location = *table_metadata.location;
	} else if (table_metadata.format_version >= 4 && !fallback_location.empty()) {
		res.location = fallback_location;
	} else {
		throw InvalidConfigurationException("'location' field is missing from the metadata.json file");
	}
	res.iceberg_version = table_metadata.format_version;
	if (!table_metadata.last_updated_ms) {
		throw InvalidConfigurationException("'last-updated-ms' field is missing from the metadata.json file");
	}
	res.last_updated_ms = timestamp_ms_t(*table_metadata.last_updated_ms);

	if (table_metadata.snapshots) {
		for (auto &snapshot : *table_metadata.snapshots) {
			res.snapshots.emplace(snapshot.snapshot_id, IcebergSnapshot::ParseSnapshot(snapshot, res));
		}
	}
	if (table_metadata.refs) {
		res.refs = table_metadata.refs->Copy();
	}
	// Statistics files of other engines, kept as they are
	if (table_metadata.statistics && !table_metadata.statistics->empty()) {
		JSONWriter writer;
		auto array = writer.CreateArray();
		for (auto &file : *table_metadata.statistics) {
			array.Append(file.ToJSON(writer));
		}
		writer.SetRoot(array);
		res.statistics_json = writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);
	}
	if (table_metadata.partition_statistics && !table_metadata.partition_statistics->empty()) {
		JSONWriter writer;
		auto array = writer.CreateArray();
		for (auto &file : *table_metadata.partition_statistics) {
			array.Append(file.ToJSON(writer));
		}
		writer.SetRoot(array);
		res.partition_statistics_json = writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);
	}
	if (table_metadata.snapshot_log) {
		res.snapshot_log.reserve(table_metadata.snapshot_log->value.size());
		for (auto &entry : table_metadata.snapshot_log->value) {
			res.snapshot_log.emplace_back(entry.snapshot_id, entry.timestamp_ms);
		}
		std::sort(res.snapshot_log.begin(), res.snapshot_log.end(),
		          [](const pair<int64_t, timestamp_ms_t> &a, const pair<int64_t, timestamp_ms_t> &b) {
			          return a.second < b.second;
		          });
	}
	if (table_metadata.partition_specs) {
		for (auto &spec : *table_metadata.partition_specs) {
			if (!spec.spec_id) {
				throw InvalidConfigurationException(
				    "'spec-id' field is missing from a partition spec in the metadata.json file");
			}
			res.partition_specs.emplace(*spec.spec_id, IcebergPartitionSpec::ParseFromJson(spec, res.iceberg_version));
		}
	} else if (res.iceberg_version == 1 && table_metadata.partition_spec) {
		res.partition_specs.emplace(
		    0, IcebergPartitionSpec::FromFields(*table_metadata.partition_spec, 0, res.iceberg_version));
	}
	if (table_metadata.sort_orders) {
		for (auto &sort_order : *table_metadata.sort_orders) {
			res.sort_specs.emplace(sort_order.order_id, IcebergSortOrder::ParseFromJson(sort_order));
		}
	}
	if (!table_metadata.current_schema_id) {
		if (res.iceberg_version == 1 && table_metadata.schema) {
			res.current_schema_id = table_metadata.schema->object_1.schema_id.value_or(0);
		} else {
			throw InvalidConfigurationException("'current_schema_id' field is missing from the metadata.json file");
		}
	} else {
		res.current_schema_id = *table_metadata.current_schema_id;
	}
	if (table_metadata.stats_fields) {
		for (auto &definition : *table_metadata.stats_fields) {
			auto doc = JSONDocument::Parse(definition.c_str(), definition.size());
			auto id = doc->GetRoot().GetMember("field-id");
			int32_t field_id;
			if (id.GetType() != JSONValueType::UNSIGNED_INTEGER ||
			    !TryCast::Operation(id.GetUnsignedInteger(), field_id) || field_id == 0) {
				throw InvalidConfigurationException(
				    "Iceberg stats-fields requires a positive field-id in the INT32 range");
			}
			if (!res.stats_fields.emplace(field_id, std::move(doc)).second) {
				throw InvalidConfigurationException("Duplicate stats-only field ID %d", field_id);
			}
		}
	}
	if (table_metadata.next_row_id) {
		res.next_row_id = *table_metadata.next_row_id;
	}

	if (table_metadata.current_snapshot_id && *table_metadata.current_snapshot_id != -1) {
		res.current_snapshot_id = *table_metadata.current_snapshot_id;
	}

	if (table_metadata.last_sequence_number) {
		if (*table_metadata.last_sequence_number < 0) {
			throw InvalidConfigurationException("Iceberg metadata has a negative 'last-sequence-number'");
		}
		res.last_sequence_number = *table_metadata.last_sequence_number;
	} else {
		//! SPEC: Table metadata field last-sequence-number must default to 0
		res.last_sequence_number = 0;
	}

	if (table_metadata.default_spec_id) {
		res.default_spec_id = *table_metadata.default_spec_id;
	} else if (res.iceberg_version == 1 && table_metadata.partition_spec) {
		res.default_spec_id = 0;
	} else {
		throw InvalidConfigurationException("'default-spec-id' field is missing from the metadata.json file");
	}
	if (table_metadata.default_sort_order_id) {
		if (*table_metadata.default_sort_order_id < 0) {
			throw InvalidConfigurationException("Iceberg metadata has a negative 'default-sort-order-id'");
		}
		res.default_sort_order_id = *table_metadata.default_sort_order_id;
	}

	if (table_metadata.properties) {
		auto &properties = *table_metadata.properties;
		auto name_mapping = properties.find(IcebergFieldMapping::PROPERTY);
		if (name_mapping != properties.end()) {
			res.mappings = IcebergFieldMapping::Parse(name_mapping->second);
		}

		// parse all table properties
		for (auto &property : properties) {
			res.table_properties.emplace(property.first, property.second);
		}
	}

	if (table_metadata.last_column_id) {
		if (*table_metadata.last_column_id < 0) {
			throw InvalidConfigurationException("Iceberg metadata has a negative 'last-column-id'");
		}
		res.last_column_id = *table_metadata.last_column_id;
	}

	if (table_metadata.last_partition_id) {
		if (*table_metadata.last_partition_id < 0) {
			throw InvalidConfigurationException("Iceberg metadata has a negative 'last-partition-id'");
		}
		res.last_partition_field_id = *table_metadata.last_partition_id;
	}

	if (table_metadata.metadata_log) {
		for (auto &item : table_metadata.metadata_log->value) {
			res.metadata_log.emplace_back(item.metadata_file, timestamp_ms_t(item.timestamp_ms));
		}
	}
	if (table_metadata.statistics) {
		res.statistics.reserve(table_metadata.statistics->size());
		for (auto &file : *table_metadata.statistics) {
			IcebergStatisticsFile statistics_file;
			statistics_file.snapshot_id = file.snapshot_id;
			statistics_file.path = file.statistics_path;
			statistics_file.file_size_in_bytes = file.file_size_in_bytes;
			statistics_file.file_footer_size_in_bytes = file.file_footer_size_in_bytes;
			statistics_file.blobs.reserve(file.blob_metadata.size());
			for (auto &blob : file.blob_metadata) {
				IcebergStatisticsBlob statistics_blob;
				statistics_blob.type = blob.type;
				statistics_blob.snapshot_id = blob.snapshot_id;
				statistics_blob.sequence_number = blob.sequence_number;
				statistics_blob.fields = blob.fields;
				if (blob.properties) {
					statistics_blob.properties.insert(blob.properties->begin(), blob.properties->end());
				}
				statistics_file.blobs.push_back(std::move(statistics_blob));
			}
			res.statistics.push_back(std::move(statistics_file));
		}
	}
	if (table_metadata.partition_statistics) {
		res.partition_statistics.reserve(table_metadata.partition_statistics->size());
		for (auto &file : *table_metadata.partition_statistics) {
			IcebergStatisticsFile statistics_file;
			statistics_file.snapshot_id = file.snapshot_id;
			statistics_file.path = file.statistics_path;
			statistics_file.file_size_in_bytes = file.file_size_in_bytes;
			res.partition_statistics.push_back(std::move(statistics_file));
		}
	}
	// Validate default references before a scan or writer can consume the metadata.
	res.GetLatestSchema();
	res.GetLatestPartitionSpec();
	if (res.HasSortOrder()) {
		res.GetLatestSortOrder();
	}
	return res;
}

IcebergTableMetadata IcebergTableMetadata::Copy() const {
	IcebergTableMetadata res(schemas);
	res.table_uuid = table_uuid;
	res.location = location;
	res.iceberg_version = iceberg_version;
	res.default_spec_id = default_spec_id;
	res.next_row_id = next_row_id;
	res.default_sort_order_id = default_sort_order_id;
	res.current_snapshot_id = current_snapshot_id;
	res.last_sequence_number = last_sequence_number;
	res.last_updated_ms = last_updated_ms;
	res.last_column_id = last_column_id;
	res.last_partition_field_id = last_partition_field_id;
	res.partition_specs = partition_specs;
	res.sort_specs = sort_specs;
	res.snapshots = snapshots;
	if (refs) {
		res.refs = refs->Copy();
	}
	res.snapshot_log = snapshot_log;
	res.statistics = statistics;
	res.stats_fields = stats_fields;
	res.partition_statistics = partition_statistics;
	res.mappings = mappings;
	res.write_data_path = write_data_path;
	res.write_metadata_path = write_metadata_path;
	res.table_properties = table_properties;
	res.metadata_log = metadata_log;
	res.current_schema_id = current_schema_id;
	res.statistics_json = statistics_json;
	res.partition_statistics_json = partition_statistics_json;
	return res;
}

const case_insensitive_map_t<string> &IcebergTableMetadata::GetTableProperties() const {
	return table_properties;
}

//! Iceberg derives these from table state; stored as plain properties they are wrong or misleading for other engines
static const case_insensitive_set_t RESERVED_TABLE_PROPERTIES = {
    "format-version",           "uuid",
    "snapshot-count",           "current-snapshot-id",
    "current-snapshot-summary", "current-snapshot-timestamp-ms",
    "current-schema",           "default-partition-spec",
    "default-sort-order"};

void IcebergTableMetadata::VerifyNotReservedProperty(const string &key, const string &operation) {
	if (RESERVED_TABLE_PROPERTIES.find(key) == RESERVED_TABLE_PROPERTIES.end()) {
		return;
	}
	if (StringUtil::CIEquals(key, "format-version")) {
		throw InvalidInputException("Cannot change 'format-version' with %s, use ALTER TABLE ... SET "
		                            "('format-version' = ...) to upgrade the table",
		                            operation);
	}
	throw InvalidInputException("'%s' is a reserved Iceberg table property and can't be changed with %s", key,
	                            operation);
}

const string &IcebergTableMetadata::GetLocation() const {
	return location;
}

const string IcebergTableMetadata::GetDataPath(FileSystem &fs) const {
	auto write_path = table_properties.find("write.data.path");
	// If write.data.path property is set, use it; otherwise use default location + "/data"
	if (write_path != table_properties.end()) {
		return iceberg_version >= 4 ? IcebergUtils::ResolveTableRelativeLocation(location, write_path->second)
		                            : write_path->second;
	}
	return fs.JoinPath(location, "data");
}

const string IcebergTableMetadata::GetMetadataPath(FileSystem &fs) const {
	// If write.metadata.path property is set, use it; otherwise use default location + "/metadata"
	auto metadata_path = table_properties.find("write.metadata.path");
	// If write.data.path property is set, use it; otherwise use default location + "/metadata"
	if (metadata_path != table_properties.end()) {
		return iceberg_version >= 4 ? IcebergUtils::ResolveTableRelativeLocation(location, metadata_path->second)
		                            : metadata_path->second;
	}
	return fs.JoinPath(location, "metadata");
}

string IcebergTableMetadata::GetTableProperty(string property_string) const {
	auto prop = table_properties.find(property_string);
	if (prop != table_properties.end()) {
		return prop->second;
	}
	return "";
}

bool IcebergTableMetadata::UsesCopyOnWrite(const string &write_mode_property) const {
	return StringUtil::CIEquals(GetTableProperty(write_mode_property), "copy-on-write");
}

string IcebergTableMetadata::GetDeleteCompressionCodec() const {
	// The delete file codec defaults to the data file codec
	auto codec = GetTableProperty(WRITE_DELETE_PARQUET_COMPRESSION_CODEC);
	if (codec.empty()) {
		codec = GetTableProperty(WRITE_PARQUET_COMPRESSION_CODEC);
	}
	return codec;
}

bool IcebergTableMetadata::AllowsMergeOnRead(const string &write_mode_property) const {
	auto mode = GetTableProperty(write_mode_property);
	// if unset or merge-on-read, it supports positional deletes
	return mode == "merge-on-read" || mode.empty();
}

static void VerifyParquetFileFormat(const case_insensitive_map_t<string> &table_properties, const string &property,
                                    const char *file_kind) {
	auto it = table_properties.find(property);
	if (it != table_properties.end() && !StringUtil::CIEquals(it->second, "parquet")) {
		throw NotImplementedException("Cannot write %s file with '%s'='%s': only parquet is supported", file_kind,
		                              property, it->second);
	}
}

void IcebergTableMetadata::VerifyDataFileFormat() const {
	VerifyParquetFileFormat(table_properties, WRITE_FORMAT_DEFAULT, "data");
}

void IcebergTableMetadata::VerifyDeleteFileFormat() const {
	// V3 tables write deletion vectors, which are always Puffin files
	if (iceberg_version >= 3) {
		return;
	}
	// The delete file format defaults to the data file format
	auto &property =
	    table_properties.count(WRITE_DELETE_FORMAT_DEFAULT) ? WRITE_DELETE_FORMAT_DEFAULT : WRITE_FORMAT_DEFAULT;
	VerifyParquetFileFormat(table_properties, property, "delete");
}

JSONMutableValue IcebergTableMetadata::SchemasToJSON(JSONWriter &writer) const {
	auto schemas_array = writer.CreateArray();
	schemas.ForEachSchema([&](const IcebergTableSchema &schema) {
		auto schema_obj = writer.CreateObject();
		IcebergCreateTableRequest::PopulateSchema(writer, schema_obj, schema);
		schemas_array.Append(schema_obj);
	});
	return schemas_array;
}

JSONMutableValue IcebergTableMetadata::PartitionsToJSON(JSONWriter &writer) const {
	auto partitions_array = writer.CreateArray();
	for (auto &it : partition_specs) {
		auto &partition_spec = it.second;
		partitions_array.Append(partition_spec.ToJSON(writer));
	}
	return partitions_array;
}

JSONMutableValue IcebergTableMetadata::TablePropertiesToJSON(JSONWriter &writer) const {
	auto properties_obj = writer.CreateObject();
	for (auto &property : table_properties) {
		auto &key = property.first;
		auto &val = property.second;
		properties_obj.AddString(key, val);
	}
	return properties_obj;
}

JSONMutableValue IcebergTableMetadata::SnapshotsToJSON(JSONWriter &writer) const {
	auto snapshots_array = writer.CreateArray();
	for (auto &it : snapshots) {
		auto &snapshot = it.second;
		auto snapshot_rest_object = snapshot.ToMetadataObject();
		snapshots_array.Append(snapshot_rest_object.ToJSON(writer));
	}
	return snapshots_array;
}

JSONMutableValue IcebergTableMetadata::SnapshotLogToJSON(JSONWriter &writer) const {
	auto log_array = writer.CreateArray();
	for (auto &entry : snapshot_log) {
		auto log_item = writer.CreateObject();
		log_item.Add("snapshot-id", writer.CreateSignedInteger(entry.first));
		log_item.Add("timestamp-ms", writer.CreateSignedInteger(entry.second.value));
		log_array.Append(log_item);
	}
	return log_array;
}

JSONMutableValue IcebergTableMetadata::MetadataLogToJSON(JSONWriter &writer) const {
	auto log_array = writer.CreateArray();
	for (auto &entry : metadata_log) {
		auto log_item = writer.CreateObject();
		log_item.AddString("metadata-file", entry.metadata_file);
		log_item.Add("timestamp-ms", writer.CreateSignedInteger(entry.timestamp_ms.value));
		log_array.Append(log_item);
	}
	return log_array;
}

JSONMutableValue IcebergTableMetadata::SortOrdersToJSON(JSONWriter &writer) const {
	auto sort_orders_array = writer.CreateArray();
	for (auto &it : sort_specs) {
		auto &sort_order = it.second;
		sort_orders_array.Append(sort_order.ToJSON(writer));
	}
	return sort_orders_array;
}

string IcebergTableMetadata::ToJSON() const {
	JSONWriter writer;
	auto root_obj = writer.CreateObject();
	writer.SetRoot(root_obj);

	root_obj.Add("format-version", writer.CreateSignedInteger(iceberg_version));
	root_obj.AddString("table-uuid", table_uuid);
	root_obj.AddString("location", location);
	if (iceberg_version >= 2) {
		// Required since v2; readers may reject v2+ metadata without it
		root_obj.Add("last-sequence-number", writer.CreateSignedInteger(last_sequence_number));
	}
	root_obj.Add("last-updated-ms", writer.CreateSignedInteger(last_updated_ms.value));
	root_obj.Add("last-column-id", writer.CreateSignedInteger(last_column_id.GetIndex()));
	if (iceberg_version == 1) {
		// Required in v1, as the current schema and the fields of the default spec (like Java's TableMetadataParser)
		auto schema_obj = writer.CreateObject();
		IcebergCreateTableRequest::PopulateSchema(writer, schema_obj, GetSchemaFromId(current_schema_id));
		root_obj.Add("schema", schema_obj);
		auto default_spec = FindPartitionSpecById(default_spec_id);
		root_obj.Add("partition-spec", default_spec ? default_spec->FieldsToJSON(writer) : writer.CreateArray());
	}
	root_obj.Add("schemas", SchemasToJSON(writer));
	root_obj.Add("current-schema-id", writer.CreateSignedInteger(current_schema_id));
	root_obj.Add("partition-specs", PartitionsToJSON(writer));
	root_obj.Add("default-spec-id", writer.CreateSignedInteger(default_spec_id));
	if (iceberg_version >= 2 || HasLastPartitionId()) {
		root_obj.Add("last-partition-id", writer.CreateSignedInteger(GetLastPartitionFieldId()));
	}
	root_obj.Add("properties", TablePropertiesToJSON(writer));
	if (current_snapshot_id) {
		root_obj.Add("current-snapshot-id", writer.CreateSignedInteger(*current_snapshot_id));
	}
	if (!stats_fields.empty()) {
		auto definitions = writer.CreateArray();
		for (auto &field : stats_fields) {
			definitions.Append(writer.CreateCopy(field.second->GetRoot()));
		}
		root_obj.Add("stats-fields", definitions);
	}
	root_obj.Add("snapshots", SnapshotsToJSON(writer));
	if (refs) {
		root_obj.Add("refs", refs->ToJSON(writer));
	}
	root_obj.Add("snapshot-log", SnapshotLogToJSON(writer));
	if (!metadata_log.empty()) {
		root_obj.Add("metadata-log", MetadataLogToJSON(writer));
	}
	root_obj.Add("sort-orders", SortOrdersToJSON(writer));
	if (iceberg_version >= 2 || HasSortOrder()) {
		root_obj.Add("default-sort-order-id", writer.CreateSignedInteger(default_sort_order_id.GetIndex()));
	}
	if (iceberg_version >= 3) {
		// Required since v3 (row lineage)
		root_obj.Add("next-row-id", writer.CreateSignedInteger(next_row_id ? *next_row_id : 0));
	}
	// Keep the statistics files of other engines, except those of snapshots that no longer exist
	unique_ptr<JSONDocument> statistics_doc;
	unique_ptr<JSONDocument> partition_statistics_doc;
	auto add_statistics = [&](const char *key, const string &json, unique_ptr<JSONDocument> &doc) {
		auto filtered = StatisticsJSON(json);
		if (filtered.empty()) {
			return;
		}
		doc = JSONDocument::Parse(filtered.c_str(), filtered.size(), JSONReadFlags::ALLOW_INF_AND_NAN);
		root_obj.Add(key, writer.CreateCopy(doc->GetRoot()));
	};
	add_statistics("statistics", statistics_json, statistics_doc);
	add_statistics("partition-statistics", partition_statistics_json, partition_statistics_doc);
	return writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);
}

string IcebergTableMetadata::StatisticsJSON(const string &json) const {
	if (json.empty()) {
		return string();
	}
	auto doc = JSONDocument::Parse(json.c_str(), json.size(), JSONReadFlags::ALLOW_INF_AND_NAN);
	JSONWriter writer;
	auto array = writer.CreateArray();
	idx_t count = 0;
	doc->GetRoot().IterateArray([&](JSONValue file) {
		auto snapshot_id = file.GetMember("snapshot-id");
		if (snapshot_id.IsValid() && snapshot_id.IsInteger() &&
		    snapshots.find(snapshot_id.GetSignedInteger()) == snapshots.end()) {
			return;
		}
		array.Append(writer.CreateCopy(file));
		count++;
	});
	if (count == 0) {
		return string();
	}
	writer.SetRoot(array);
	return writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);
}

void IcebergTableMetadata::WriteMetadata(ClientContext &context, const string &path) const {
	auto &fs = FileSystem::GetFileSystem(context);

	// Generate JSON using ToJSON()
	auto json_content = ToJSON();

	// Write to file
	auto file = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE);
	file->Write((void *)json_content.c_str(), json_content.size());
	file->Close();
}

bool IcebergTableMetadata::WriteVersionHint(ClientContext &context, const string &path,
                                            const string &version_hint) const {
	auto &fs = FileSystem::GetFileSystem(context);

	// The hint is the commit point of a new table. Local file systems create it atomically (O_EXCL), so of two
	// writers creating the same table only one succeeds; on others this is a check right before the write.
	if (fs.FileExists(path)) {
		return false;
	}
	auto flags = FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE |
	             FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE | FileFlags::FILE_FLAGS_NULL_IF_EXISTS;
	unique_ptr<FileHandle> file;
	try {
		file = fs.OpenFile(path, flags);
	} catch (std::exception &) {
		// Not every file system returns NULL for an existing file
		if (fs.FileExists(path)) {
			return false;
		}
		throw;
	}
	if (!file) {
		return false;
	}
	file->Write((void *)version_hint.c_str(), version_hint.size());
	file->Close();
	return true;
}

} // namespace duckdb
