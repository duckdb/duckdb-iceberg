#include "duckdb/common/string_util.hpp"
#include "rest_catalog/objects/json_utils.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "storage/metadata/avro/iceberg_avro_manifest_schema.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"

namespace duckdb {

LogicalType IcebergAvroManifestSchema::PartitionStructType(const map<idx_t, LogicalType> &partition_field_id_to_type) {
	child_list_t<LogicalType> children;
	if (partition_field_id_to_type.empty()) {
		return LogicalType::SQLNULL;
	} else {
		for (auto &it : partition_field_id_to_type) {
			children.emplace_back(StringUtil::Format("r%d", it.first), it.second);
		}
	}
	return LogicalType::STRUCT(children);
}

LogicalType IcebergAvroManifestSchema::GetType(const IcebergTableMetadata &metadata,
                                               const LogicalType &partition_type) {
	auto &iceberg_version = metadata.iceberg_version;

	// lower/upper bounds
	child_list_t<LogicalType> bounds_fields;
	bounds_fields.emplace_back("key", LogicalType::INTEGER);
	bounds_fields.emplace_back("value", LogicalType::BLOB);

	// null_value_counts
	child_list_t<LogicalType> null_value_counts_fields;
	null_value_counts_fields.emplace_back("key", LogicalType::INTEGER);
	null_value_counts_fields.emplace_back("value", LogicalType::BIGINT);

	child_list_t<LogicalType> children;

	// file_path: string
	children.emplace_back("file_path", LogicalType::VARCHAR);
	// file_format: string
	children.emplace_back("file_format", LogicalType::VARCHAR);
	// partition: struct(...)
	children.emplace_back("partition", partition_type);
	// record_count: long
	children.emplace_back("record_count", LogicalType::BIGINT);
	// file_size_in_bytes: long
	children.emplace_back("file_size_in_bytes", LogicalType::BIGINT);
	// column_sizes: map<int, binary>
	children.emplace_back("column_sizes", LogicalType::MAP(LogicalType::STRUCT(null_value_counts_fields)));
	// value_counts: map<int, binary>
	children.emplace_back("value_counts", LogicalType::MAP(LogicalType::STRUCT(null_value_counts_fields)));
	// null_value_counts: map<int, binary>
	children.emplace_back("null_value_counts", LogicalType::MAP(LogicalType::STRUCT(null_value_counts_fields)));
	// nan_value_counts: map<int, binary>
	children.emplace_back("nan_value_counts", LogicalType::MAP(LogicalType::STRUCT(null_value_counts_fields)));
	// lower bounds: map<int, binary>
	children.emplace_back("lower_bounds", LogicalType::MAP(LogicalType::STRUCT(bounds_fields)));
	// upper bounds: map<int, binary>
	children.emplace_back("upper_bounds", LogicalType::MAP(LogicalType::STRUCT(bounds_fields)));
	// split_offsets: list<long>
	children.emplace_back("split_offsets", LogicalType::LIST(LogicalType::BIGINT));
	// equality_ids: list<int>
	children.emplace_back("equality_ids", LogicalType::LIST(LogicalType::INTEGER));
	// sort_id: int
	children.emplace_back("sort_order_id", LogicalType::INTEGER);

	// v2-only suffix
	if (iceberg_version >= 2) {
		// content: int
		children.emplace_back("content", LogicalType::INTEGER);
		// referenced_data_file: string
		children.emplace_back("referenced_data_file", LogicalType::VARCHAR);
	}

	// v3-only suffix
	if (iceberg_version >= 3) {
		// first_row_id: long
		children.emplace_back("first_row_id", LogicalType::BIGINT);
		// content_offset: long
		children.emplace_back("content_offset", LogicalType::BIGINT);
		// content_size_in_bytes: long
		children.emplace_back("content_size_in_bytes", LogicalType::BIGINT);
	}
	if (iceberg_version >= 4) {
		children.emplace_back("key_metadata", LogicalType::BLOB);
	}

	return LogicalType::STRUCT(std::move(children));
}

LogicalType IcebergAvroManifestSchema::FieldSummaryType() {
	child_list_t<LogicalType> children;
	children.emplace_back("contains_null", LogicalType::BOOLEAN);
	children.emplace_back("contains_nan", LogicalType::BOOLEAN);
	children.emplace_back("lower_bound", LogicalType::BLOB);
	children.emplace_back("upper_bound", LogicalType::BLOB);
	auto field_summary = LogicalType::STRUCT(children);

	return LogicalType::LIST(field_summary);
}

static optional<int32_t> TryGetMetadataInt(const InsertionOrderPreservingMap<Value> &metadata, const string &key) {
	auto entry = metadata.find(key);
	if (entry == metadata.end()) {
		return nullopt;
	}
	try {
		return std::stoi(entry->second.GetValue<string>());
	} catch (...) {
		return nullopt;
	}
}

static optional<string> TryGetMetadataString(const InsertionOrderPreservingMap<Value> &metadata, const string &key) {
	auto entry = metadata.find(key);
	if (entry == metadata.end()) {
		return nullopt;
	}
	return entry->second.GetValue<string>();
}

static bool HasMetadataKey(const InsertionOrderPreservingMap<Value> &metadata, const string &key) {
	return metadata.find(key) != metadata.end();
}

static string ManifestMetadataErrorPrefix(const string &path) {
	if (path.empty()) {
		return "Manifest";
	}
	return StringUtil::Format("Manifest '%s'", path);
}

static int32_t GetRequiredMetadataInt(const InsertionOrderPreservingMap<Value> &metadata, const string &key,
                                      const string &path) {
	auto value = TryGetMetadataInt(metadata, key);
	if (!value) {
		throw InvalidConfigurationException("%s is missing required Avro key-value metadata field '%s'",
		                                    ManifestMetadataErrorPrefix(path), key);
	}
	return *value;
}

static string GetRequiredMetadataString(const InsertionOrderPreservingMap<Value> &metadata, const string &key,
                                        const string &path) {
	auto value = TryGetMetadataString(metadata, key);
	if (!value) {
		throw InvalidConfigurationException("%s is missing required Avro key-value metadata field '%s'",
		                                    ManifestMetadataErrorPrefix(path), key);
	}
	return *value;
}

static optional<int32_t> FindManifestSchemaId(const string &schema_json, const string &path, int32_t format_version,
                                              const IcebergTableMetadata &table_metadata) {
	JSONParseError parse_error;
	auto doc = JSONDocument::TryParse(schema_json.c_str(), schema_json.size(), parse_error);
	if (!doc || !doc->GetRoot().IsObject()) {
		throw InvalidConfigurationException("%s has an invalid 'schema' in its Avro key-value metadata: "
		                                    "expected a JSON object",
		                                    ManifestMetadataErrorPrefix(path));
	}
	auto root = doc->GetRoot();
	auto id = root.GetMember("schema-id");
	if (id.IsValid()) {
		if (!id.IsInteger() ||
		    rest_api_objects::json_utils::GetUnsignedInteger(id) > NumericLimits<int32_t>::Maximum()) {
			throw InvalidConfigurationException("%s has an invalid 'schema-id' in its 'schema' JSON",
			                                    ManifestMetadataErrorPrefix(path));
		}
		return static_cast<int32_t>(rest_api_objects::json_utils::GetUnsignedInteger(id));
	}
	if (format_version != 1) {
		throw InvalidConfigurationException("%s is missing required Avro key-value metadata field 'schema-id' "
		                                    "and its 'schema' JSON does not contain one",
		                                    ManifestMetadataErrorPrefix(path));
	}
	rest_api_objects::Schema schema;
	auto error = schema.TryFromJSON(root);
	if (!error.empty()) {
		throw InvalidConfigurationException("%s has an invalid 'schema' in its Avro key-value metadata: %s",
		                                    ManifestMetadataErrorPrefix(path), error);
	}
	// Parse under the V1 default ID solely to compare the fields. Only a match in the table's
	// history gives us an ID we can safely use when rewriting the manifest.
	schema.object_1.schema_id = 0;
	auto writer_schema = IcebergTableSchema::ParseSchema(schema);
	optional<int32_t> match;
	table_metadata.GetSchemas().ForEachSchema([&](const IcebergTableSchema &candidate) {
		if ((!match || candidate.schema_id < *match) && candidate.Equals(*writer_schema)) {
			match = candidate.schema_id;
		}
	});
	return match;
}

//! Parses the 'partition-spec' key: the partition spec a v1 manifest was written with. Partition field ids are
//! optional in v1, and IcebergPartitionSpec::FromFields assigns 1000 + position when they're missing.
static IcebergPartitionSpec ParseManifestPartitionSpec(const string &spec_json, const string &path) {
	JSONParseError parse_error;
	auto doc = JSONDocument::TryParse(spec_json.c_str(), spec_json.size(), parse_error);
	if (!doc || !doc->GetRoot().IsArray()) {
		throw InvalidConfigurationException(
		    "%s has Avro key-value metadata field 'partition-spec' that is not a JSON array of partition fields",
		    ManifestMetadataErrorPrefix(path));
	}
	vector<rest_api_objects::PartitionField> fields;
	string error;
	doc->GetRoot().IterateArray([&](JSONValue field_val) {
		if (!error.empty()) {
			return;
		}
		rest_api_objects::PartitionField field;
		error = field.TryFromJSON(field_val);
		if (error.empty()) {
			fields.push_back(std::move(field));
		}
	});
	if (!error.empty()) {
		throw InvalidConfigurationException("%s has an invalid 'partition-spec' in its Avro key-value metadata: %s",
		                                    ManifestMetadataErrorPrefix(path), error);
	}
	//! The key has no spec id; the parsed spec is only compared with the table's specs, never stored
	return IcebergPartitionSpec::FromFields(fields, 0, 1);
}

//! A v1 manifest without 'partition-spec-id' is read with the table's partition spec whose fields match the
//! manifest's own 'partition-spec'. That's normally the spec the manifest list records for the manifest. Snapshots
//! that list their manifests directly don't record one.
static int32_t FindManifestPartitionSpecId(const InsertionOrderPreservingMap<Value> &metadata, const string &path,
                                           const IcebergTableMetadata &table_metadata, int32_t manifest_list_spec_id) {
	auto manifest_spec = ParseManifestPartitionSpec(GetRequiredMetadataString(metadata, "partition-spec", path), path);
	auto listed_spec = table_metadata.FindPartitionSpecById(manifest_list_spec_id);
	if (listed_spec && manifest_spec.Equals(*listed_spec, true)) {
		return manifest_list_spec_id;
	}
	optional<int32_t> matching_spec_id;
	for (auto &entry : table_metadata.partition_specs) {
		if (!manifest_spec.Equals(entry.second, true)) {
			continue;
		}
		if (matching_spec_id) {
			throw InvalidConfigurationException("%s has no 'partition-spec-id', and its 'partition-spec' matches "
			                                    "more than one partition spec of the table",
			                                    ManifestMetadataErrorPrefix(path));
		}
		matching_spec_id = entry.first;
	}
	if (!matching_spec_id) {
		throw InvalidConfigurationException(
		    "%s has no 'partition-spec-id', and its 'partition-spec' doesn't match any partition spec of the table",
		    ManifestMetadataErrorPrefix(path));
	}
	return *matching_spec_id;
}

IcebergManifestMetadata IcebergManifestMetadata::FromAvroMetadata(const InsertionOrderPreservingMap<Value> &metadata,
                                                                  const string &path,
                                                                  const IcebergTableMetadata &table_metadata,
                                                                  const IcebergManifest &descriptor) {
	//! 'format-version' and 'partition-spec-id' are optional in v1 manifests and required from v2, so a manifest
	//! without 'format-version' is a v1 manifest
	int32_t format_version = 1;
	if (HasMetadataKey(metadata, "format-version")) {
		format_version = GetRequiredMetadataInt(metadata, "format-version", path);
	}
	bool is_v1_manifest = format_version == 1;

	optional<int32_t> schema_id;
	if (HasMetadataKey(metadata, "schema-id")) {
		schema_id = GetRequiredMetadataInt(metadata, "schema-id", path);
	} else {
		schema_id = FindManifestSchemaId(GetRequiredMetadataString(metadata, "schema", path), path, format_version,
		                                 table_metadata);
	}

	int32_t partition_spec_id;
	if (!is_v1_manifest || HasMetadataKey(metadata, "partition-spec-id")) {
		partition_spec_id = GetRequiredMetadataInt(metadata, "partition-spec-id", path);
	} else {
		partition_spec_id = FindManifestPartitionSpecId(metadata, path, table_metadata, descriptor.partition_spec_id);
	}

	auto content = format_version >= 2 ? descriptor.content : IcebergManifestContentType::DATA;
	auto content_str = TryGetMetadataString(metadata, "content");
	if (content_str) {
		if (*content_str == "data") {
			content = IcebergManifestContentType::DATA;
		} else if (*content_str == "deletes") {
			content = IcebergManifestContentType::DELETE;
		} else {
			throw InvalidConfigurationException("%s has invalid Avro key-value metadata content '%s'",
			                                    ManifestMetadataErrorPrefix(path), *content_str);
		}
	}
	return IcebergManifestMetadata(schema_id, partition_spec_id, format_version, content);
}

} // namespace duckdb
