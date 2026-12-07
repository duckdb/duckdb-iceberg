#include "catalog/iceberg_metadata_committer.hpp"

#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/gzip_file_system.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "rest_catalog/objects/create_table_request.hpp"

#include <algorithm>
#include <cctype>
#include <unordered_set>

namespace duckdb {

namespace {

const unordered_set<string> &TableMetadataOwnedKeys() {
	static const unordered_set<string> keys = {
	    "format-version",   "table-uuid",           "location",
	    "last-updated-ms",  "next-row-id",          "properties",
	    "schemas",          "schema",               "current-schema-id",
	    "last-column-id",   "partition-specs",      "partition-spec",
	    "default-spec-id",  "last-partition-id",    "sort-orders",
	    "default-sort-order-id", "encryption-keys", "snapshots",
	    "refs",             "current-snapshot-id",  "last-sequence-number",
	    "snapshot-log",     "metadata-log",         "statistics",
	    "partition-statistics"};
	return keys;
}

const unordered_set<string> &ViewMetadataOwnedKeys() {
	static const unordered_set<string> keys = {"view-uuid",  "format-version", "location",
	                                           "current-version-id", "versions", "version-log",
	                                           "schemas",    "properties"};
	return keys;
}

void ValidateTableMetadataSupported(const rest_api_objects::TableMetadata &metadata) {
	if (metadata.format_version < 1) {
		throw InvalidConfigurationException(
		    "'format-version' %d in the metadata.json file is not a valid Iceberg format version",
		    metadata.format_version);
	}
	if (metadata.format_version > MAX_ICEBERG_FORMAT_VERSION) {
		throw NotImplementedException("Iceberg format-version %d is not supported, the highest supported version is %d",
		                              metadata.format_version, MAX_ICEBERG_FORMAT_VERSION);
	}
	if (metadata.properties && metadata.properties->count("encryption.key-id")) {
		throw NotImplementedException("Iceberg table encryption is not supported (encryption.key-id is set)");
	}
	if (metadata.encryption_keys && !metadata.encryption_keys->empty()) {
		throw NotImplementedException("Iceberg table encryption is not supported (encryption-keys is not empty)");
	}
}

int32_t MaxFieldIdInType(const rest_api_objects::Type &type);

int32_t MaxFieldIdInStruct(const rest_api_objects::StructType &struct_type) {
	int32_t max_id = 0;
	for (const auto &field : struct_type.fields) {
		if (!field) {
			continue;
		}
		max_id = MaxValue<int32_t>(max_id, field->id);
		if (field->type) {
			max_id = MaxValue<int32_t>(max_id, MaxFieldIdInType(*field->type));
		}
	}
	return max_id;
}

int32_t MaxFieldIdInType(const rest_api_objects::Type &type) {
	int32_t max_id = 0;
	if (type.struct_type) {
		max_id = MaxValue<int32_t>(max_id, MaxFieldIdInStruct(*type.struct_type));
	}
	if (type.list_type) {
		max_id = MaxValue<int32_t>(max_id, type.list_type->element_id);
		if (type.list_type->element) {
			max_id = MaxValue<int32_t>(max_id, MaxFieldIdInType(*type.list_type->element));
		}
	}
	if (type.map_type) {
		max_id = MaxValue<int32_t>(max_id, type.map_type->key_id);
		max_id = MaxValue<int32_t>(max_id, type.map_type->value_id);
		if (type.map_type->key) {
			max_id = MaxValue<int32_t>(max_id, MaxFieldIdInType(*type.map_type->key));
		}
		if (type.map_type->value) {
			max_id = MaxValue<int32_t>(max_id, MaxFieldIdInType(*type.map_type->value));
		}
	}
	return max_id;
}

optional<int64_t> LookupRefSnapshotId(const rest_api_objects::TableMetadata &metadata, const string &ref_name) {
	if (metadata.refs) {
		auto it = metadata.refs->additional_properties.find(ref_name);
		if (it != metadata.refs->additional_properties.end()) {
			return it->second.snapshot_id;
		}
	}
	if (ref_name == "main" && metadata.current_snapshot_id && *metadata.current_snapshot_id != -1) {
		return *metadata.current_snapshot_id;
	}
	return nullopt;
}

int32_t ParsePreviousVersionsMax(const optional<case_insensitive_map_t<string>> &properties) {
	if (!properties) {
		return IcebergMetadataCommitter::DEFAULT_PREVIOUS_VERSIONS_MAX;
	}
	auto it = properties->find("write.metadata.previous-versions-max");
	if (it == properties->end()) {
		return IcebergMetadataCommitter::DEFAULT_PREVIOUS_VERSIONS_MAX;
	}
	try {
		int32_t val = std::stoi(it->second);
		if (val < 0) {
			throw InvalidConfigurationException("'write.metadata.previous-versions-max' cannot be negative: %s",
			                                    it->second);
		}
		return val;
	} catch (const InvalidConfigurationException &) {
		throw;
	} catch (...) {
		throw InvalidConfigurationException("Invalid 'write.metadata.previous-versions-max' value: %s", it->second);
	}
}

bool DeleteAfterCommitEnabled(const optional<case_insensitive_map_t<string>> &properties) {
	if (!properties) {
		return false;
	}
	auto it = properties->find("write.metadata.delete-after-commit.enabled");
	if (it == properties->end()) {
		return false;
	}
	return StringUtil::CIEquals(it->second, "true");
}

string FormatVersionPrefix(int32_t version) {
	auto s = to_string(version);
	if (s.size() < 5) {
		return string(5 - s.size(), '0') + s;
	}
	return s;
}

string StripTrailingSlashes(string path) {
	while (!path.empty() && (path.back() == '/' || path.back() == '\\')) {
		path.pop_back();
	}
	return path;
}

string StripFileSchemeForLocalCheck(const string &path) {
	if (StringUtil::StartsWith(path, "file://")) {
		return path.substr(7);
	}
	return path;
}

bool IsLocalPath(const string &path) {
	if (StringUtil::StartsWith(path, "file://")) {
		return true;
	}
	return !FileSystem::IsRemoteFile(path);
}

void CopyUnknownTopLevelKeys(JSONWriter &writer, JSONMutableValue target_obj, const JSONDocument &original_doc,
                             const unordered_set<string> &owned_keys) {
	auto root = original_doc.GetRoot();
	if (!root.IsObject()) {
		return;
	}
	root.IterateObject([&](const string &key, JSONValue val) {
		if (owned_keys.count(key) == 0) {
			target_obj.Add(key, writer.CreateCopy(val));
		}
	});
}

} // namespace

//===--------------------------------------------------------------------===//
// Parsing & Reading
//===--------------------------------------------------------------------===//

ParsedTableMetadata IcebergMetadataCommitter::ParseTableMetadata(const string &json_content,
                                                                 const string &metadata_location) {
	ParsedTableMetadata result;
	result.raw_doc = JSONDocument::Parse(json_content.c_str(), json_content.size());
	result.metadata = rest_api_objects::TableMetadata::FromJSON(result.raw_doc->GetRoot());
	ValidateTableMetadataSupported(result.metadata);
	result.metadata_location = metadata_location;
	return result;
}

ParsedTableMetadata IcebergMetadataCommitter::ReadTableMetadata(FileSystem &fs, const string &metadata_location) {
	OpenFileInfo info(metadata_location);
	string json_content;
	if (StringUtil::EndsWith(metadata_location, ".gz.metadata.json") ||
	    StringUtil::EndsWith(metadata_location, ".metadata.json.gz")) {
		json_content = IcebergUtils::GzFileToString(info, fs);
	} else {
		json_content = IcebergUtils::FileToString(info, fs);
	}
	return ParseTableMetadata(json_content, metadata_location);
}

ParsedViewMetadata IcebergMetadataCommitter::ParseViewMetadata(const string &json_content,
                                                               const string &metadata_location) {
	ParsedViewMetadata result;
	result.raw_doc = JSONDocument::Parse(json_content.c_str(), json_content.size());
	result.metadata = rest_api_objects::ViewMetadata::FromJSON(result.raw_doc->GetRoot());
	if (result.metadata.format_version != 1) {
		throw NotImplementedException("Iceberg view format-version %d is not supported (only version 1 is supported)",
		                              result.metadata.format_version);
	}
	result.metadata_location = metadata_location;
	return result;
}

ParsedViewMetadata IcebergMetadataCommitter::ReadViewMetadata(FileSystem &fs, const string &metadata_location) {
	OpenFileInfo info(metadata_location);
	string json_content;
	if (StringUtil::EndsWith(metadata_location, ".gz.metadata.json") ||
	    StringUtil::EndsWith(metadata_location, ".metadata.json.gz")) {
		json_content = IcebergUtils::GzFileToString(info, fs);
	} else {
		json_content = IcebergUtils::FileToString(info, fs);
	}
	return ParseViewMetadata(json_content, metadata_location);
}

//===--------------------------------------------------------------------===//
// Requirement Validation
//===--------------------------------------------------------------------===//

RequirementCheckResult
IcebergMetadataCommitter::CheckTableRequirements(const optional<rest_api_objects::TableMetadata> &current,
                                                 const vector<rest_api_objects::TableRequirement> &requirements) {
	for (const auto &req : requirements) {
		if (req.assert_create) {
			if (current.has_value()) {
				return RequirementCheckResult::Failure("AlreadyExistsException",
				                                       "Requirement failed: table already exists");
			}
			continue;
		}
		if (!current.has_value()) {
			return RequirementCheckResult::Failure("NoSuchTableException", "Requirement failed: table does not exist");
		}
		if (req.assert_table_uuid) {
			if (current->table_uuid != req.assert_table_uuid->uuid) {
				return RequirementCheckResult::Failure(
				    "CommitFailedException",
				    StringUtil::Format("Requirement failed: table UUID does not match: expected %s, got %s",
				                       req.assert_table_uuid->uuid, current->table_uuid));
			}
		} else if (req.assert_ref_snapshot_id) {
			auto actual = LookupRefSnapshotId(*current, req.assert_ref_snapshot_id->ref);
			auto &expected = req.assert_ref_snapshot_id->snapshot_id;
			if (actual != expected) {
				string expected_str = expected ? to_string(*expected) : "null";
				string actual_str = actual ? to_string(*actual) : "null";
				return RequirementCheckResult::Failure(
				    "CommitFailedException",
				    StringUtil::Format("Requirement failed: branch or tag '%s' has changed: expected %s, got %s",
				                       req.assert_ref_snapshot_id->ref, expected_str, actual_str));
			}
		} else if (req.assert_current_schema_id) {
			int32_t actual = current->current_schema_id.value_or(-1);
			if (actual != req.assert_current_schema_id->current_schema_id) {
				return RequirementCheckResult::Failure(
				    "CommitFailedException",
				    StringUtil::Format("Requirement failed: current schema id changed: expected %d, got %d",
				                       req.assert_current_schema_id->current_schema_id, actual));
			}
		} else if (req.assert_last_assigned_field_id) {
			int32_t actual = current->last_column_id.value_or(0);
			if (actual != req.assert_last_assigned_field_id->last_assigned_field_id) {
				return RequirementCheckResult::Failure(
				    "CommitFailedException",
				    StringUtil::Format("Requirement failed: last assigned field id changed: expected %d, got %d",
				                       req.assert_last_assigned_field_id->last_assigned_field_id, actual));
			}
		} else if (req.assert_default_spec_id) {
			int32_t actual = current->default_spec_id.value_or(0);
			if (actual != req.assert_default_spec_id->default_spec_id) {
				return RequirementCheckResult::Failure(
				    "CommitFailedException",
				    StringUtil::Format("Requirement failed: default spec id changed: expected %d, got %d",
				                       req.assert_default_spec_id->default_spec_id, actual));
			}
		} else if (req.assert_last_assigned_partition_id) {
			int32_t actual = current->last_partition_id.value_or(INITIAL_PARTITION_FIELD_ID_START);
			if (actual != req.assert_last_assigned_partition_id->last_assigned_partition_id) {
				return RequirementCheckResult::Failure(
				    "CommitFailedException",
				    StringUtil::Format("Requirement failed: last assigned partition id changed: expected %d, got %d",
				                       req.assert_last_assigned_partition_id->last_assigned_partition_id, actual));
			}
		} else if (req.assert_default_sort_order_id) {
			int32_t actual = current->default_sort_order_id.value_or(0);
			if (actual != req.assert_default_sort_order_id->default_sort_order_id) {
				return RequirementCheckResult::Failure(
				    "CommitFailedException",
				    StringUtil::Format("Requirement failed: default sort order id changed: expected %d, got %d",
				                       req.assert_default_sort_order_id->default_sort_order_id, actual));
			}
		} else {
			throw NotImplementedException("Unsupported or empty Iceberg TableRequirement");
		}
	}
	return RequirementCheckResult::Success();
}

RequirementCheckResult
IcebergMetadataCommitter::CheckViewRequirements(const optional<rest_api_objects::ViewMetadata> &current,
                                                const vector<rest_api_objects::ViewRequirement> &requirements) {
	for (const auto &req : requirements) {
		if (req.assert_view_uuid) {
			if (!current.has_value()) {
				return RequirementCheckResult::Failure("NoSuchViewException",
				                                       "Requirement failed: view does not exist");
			}
			if (current->view_uuid != req.assert_view_uuid->uuid) {
				return RequirementCheckResult::Failure(
				    "CommitFailedException",
				    StringUtil::Format("Requirement failed: view UUID does not match: expected %s, got %s",
				                       req.assert_view_uuid->uuid, current->view_uuid));
			}
		} else {
			throw NotImplementedException("Unsupported or empty Iceberg ViewRequirement");
		}
	}
	return RequirementCheckResult::Success();
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//

int32_t IcebergMetadataCommitter::MaxFieldIdInSchema(const rest_api_objects::Schema &schema) {
	return MaxFieldIdInStruct(schema.struct_type);
}

int32_t IcebergMetadataCommitter::MaxPartitionFieldIdInSpec(const rest_api_objects::PartitionSpec &spec) {
	int32_t max_id = INITIAL_PARTITION_FIELD_ID_START;
	for (const auto &field : spec.fields) {
		if (field.field_id) {
			max_id = MaxValue<int32_t>(max_id, *field.field_id);
		}
	}
	return max_id;
}

string IcebergMetadataCommitter::ResolveCompressionCodec(const optional<case_insensitive_map_t<string>> &properties) {
	if (!properties) {
		return "none";
	}
	auto it = properties->find("write.metadata.compression-codec");
	if (it == properties->end() || it->second.empty()) {
		return "none";
	}
	auto codec = StringUtil::Lower(it->second);
	if (codec == "none" || codec == "gzip") {
		return codec;
	}
	throw InvalidConfigurationException(
	    "Unsupported 'write.metadata.compression-codec' value '%s' (supported: 'none', 'gzip')", it->second);
}

int32_t IcebergMetadataCommitter::ExtractMetadataVersion(const string &metadata_location) {
	if (metadata_location.empty()) {
		return -1;
	}
	auto slash = metadata_location.find_last_of("/\\");
	string filename = (slash == string::npos) ? metadata_location : metadata_location.substr(slash + 1);
	// Format: <version>-<uuid>[.gz].metadata.json or v<version>[.gz].metadata.json
	if (!filename.empty() && filename[0] == 'v') {
		idx_t pos = 1;
		while (pos < filename.size() && std::isdigit(static_cast<unsigned char>(filename[pos]))) {
			pos++;
		}
		if (pos > 1) {
			try {
				return std::stoi(filename.substr(1, pos - 1));
			} catch (...) {
				return -1;
			}
		}
	}
	auto dash = filename.find('-');
	if (dash == string::npos || dash == 0) {
		return -1;
	}
	for (idx_t i = 0; i < dash; i++) {
		if (!std::isdigit(static_cast<unsigned char>(filename[i]))) {
			return -1;
		}
	}
	try {
		return std::stoi(filename.substr(0, dash));
	} catch (...) {
		return -1;
	}
}

string IcebergMetadataCommitter::BuildMetadataFilePath(const string &table_location, int32_t version,
                                                       const string &compression_codec) {
	auto base = StripTrailingSlashes(table_location);
	auto uuid = UUID::ToString(UUID::GenerateRandomUUID());
	string suffix = (compression_codec == "gzip") ? ".gz.metadata.json" : ".metadata.json";
	return StringUtil::Format("%s/metadata/%s-%s%s", base, FormatVersionPrefix(version), uuid, suffix);
}

//===--------------------------------------------------------------------===//
// Initialization
//===--------------------------------------------------------------------===//

rest_api_objects::TableMetadata
IcebergMetadataCommitter::InitializeTableMetadata(const IcebergCreateTableRequest &request,
                                                  const string &resolved_location, int64_t now_ms) {
	auto json_str = request.CreateTableToJSON(false);
	auto doc = JSONDocument::Parse(json_str.c_str(), json_str.size());
	auto create_req = rest_api_objects::CreateTableRequest::FromJSON(doc->GetRoot());

	rest_api_objects::TableMetadata metadata;
	int32_t format_version = 2;
	case_insensitive_map_t<string> props;
	if (create_req.properties) {
		for (const auto &entry : *create_req.properties) {
			if (StringUtil::CIEquals(entry.first, "format-version")) {
				try {
					format_version = std::stoi(entry.second);
				} catch (...) {
					throw InvalidConfigurationException("Invalid 'format-version' property: %s", entry.second);
				}
				continue;
			}
			props.emplace(entry.first, entry.second);
		}
	}
	metadata.format_version = format_version;
	metadata.table_uuid = UUID::ToString(UUID::GenerateRandomUUID());
	metadata.location = resolved_location;
	metadata.last_updated_ms = now_ms;
	if (format_version >= 2) {
		metadata.last_sequence_number = 0;
	}
	if (format_version >= 3) {
		metadata.next_row_id = 0;
	}
	metadata.properties = std::move(props);

	// Schema
	auto schema = create_req.schema.Copy();
	if (!schema.object_1.schema_id) {
		schema.object_1.schema_id = 0;
	}
	int32_t schema_id = *schema.object_1.schema_id;
	metadata.last_column_id = MaxFieldIdInSchema(schema);
	metadata.current_schema_id = schema_id;
	metadata.schemas.emplace();
	metadata.schemas->push_back(std::move(schema));

	// Partition spec
	metadata.partition_specs.emplace();
	if (create_req.partition_spec) {
		auto spec = create_req.partition_spec->Copy();
		if (!spec.spec_id) {
			spec.spec_id = 0;
		}
		metadata.default_spec_id = *spec.spec_id;
		metadata.last_partition_id = MaxPartitionFieldIdInSpec(spec);
		metadata.partition_specs->push_back(std::move(spec));
	} else {
		rest_api_objects::PartitionSpec unpartitioned;
		unpartitioned.spec_id = 0;
		metadata.default_spec_id = 0;
		metadata.last_partition_id = INITIAL_PARTITION_FIELD_ID_START;
		metadata.partition_specs->push_back(std::move(unpartitioned));
	}

	// Sort order
	metadata.sort_orders.emplace();
	if (create_req.write_order) {
		auto order = create_req.write_order->Copy();
		metadata.default_sort_order_id = order.order_id;
		metadata.sort_orders->push_back(std::move(order));
	} else {
		rest_api_objects::SortOrder unsorted;
		unsorted.order_id = 0;
		metadata.default_sort_order_id = 0;
		metadata.sort_orders->push_back(std::move(unsorted));
	}

	metadata.snapshots.emplace();
	metadata.snapshot_log.emplace();
	metadata.metadata_log.emplace();
	metadata.refs.emplace();

	ValidateTableMetadataSupported(metadata);
	return metadata;
}

rest_api_objects::ViewMetadata
IcebergMetadataCommitter::InitializeViewMetadata(const rest_api_objects::CreateViewRequest &request,
                                                 const string &resolved_location, int64_t now_ms) {
	rest_api_objects::ViewMetadata metadata;
	metadata.view_uuid = UUID::ToString(UUID::GenerateRandomUUID());
	metadata.format_version = 1;
	metadata.location = resolved_location;

	auto schema = request.schema.Copy();
	if (!schema.object_1.schema_id) {
		schema.object_1.schema_id = 0;
	}
	int32_t schema_id = *schema.object_1.schema_id;
	metadata.schemas.push_back(std::move(schema));

	auto version = request.view_version.Copy();
	if (version.schema_id == -1) {
		version.schema_id = schema_id;
	}
	if (version.timestamp_ms == 0) {
		version.timestamp_ms = now_ms;
	}
	int32_t version_id = version.version_id;
	int64_t version_ts = version.timestamp_ms;
	metadata.versions.push_back(std::move(version));
	metadata.current_version_id = version_id;

	rest_api_objects::ViewHistoryEntry hist;
	hist.version_id = version_id;
	hist.timestamp_ms = version_ts;
	metadata.version_log.push_back(std::move(hist));

	if (!request.properties.empty()) {
		metadata.properties = request.properties;
	} else {
		metadata.properties.emplace();
	}
	return metadata;
}

//===--------------------------------------------------------------------===//
// Update Application
//===--------------------------------------------------------------------===//

TableCommitPlan IcebergMetadataCommitter::ApplyTableUpdates(const optional<ParsedTableMetadata> &current,
                                                            const vector<rest_api_objects::TableUpdate> &updates,
                                                            int64_t now_ms) {
	TableCommitPlan plan;
	rest_api_objects::TableMetadata meta;

	if (current.has_value()) {
		ValidateTableMetadataSupported(current->metadata);
		meta = current->metadata.Copy();
	} else {
		meta.format_version = 1;
		meta.table_uuid = UUID::ToString(UUID::GenerateRandomUUID());
		meta.last_updated_ms = now_ms;
		meta.last_column_id = 0;
		meta.last_partition_id = INITIAL_PARTITION_FIELD_ID_START;
		meta.schemas.emplace();
		meta.partition_specs.emplace();
		meta.sort_orders.emplace();
		meta.snapshots.emplace();
		meta.snapshot_log.emplace();
		meta.metadata_log.emplace();
		meta.refs.emplace();
		meta.properties.emplace();
	}

	// Normalize v1 single-schema / single-partition-spec into lists if needed before applying updates.
	if (!meta.schemas) {
		meta.schemas.emplace();
		if (meta.schema) {
			auto s = meta.schema->Copy();
			if (!s.object_1.schema_id) {
				s.object_1.schema_id = 0;
			}
			meta.schemas->push_back(std::move(s));
			if (!meta.current_schema_id) {
				meta.current_schema_id = 0;
			}
		}
	}
	if (!meta.partition_specs) {
		meta.partition_specs.emplace();
		if (meta.partition_spec) {
			rest_api_objects::PartitionSpec spec;
			spec.spec_id = meta.default_spec_id.value_or(0);
			for (const auto &f : *meta.partition_spec) {
				spec.fields.push_back(f.Copy());
			}
			meta.partition_specs->push_back(std::move(spec));
		}
	}
	if (!meta.sort_orders) {
		meta.sort_orders.emplace();
	}
	if (!meta.snapshots) {
		meta.snapshots.emplace();
	}
	if (!meta.snapshot_log) {
		meta.snapshot_log.emplace();
	}
	if (!meta.metadata_log) {
		meta.metadata_log.emplace();
	}
	if (!meta.refs) {
		meta.refs.emplace();
	}
	if (!meta.properties) {
		meta.properties.emplace();
	}

	// Record previous metadata in metadata-log before mutating.
	if (current.has_value() && !current->metadata_location.empty()) {
		rest_api_objects::MetadataLog::Object8 log_entry;
		log_entry.metadata_file = current->metadata_location;
		log_entry.timestamp_ms = current->metadata.last_updated_ms.value_or(now_ms);
		meta.metadata_log->value.push_back(std::move(log_entry));
	}

	optional<int32_t> last_added_schema_id;
	optional<int32_t> last_added_spec_id;
	optional<int32_t> last_added_sort_order_id;
	unordered_map<int64_t, int64_t> added_snapshot_timestamps;

	for (const auto &update : updates) {
		if (update.assign_uuidupdate) {
			meta.table_uuid = update.assign_uuidupdate->uuid;
		} else if (update.upgrade_format_version_update) {
			int32_t new_version = update.upgrade_format_version_update->format_version;
			if (new_version < meta.format_version) {
				throw InvalidInputException("Cannot downgrade Iceberg format-version from %d to %d",
				                            meta.format_version, new_version);
			}
			if (new_version > MAX_ICEBERG_FORMAT_VERSION) {
				throw NotImplementedException(
				    "Iceberg format-version %d is not supported, the highest supported version is %d", new_version,
				    MAX_ICEBERG_FORMAT_VERSION);
			}
			if (meta.format_version < 2 && new_version >= 2 && !meta.last_sequence_number) {
				meta.last_sequence_number = 0;
			}
			if (meta.format_version < 3 && new_version >= 3 && !meta.next_row_id) {
				meta.next_row_id = 0;
			}
			meta.format_version = new_version;
		} else if (update.add_schema_update) {
			auto new_schema = update.add_schema_update->schema.Copy();
			int32_t assigned_id = 0;
			if (new_schema.object_1.schema_id) {
				assigned_id = *new_schema.object_1.schema_id;
			} else {
				int32_t max_schema_id = -1;
				for (const auto &s : *meta.schemas) {
					if (s.object_1.schema_id) {
						max_schema_id = MaxValue<int32_t>(max_schema_id, *s.object_1.schema_id);
					}
				}
				assigned_id = max_schema_id + 1;
				new_schema.object_1.schema_id = assigned_id;
			}
			int32_t max_field_id = MaxFieldIdInSchema(new_schema);
			int32_t current_last_col = meta.last_column_id.value_or(0);
			if (update.add_schema_update->last_column_id) {
				current_last_col = MaxValue<int32_t>(current_last_col, *update.add_schema_update->last_column_id);
			}
			meta.last_column_id = MaxValue<int32_t>(current_last_col, max_field_id);

			// Replace if a schema with the same ID already exists, otherwise append.
			bool replaced = false;
			for (auto &existing : *meta.schemas) {
				if (existing.object_1.schema_id && *existing.object_1.schema_id == assigned_id) {
					existing = std::move(new_schema);
					replaced = true;
					break;
				}
			}
			if (!replaced) {
				meta.schemas->push_back(std::move(new_schema));
			}
			last_added_schema_id = assigned_id;
		} else if (update.set_current_schema_update) {
			int32_t target_id = update.set_current_schema_update->schema_id;
			if (target_id == -1) {
				if (!last_added_schema_id) {
					throw InvalidInputException(
					    "Cannot set-current-schema to -1 without a preceding add-schema update");
				}
				target_id = *last_added_schema_id;
			}
			bool found = false;
			for (const auto &s : *meta.schemas) {
				if (s.object_1.schema_id && *s.object_1.schema_id == target_id) {
					found = true;
					break;
				}
			}
			if (!found) {
				throw InvalidInputException("Cannot set current schema to unknown schema-id %d", target_id);
			}
			meta.current_schema_id = target_id;
		} else if (update.add_partition_spec_update) {
			auto new_spec = update.add_partition_spec_update->spec.Copy();
			int32_t assigned_spec_id = 0;
			if (new_spec.spec_id) {
				assigned_spec_id = *new_spec.spec_id;
			} else {
				int32_t max_spec_id = -1;
				for (const auto &sp : *meta.partition_specs) {
					if (sp.spec_id) {
						max_spec_id = MaxValue<int32_t>(max_spec_id, *sp.spec_id);
					}
				}
				assigned_spec_id = max_spec_id + 1;
				new_spec.spec_id = assigned_spec_id;
			}
			int32_t current_last_part = meta.last_partition_id.value_or(INITIAL_PARTITION_FIELD_ID_START);
			for (auto &field : new_spec.fields) {
				if (!field.field_id) {
					current_last_part++;
					field.field_id = current_last_part;
				} else {
					current_last_part = MaxValue<int32_t>(current_last_part, *field.field_id);
				}
			}
			meta.last_partition_id = current_last_part;

			bool replaced = false;
			for (auto &existing : *meta.partition_specs) {
				if (existing.spec_id && *existing.spec_id == assigned_spec_id) {
					existing = std::move(new_spec);
					replaced = true;
					break;
				}
			}
			if (!replaced) {
				meta.partition_specs->push_back(std::move(new_spec));
			}
			last_added_spec_id = assigned_spec_id;
		} else if (update.set_default_spec_update) {
			int32_t target_id = update.set_default_spec_update->spec_id;
			if (target_id == -1) {
				if (!last_added_spec_id) {
					throw InvalidInputException("Cannot set-default-spec to -1 without a preceding add-spec update");
				}
				target_id = *last_added_spec_id;
			}
			bool found = false;
			for (const auto &sp : *meta.partition_specs) {
				if (sp.spec_id && *sp.spec_id == target_id) {
					found = true;
					break;
				}
			}
			if (!found) {
				throw InvalidInputException("Cannot set default partition spec to unknown spec-id %d", target_id);
			}
			meta.default_spec_id = target_id;
		} else if (update.add_sort_order_update) {
			auto new_order = update.add_sort_order_update->sort_order.Copy();
			int32_t assigned_order_id = new_order.order_id;
			bool replaced = false;
			for (auto &existing : *meta.sort_orders) {
				if (existing.order_id == assigned_order_id) {
					existing = std::move(new_order);
					replaced = true;
					break;
				}
			}
			if (!replaced) {
				meta.sort_orders->push_back(std::move(new_order));
			}
			last_added_sort_order_id = assigned_order_id;
		} else if (update.set_default_sort_order_update) {
			int32_t target_id = update.set_default_sort_order_update->sort_order_id;
			if (target_id == -1) {
				if (!last_added_sort_order_id) {
					throw InvalidInputException(
					    "Cannot set-default-sort-order to -1 without a preceding add-sort-order update");
				}
				target_id = *last_added_sort_order_id;
			}
			bool found = false;
			for (const auto &ord : *meta.sort_orders) {
				if (ord.order_id == target_id) {
					found = true;
					break;
				}
			}
			if (!found) {
				throw InvalidInputException("Cannot set default sort order to unknown order-id %d", target_id);
			}
			meta.default_sort_order_id = target_id;
		} else if (update.add_snapshot_update) {
			auto snap = update.add_snapshot_update->snapshot.Copy();
			if (meta.format_version >= 2 && snap.sequence_number) {
				int64_t prev_seq = meta.last_sequence_number.value_or(0);
				meta.last_sequence_number = MaxValue<int64_t>(prev_seq, *snap.sequence_number);
			}
			if (meta.format_version >= 3 && snap.first_row_id && snap.added_rows) {
				int64_t end_row_id = *snap.first_row_id + *snap.added_rows;
				int64_t prev_next = meta.next_row_id.value_or(0);
				meta.next_row_id = MaxValue<int64_t>(prev_next, end_row_id);
			}
			added_snapshot_timestamps[snap.snapshot_id] = snap.timestamp_ms;
			meta.snapshots->push_back(std::move(snap));
		} else if (update.set_snapshot_ref_update) {
			const auto &ref_name = update.set_snapshot_ref_update->ref_name;
			auto ref_copy = update.set_snapshot_ref_update->snapshot_reference.Copy();
			int64_t snap_id = ref_copy.snapshot_id;
			meta.refs->additional_properties.erase(ref_name);
			meta.refs->additional_properties.emplace(ref_name, std::move(ref_copy));
			if (ref_name == "main") {
				bool changed = !meta.current_snapshot_id || *meta.current_snapshot_id != snap_id;
				meta.current_snapshot_id = snap_id;
				if (changed) {
					auto ts_it = added_snapshot_timestamps.find(snap_id);
					int64_t log_ts = (ts_it != added_snapshot_timestamps.end()) ? ts_it->second : now_ms;
					rest_api_objects::SnapshotLog::Object7 log_entry;
					log_entry.snapshot_id = snap_id;
					log_entry.timestamp_ms = log_ts;
					meta.snapshot_log->value.push_back(std::move(log_entry));
				}
			}
		} else if (update.remove_snapshots_update) {
			unordered_set<int64_t> to_remove(update.remove_snapshots_update->snapshot_ids.begin(),
			                                 update.remove_snapshots_update->snapshot_ids.end());
			auto &snaps = *meta.snapshots;
			snaps.erase(std::remove_if(snaps.begin(), snaps.end(),
			                           [&](const rest_api_objects::Snapshot &s) {
				                           return to_remove.count(s.snapshot_id) > 0;
			                           }),
			            snaps.end());
			auto &slog = meta.snapshot_log->value;
			vector<rest_api_objects::SnapshotLog::Object7> retained_log;
			for (auto &entry : slog) {
				if (to_remove.count(entry.snapshot_id) > 0) {
					retained_log.clear();
				} else {
					retained_log.push_back(std::move(entry));
				}
			}
			slog = std::move(retained_log);
		} else if (update.remove_snapshot_ref_update) {
			const auto &ref_name = update.remove_snapshot_ref_update->ref_name;
			meta.refs->additional_properties.erase(ref_name);
			if (ref_name == "main") {
				meta.current_snapshot_id.reset();
			}
		} else if (update.set_location_update) {
			meta.location = update.set_location_update->location;
		} else if (update.set_properties_update) {
			for (const auto &kv : update.set_properties_update->updates) {
				if (StringUtil::CIEquals(kv.first, "encryption.key-id")) {
					throw NotImplementedException(
					    "Iceberg table encryption is not supported (encryption.key-id cannot be set)");
				}
				(*meta.properties)[kv.first] = kv.second;
			}
		} else if (update.remove_properties_update) {
			for (const auto &key : update.remove_properties_update->removals) {
				meta.properties->erase(key);
			}
		} else if (update.remove_schemas_update) {
			unordered_set<int32_t> to_remove(update.remove_schemas_update->schema_ids.begin(),
			                                 update.remove_schemas_update->schema_ids.end());
			if (meta.current_schema_id && to_remove.count(*meta.current_schema_id) > 0) {
				throw InvalidInputException("Cannot remove current schema-id %d", *meta.current_schema_id);
			}
			auto &schemas = *meta.schemas;
			schemas.erase(std::remove_if(schemas.begin(), schemas.end(),
			                             [&](const rest_api_objects::Schema &s) {
				                             return s.object_1.schema_id && to_remove.count(*s.object_1.schema_id) > 0;
			                             }),
			              schemas.end());
		} else if (update.remove_partition_specs_update) {
			unordered_set<int32_t> to_remove(update.remove_partition_specs_update->spec_ids.begin(),
			                                 update.remove_partition_specs_update->spec_ids.end());
			if (meta.default_spec_id && to_remove.count(*meta.default_spec_id) > 0) {
				throw InvalidInputException("Cannot remove default partition spec-id %d", *meta.default_spec_id);
			}
			auto &specs = *meta.partition_specs;
			specs.erase(std::remove_if(specs.begin(), specs.end(),
			                           [&](const rest_api_objects::PartitionSpec &sp) {
				                           return sp.spec_id && to_remove.count(*sp.spec_id) > 0;
			                           }),
			            specs.end());
		} else if (update.set_statistics_update) {
			if (!meta.statistics) {
				meta.statistics.emplace();
			}
			auto stats = update.set_statistics_update->statistics.Copy();
			int64_t target_snap = update.set_statistics_update->snapshot_id.value_or(stats.snapshot_id);
			bool replaced = false;
			for (auto &existing : *meta.statistics) {
				if (existing.snapshot_id == target_snap) {
					existing = std::move(stats);
					replaced = true;
					break;
				}
			}
			if (!replaced) {
				meta.statistics->push_back(std::move(stats));
			}
		} else if (update.remove_statistics_update) {
			if (meta.statistics) {
				int64_t target_snap = update.remove_statistics_update->snapshot_id;
				auto &stats = *meta.statistics;
				stats.erase(std::remove_if(stats.begin(), stats.end(),
				                           [&](const rest_api_objects::StatisticsFile &s) {
					                           return s.snapshot_id == target_snap;
				                           }),
				            stats.end());
			}
		} else if (update.set_partition_statistics_update) {
			if (!meta.partition_statistics) {
				meta.partition_statistics.emplace();
			}
			auto pstats = update.set_partition_statistics_update->partition_statistics.Copy();
			int64_t target_snap = pstats.snapshot_id;
			bool replaced = false;
			for (auto &existing : *meta.partition_statistics) {
				if (existing.snapshot_id == target_snap) {
					existing = std::move(pstats);
					replaced = true;
					break;
				}
			}
			if (!replaced) {
				meta.partition_statistics->push_back(std::move(pstats));
			}
		} else if (update.remove_partition_statistics_update) {
			if (meta.partition_statistics) {
				int64_t target_snap = update.remove_partition_statistics_update->snapshot_id;
				auto &pstats = *meta.partition_statistics;
				pstats.erase(std::remove_if(pstats.begin(), pstats.end(),
				                            [&](const rest_api_objects::PartitionStatisticsFile &s) {
					                            return s.snapshot_id == target_snap;
				                            }),
				             pstats.end());
			}
		} else if (update.add_encryption_key_update) {
			throw NotImplementedException("Iceberg table encryption update 'add-encryption-key' is not supported");
		} else if (update.remove_encryption_key_update) {
			throw NotImplementedException("Iceberg table encryption update 'remove-encryption-key' is not supported");
		} else {
			throw NotImplementedException("Unsupported or empty Iceberg TableUpdate");
		}
	}

	meta.last_updated_ms = now_ms;

	// Prune metadata-log according to write.metadata.previous-versions-max.
	int32_t max_prev = ParsePreviousVersionsMax(meta.properties);
	bool delete_after_commit = DeleteAfterCommitEnabled(meta.properties);
	auto &mlog = meta.metadata_log->value;
	if (static_cast<int32_t>(mlog.size()) > max_prev) {
		idx_t excess = mlog.size() - static_cast<idx_t>(max_prev);
		if (delete_after_commit) {
			for (idx_t i = 0; i < excess; i++) {
				plan.pruned_metadata_files.push_back(mlog[i].metadata_file);
			}
		}
		mlog.erase(mlog.begin(), mlog.begin() + static_cast<std::ptrdiff_t>(excess));
	}

	// Compression codec & next metadata location
	plan.compression_codec = ResolveCompressionCodec(meta.properties);
	if (!meta.location || meta.location->empty()) {
		throw InvalidConfigurationException("Cannot commit Iceberg table metadata without a table location");
	}
	int32_t next_version = 0;
	if (current.has_value() && !current->metadata_location.empty()) {
		int32_t prev_version = ExtractMetadataVersion(current->metadata_location);
		next_version = (prev_version >= 0) ? (prev_version + 1) : static_cast<int32_t>(mlog.size());
	}
	plan.new_metadata_location = BuildMetadataFilePath(*meta.location, next_version, plan.compression_codec);
	plan.new_metadata_json =
	    SerializeTableMetadata(meta, current.has_value() ? current->raw_doc.get() : nullptr);
	plan.new_metadata = std::move(meta);
	return plan;
}

ViewCommitPlan IcebergMetadataCommitter::ApplyViewUpdates(const optional<ParsedViewMetadata> &current,
                                                          const vector<rest_api_objects::ViewUpdate> &updates,
                                                          int64_t now_ms) {
	ViewCommitPlan plan;
	rest_api_objects::ViewMetadata meta;
	if (current.has_value()) {
		meta = current->metadata.Copy();
	} else {
		meta.view_uuid = UUID::ToString(UUID::GenerateRandomUUID());
		meta.format_version = 1;
		meta.current_version_id = -1;
		meta.properties.emplace();
	}
	if (!meta.properties) {
		meta.properties.emplace();
	}

	optional<int32_t> last_added_schema_id;
	optional<int32_t> last_added_version_id;

	for (const auto &update : updates) {
		if (update.assign_uuidupdate) {
			meta.view_uuid = update.assign_uuidupdate->uuid;
		} else if (update.upgrade_format_version_update) {
			int32_t new_version = update.upgrade_format_version_update->format_version;
			if (new_version < meta.format_version) {
				throw InvalidInputException("Cannot downgrade Iceberg view format-version from %d to %d",
				                            meta.format_version, new_version);
			}
			if (new_version != 1) {
				throw NotImplementedException("Iceberg view format-version %d is not supported (only version 1)",
				                              new_version);
			}
			meta.format_version = new_version;
		} else if (update.add_schema_update) {
			auto new_schema = update.add_schema_update->schema.Copy();
			int32_t assigned_id = 0;
			if (new_schema.object_1.schema_id) {
				assigned_id = *new_schema.object_1.schema_id;
			} else {
				int32_t max_id = -1;
				for (const auto &s : meta.schemas) {
					if (s.object_1.schema_id) {
						max_id = MaxValue<int32_t>(max_id, *s.object_1.schema_id);
					}
				}
				assigned_id = max_id + 1;
				new_schema.object_1.schema_id = assigned_id;
			}
			bool replaced = false;
			for (auto &existing : meta.schemas) {
				if (existing.object_1.schema_id && *existing.object_1.schema_id == assigned_id) {
					existing = std::move(new_schema);
					replaced = true;
					break;
				}
			}
			if (!replaced) {
				meta.schemas.push_back(std::move(new_schema));
			}
			last_added_schema_id = assigned_id;
		} else if (update.set_location_update) {
			meta.location = update.set_location_update->location;
		} else if (update.set_properties_update) {
			for (const auto &kv : update.set_properties_update->updates) {
				(*meta.properties)[kv.first] = kv.second;
			}
		} else if (update.remove_properties_update) {
			for (const auto &key : update.remove_properties_update->removals) {
				meta.properties->erase(key);
			}
		} else if (update.add_view_version_update) {
			auto ver = update.add_view_version_update->view_version.Copy();
			if (ver.schema_id == -1) {
				if (!last_added_schema_id) {
					throw InvalidInputException(
					    "Cannot add-view-version with schema-id -1 without a preceding add-schema update");
				}
				ver.schema_id = *last_added_schema_id;
			}
			int32_t ver_id = ver.version_id;
			bool replaced = false;
			for (auto &existing : meta.versions) {
				if (existing.version_id == ver_id) {
					existing = std::move(ver);
					replaced = true;
					break;
				}
			}
			if (!replaced) {
				meta.versions.push_back(std::move(ver));
			}
			last_added_version_id = ver_id;
		} else if (update.set_current_view_version_update) {
			int32_t target_id = update.set_current_view_version_update->view_version_id;
			if (target_id == -1) {
				if (!last_added_version_id) {
					throw InvalidInputException(
					    "Cannot set-current-view-version to -1 without a preceding add-view-version update");
				}
				target_id = *last_added_version_id;
			}
			bool found = false;
			for (const auto &v : meta.versions) {
				if (v.version_id == target_id) {
					found = true;
					break;
				}
			}
			if (!found) {
				throw InvalidInputException("Cannot set current view version to unknown version-id %d", target_id);
			}
			meta.current_version_id = target_id;
			rest_api_objects::ViewHistoryEntry entry;
			entry.version_id = target_id;
			entry.timestamp_ms = now_ms;
			meta.version_log.push_back(std::move(entry));
		} else {
			throw NotImplementedException("Unsupported or empty Iceberg ViewUpdate");
		}
	}

	plan.compression_codec = ResolveCompressionCodec(meta.properties);
	if (meta.location.empty()) {
		throw InvalidConfigurationException("Cannot commit Iceberg view metadata without a view location");
	}
	int32_t next_version = 0;
	if (current.has_value() && !current->metadata_location.empty()) {
		int32_t prev_version = ExtractMetadataVersion(current->metadata_location);
		next_version = (prev_version >= 0) ? (prev_version + 1) : static_cast<int32_t>(meta.version_log.size());
	}
	plan.new_metadata_location = BuildMetadataFilePath(meta.location, next_version, plan.compression_codec);
	plan.new_metadata_json =
	    SerializeViewMetadata(meta, current.has_value() ? current->raw_doc.get() : nullptr);
	plan.new_metadata = std::move(meta);
	return plan;
}

//===--------------------------------------------------------------------===//
// Serialization & File I/O
//===--------------------------------------------------------------------===//

string IcebergMetadataCommitter::SerializeTableMetadata(const rest_api_objects::TableMetadata &metadata,
                                                        optional_ptr<const JSONDocument> original_doc) {
	JSONWriter writer;
	auto root = metadata.ToJSON(writer);
	if (original_doc) {
		CopyUnknownTopLevelKeys(writer, root, *original_doc, TableMetadataOwnedKeys());
	}
	writer.SetRoot(root);
	return writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);
}

string IcebergMetadataCommitter::SerializeViewMetadata(const rest_api_objects::ViewMetadata &metadata,
                                                       optional_ptr<const JSONDocument> original_doc) {
	JSONWriter writer;
	auto root = metadata.ToJSON(writer);
	if (original_doc) {
		CopyUnknownTopLevelKeys(writer, root, *original_doc, ViewMetadataOwnedKeys());
	}
	writer.SetRoot(root);
	return writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);
}

void IcebergMetadataCommitter::WriteMetadataFile(FileSystem &fs, const string &path, const string &json_content,
                                                 const string &compression_codec) {
	if (compression_codec != "none" && compression_codec != "gzip") {
		throw InvalidConfigurationException(
		    "Unsupported 'write.metadata.compression-codec' value '%s' (supported: 'none', 'gzip')", compression_codec);
	}
	FileOpenFlags flags = FileOpenFlags::FILE_FLAGS_WRITE | FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW;

	auto write_all = [&](const string &target_path) {
		auto handle = fs.OpenFile(target_path, flags);
		if (compression_codec == "gzip") {
			GZipFileSystem gzip_fs;
			handle = gzip_fs.OpenCompressedFile(QueryContext(), std::move(handle), true);
		}
		handle->Write(const_cast<char *>(json_content.data()), json_content.size());
		if (compression_codec != "gzip") {
			handle->Sync();
		}
		handle->Close();
	};

	if (IsLocalPath(path)) {
		string local_path = StripFileSchemeForLocalCheck(path);
		auto parent = Path::FromString(local_path).Parent().ToString();
		if (!parent.empty() && !fs.DirectoryExists(parent)) {
			fs.CreateDirectoriesRecursive(parent);
		}
		string tmp_path = local_path + ".tmp." + UUID::ToString(UUID::GenerateRandomUUID());
		try {
			write_all(tmp_path);
			fs.MoveFile(tmp_path, local_path);
		} catch (...) {
			if (fs.FileExists(tmp_path)) {
				fs.TryRemoveFile(tmp_path);
			}
			throw;
		}
	} else {
		write_all(path);
	}
}

} // namespace duckdb
