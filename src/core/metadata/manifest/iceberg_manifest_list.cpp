#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/manifest/iceberg_pending_manifest.hpp"
#include "core/metadata/manifest/iceberg_root_manifest.hpp"

#include "core/metadata/manifest/iceberg_avro_codec.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/operator/add.hpp"

#include "core/metadata/partition/iceberg_partition_spec.hpp"
#include "core/expression/iceberg_value.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "core/expression/iceberg_transform.hpp"
#include "planning/metadata_io/avro/avro_scan.hpp"
#include "common/iceberg_utils.hpp"
#include "core/metadata/manifest/iceberg_manifest.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "planning/metadata_io/manifest/iceberg_manifest_reader.hpp"
#include "planning/metadata_io/manifest_list/iceberg_manifest_list_reader.hpp"
#include "catalog/rest/api/catalog_utils.hpp"
#include "duckdb/common/json_document.hpp"
#include "re2/re2.h"
#include "rest_catalog/objects/json_utils.hpp"

#include <cmath>
#include <optional>

namespace duckdb {

IcebergManifestFile IcebergManifestFile::FromRootReference(const string &table_location,
                                                           const IcebergTableMetadata &metadata,
                                                           shared_ptr<const IcebergManifestRef> owner,
                                                           IcebergManifestContentType content) {
	auto &ref = *owner;
	if (ref.key_metadata) {
		throw NotImplementedException("Scanning encrypted Avro %s manifest '%s' is not supported",
		                              content == IcebergManifestContentType::DATA ? "data" : "delete", ref.location);
	}
	if (ref.spec_id && !metadata.FindPartitionSpecById(*ref.spec_id)) {
		throw InvalidConfigurationException("Avro manifest '%s' references unknown spec_id %d", ref.location,
		                                    *ref.spec_id);
	}
	IcebergManifest descriptor(ref.spec_id.value_or(IcebergPartitionSpec::NO_SPEC_ID), content,
	                           *ref.tracking.sequence_number);
	descriptor.first_row_id = ref.tracking.first_row_id;
	descriptor.min_sequence_number = ref.manifest_info.min_sequence_number;
	IcebergManifestFile child(IcebergUtils::ResolveTableRelativeLocation(table_location, ref.location),
	                          ref.file_size_in_bytes, *ref.tracking.snapshot_id, std::move(descriptor));
	child.root_reference = std::move(owner);
	return child;
}

optional<idx_t> IcebergManifestFile::DeclaredEntryCount() const {
	if (root_reference) {
		return NumericCast<idx_t>(root_reference->record_count);
	}
	if (counts && counts->FilesComplete()) {
		return *counts->added_files_count + *counts->existing_files_count + *counts->deleted_files_count;
	}
	return nullopt;
}

void IcebergManifestFile::ValidateRootEntryCount(idx_t actual) const {
	if (root_reference && actual != NumericCast<idx_t>(root_reference->record_count)) {
		throw InvalidConfigurationException("Avro manifest '%s' has entry count %llu, expected %lld", manifest_path,
		                                    actual, root_reference->record_count);
	}
}

void IcebergManifestFile::ValidateHeader(const IcebergManifestMetadata &header) const {
	auto min_version = content == IcebergManifestContentType::DELETE ? 2 : 1;
	if (root_reference && (header.format_version < min_version || header.format_version > 3)) {
		throw InvalidConfigurationException("Avro manifest '%s' has unsupported format-version %d", manifest_path,
		                                    header.format_version);
	}
	bool check_spec = root_reference ? root_reference->spec_id.has_value() : header.format_version >= 2;
	if (content != header.content || (check_spec && partition_spec_id != header.partition_spec_id)) {
		throw InvalidConfigurationException("Manifest file '%s' header does not match its %s descriptor", manifest_path,
		                                    root_reference ? "root manifest" : "manifest-list");
	}
}

string IcebergManifestContentTypeToString(IcebergManifestContentType type) {
	switch (type) {
	case IcebergManifestContentType::DATA:
		return "DATA";
	case IcebergManifestContentType::DELETE:
		return "DELETE";
	default:
		throw InvalidConfigurationException("Invalid Manifest Content Type");
	}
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

int32_t IcebergManifestMetadata::GetSchemaIdForWrite() const {
	if (!schema_id) {
		throw InvalidConfigurationException("Cannot rewrite a V1 manifest whose writer schema is absent from the "
		                                    "table's schema history");
	}
	return *schema_id;
}

IcebergManifestMetadata IcebergManifestMetadata::FromTableMetadata(const IcebergTableMetadata &table_metadata,
                                                                   IcebergManifestContentType content,
                                                                   optional<int32_t> partition_spec_id) {
	return IcebergManifestMetadata(table_metadata.GetCurrentSchemaId(),
	                               partition_spec_id ? *partition_spec_id
	                                                 : NumericCast<int32_t>(table_metadata.default_spec_id),
	                               NumericCast<int32_t>(table_metadata.iceberg_version), content);
}

unordered_map<string, string> GetManifestMetadataMap(const IcebergTableMetadata &table_metadata,
                                                     const IcebergManifestMetadata &manifest_metadata) {
	unordered_map<string, string> result;
	result.reserve(6);
	auto schema_id = manifest_metadata.GetSchemaIdForWrite();
	auto partition_spec_id = manifest_metadata.partition_spec_id;
	auto format_version = manifest_metadata.format_version;
	auto content = manifest_metadata.content;

	JSONWriter writer;
	auto schema_root_obj = writer.CreateObject();
	writer.SetRoot(schema_root_obj);
	IcebergCreateTableRequest::PopulateSchema(writer, schema_root_obj, table_metadata.GetSchemaFromId(schema_id));
	result.emplace("schema", writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN));
	result.emplace("schema-id", std::to_string(schema_id));

	auto partition_spec = table_metadata.FindPartitionSpecById(partition_spec_id);
	if (!partition_spec) {
		throw InvalidConfigurationException("Cannot find partition spec with id " + std::to_string(partition_spec_id));
	}
	result.emplace("partition-spec", partition_spec->FieldsToJSONString());
	result.emplace("partition-spec-id", std::to_string(partition_spec_id));
	result.emplace("format-version", std::to_string(format_version));
	result.emplace("content", content == IcebergManifestContentType::DATA ? "data" : "deletes");
	return result;
}

IcebergManifestCounts IcebergManifestCounts::Zero() {
	IcebergManifestCounts result;
	result.added_files_count = 0;
	result.existing_files_count = 0;
	result.deleted_files_count = 0;
	result.added_rows_count = 0;
	result.existing_rows_count = 0;
	result.deleted_rows_count = 0;
	return result;
}

vector<IcebergManifestEntry> IcebergManifestFile::PrepareEntriesForRewrite(vector<IcebergManifestEntry> entries) const {
	auto next_row_id = content == IcebergManifestContentType::DATA ? first_row_id : nullopt;
	vector<IcebergManifestEntry> result;
	result.reserve(entries.size());
	for (auto &entry : entries) {
		//! Tombstones never consume inherited row IDs, so dropping them leaves the live files' ranges intact.
		if (entry.status == IcebergManifestEntryStatusType::DELETED) {
			continue;
		}
		entry.SetSnapshotId(entry.GetSnapshotId(*this));
		entry.SetSequenceNumber(entry.GetSequenceNumber(*this));
		entry.SetFileSequenceNumber(entry.GetFileSequenceNumber(*this));

		auto &data_file = entry.data_file;
		if (next_row_id && !data_file.HasFirstRowId()) {
			int64_t following_row_id;
			if (*next_row_id < 0 || data_file.record_count < 0 ||
			    !TryAddOperator::Operation(*next_row_id, data_file.record_count, following_row_id)) {
				throw InvalidConfigurationException("Cannot inherit row IDs from manifest '%s': invalid row ID range",
				                                    manifest_path);
			}
			data_file.SetFirstRowId(*next_row_id);
			next_row_id = following_row_id;
		}
		if (entry.status == IcebergManifestEntryStatusType::ADDED) {
			entry.status = IcebergManifestEntryStatusType::EXISTING;
		}
		result.push_back(std::move(entry));
	}
	return result;
}

void IcebergManifest::SetCountsFromEntries(const vector<IcebergManifestEntry> &entries) {
	counts = IcebergManifestCounts::Zero();
	auto &manifest_counts = *counts;
	for (const auto &entry : entries) {
		switch (entry.status) {
		case IcebergManifestEntryStatusType::ADDED:
			(*manifest_counts.added_files_count)++;
			*manifest_counts.added_rows_count += entry.data_file.record_count;
			break;
		case IcebergManifestEntryStatusType::EXISTING:
			(*manifest_counts.existing_files_count)++;
			*manifest_counts.existing_rows_count += entry.data_file.record_count;
			break;
		case IcebergManifestEntryStatusType::DELETED:
			(*manifest_counts.deleted_files_count)++;
			*manifest_counts.deleted_rows_count += entry.data_file.record_count;
			break;
		default:
			throw InvalidConfigurationException("Invalid manifest entry status");
		}
	}
}

IcebergManifest IcebergManifest::CreateFromEntries(ClientContext &context, sequence_number_t sequence_number,
                                                   const IcebergTableMetadata &table_metadata,
                                                   const IcebergManifestMetadata &manifest_metadata,
                                                   const vector<IcebergManifestEntry> &manifest_entries,
                                                   optional<int64_t> first_row_id) {
	auto manifest_content = manifest_metadata.content;
	auto manifest_partition_spec_id = manifest_metadata.partition_spec_id;
	IcebergManifest manifest(manifest_partition_spec_id, manifest_content, sequence_number);
	if (manifest_content == IcebergManifestContentType::DATA) {
		manifest.first_row_id = first_row_id;
	}

	manifest.SetCountsFromEntries(manifest_entries);

	for (const auto &manifest_entry : manifest_entries) {
		const auto &data_file = manifest_entry.data_file;
		if (manifest_content == IcebergManifestContentType::DATA &&
		    data_file.content != IcebergManifestEntryContentType::DATA) {
			throw InvalidConfigurationException("Encountered data_file.content != DATA in DATA manifest");
		}
		if (manifest_content == IcebergManifestContentType::DELETE &&
		    data_file.content == IcebergManifestEntryContentType::DATA) {
			throw InvalidConfigurationException("Encountered data_file.content == DATA in DELETE manifest");
		}

		auto entry_data_seq = manifest_entry.GetSequenceNumber(manifest);
		if (!manifest.min_sequence_number || entry_data_seq < *manifest.min_sequence_number) {
			manifest.min_sequence_number = entry_data_seq;
		}
	}
	// Compute partition field summaries (upper/lower bounds) for the manifest list entry
	// Rewrites can use a historical spec even when the table's current spec is unpartitioned.
	auto partition_spec_it = table_metadata.partition_specs.find(manifest_partition_spec_id);
	if (partition_spec_it == table_metadata.partition_specs.end()) {
		throw InvalidConfigurationException("Cannot find partition spec with id " +
		                                    std::to_string(manifest_partition_spec_id));
	}
	auto &partition_spec = partition_spec_it->second;
	if (partition_spec.IsPartitioned()) {
		auto &target_schema = table_metadata.GetSchemaFromId(manifest_metadata.GetSchemaIdForWrite());
		manifest.partitions.Create(context, table_metadata, target_schema, partition_spec, manifest_entries);
	}

	return manifest;
}

IcebergManifestListEntry IcebergManifestListEntry::CreateForScan(ClientContext &context,
                                                                 sequence_number_t sequence_number,
                                                                 const IcebergTableMetadata &table_metadata,
                                                                 const IcebergManifestMetadata &manifest_metadata,
                                                                 vector<IcebergManifestEntry> entries) {
	auto manifest = IcebergManifest::CreateFromEntries(context, sequence_number, table_metadata, manifest_metadata,
	                                                   entries, nullopt);
	return IcebergManifestListEntry(std::move(manifest), manifest_metadata, std::move(entries));
}

IcebergManifestListEntry IcebergPendingManifest::CreateScanEntry(ClientContext &context,
                                                                 const IcebergTableMetadata &table_metadata,
                                                                 sequence_number_t sequence_number) const {
	return IcebergManifestListEntry::CreateForScan(context, sequence_number, table_metadata, metadata, entries);
}

// Iceberg Java compares UUIDs as two signed longs; DuckDB compares unsigned bytes.
// See https://github.com/apache/iceberg/issues/14216.
static bool UUIDLessThanSigned(const Value &left, const Value &right) {
	// Undo DuckDB's internal sign-bit flip before interpreting the UUID halves as signed.
	auto left_bits = BaseUUID::ToUHugeint(left.GetValueUnsafe<hugeint_t>());
	auto right_bits = BaseUUID::ToUHugeint(right.GetValueUnsafe<hugeint_t>());
	auto left_upper = static_cast<int64_t>(left_bits.upper);
	auto right_upper = static_cast<int64_t>(right_bits.upper);
	if (left_upper != right_upper) {
		return left_upper < right_upper;
	}
	return static_cast<int64_t>(left_bits.lower) < static_cast<int64_t>(right_bits.lower);
}

//! A UUID bound is its 16 bytes in big-endian order
static Value SerializeUUIDBound(const Value &uuid) {
	data_t bytes[16];
	BaseUUID::ToBlob(uuid.GetValueUnsafe<hugeint_t>(), bytes);
	return Value::BLOB(bytes, sizeof(bytes));
}

static bool PartitionBoundLessThan(const Value &left, const Value &right) {
	if (left.type().IsFloating()) {
		auto l = left.GetValue<double>();
		auto r = right.GetValue<double>();
		if (l == 0 && r == 0) {
			return std::signbit(l) && !std::signbit(r);
		}
	}
	return left < right;
}

void ManifestPartitions::Create(ClientContext &context, const IcebergTableMetadata &metadata,
                                const IcebergTableSchema &target_schema, const IcebergPartitionSpec &partition_spec,
                                const vector<IcebergManifestEntry> &manifest_entries) {
	if (manifest_entries.empty() || partition_spec.fields.empty()) {
		return;
	}

	// Check if any entry has partition info
	for (auto &entry : manifest_entries) {
		if (entry.data_file.partition_info.empty()) {
			throw InvalidInputException(
			    "Manifest file contains entries without partition info even though there is a partition spec");
		}
	}

	has_partitions = true;

	auto num_fields = partition_spec.fields.size();
	field_summary.resize(num_fields);
	vector<Value> min_values(num_fields);
	vector<Value> max_values(num_fields);
	// Track both UUID orders: matching extrema make the bounds safe for either reader.
	vector<Value> signed_min_values(num_fields);
	vector<Value> signed_max_values(num_fields);
	vector<bool> initialized(num_fields, false);

	for (auto &entry : manifest_entries) {
		auto &data_file = entry.data_file;
		auto data_extended_partition_info =
		    data_file.GetExtendedPartitionInfo(context, metadata, target_schema, partition_spec);
		for (idx_t i = 0; i < num_fields; i++) {
			auto &extended_partition_info = data_extended_partition_info[i];
			if (extended_partition_info.value.IsNull()) {
				field_summary[i].contains_null = true;
				continue;
			}

			// Get them serialized type from the DataFilePartitionInfo's transform and source_type
			auto serialized_type =
			    extended_partition_info.transform.GetSerializedType(extended_partition_info.source_type);

			// Compare partition values in the manifest schema's type.
			auto typed_value = extended_partition_info.value.DefaultCastAs(serialized_type);

			if ((serialized_type.id() == LogicalTypeId::FLOAT && Value::IsNan(typed_value.GetValue<float>())) ||
			    (serialized_type.id() == LogicalTypeId::DOUBLE && Value::IsNan(typed_value.GetValue<double>()))) {
				field_summary[i].contains_nan = true;
				continue;
			}

			if (!initialized[i]) {
				min_values[i] = typed_value;
				max_values[i] = typed_value;
				signed_min_values[i] = typed_value;
				signed_max_values[i] = typed_value;
				initialized[i] = true;
			} else {
				if (PartitionBoundLessThan(typed_value, min_values[i])) {
					min_values[i] = typed_value;
				}
				if (PartitionBoundLessThan(max_values[i], typed_value)) {
					max_values[i] = typed_value;
				}
				if (typed_value.type().id() == LogicalTypeId::UUID) {
					if (UUIDLessThanSigned(typed_value, signed_min_values[i])) {
						signed_min_values[i] = typed_value;
					}
					if (UUIDLessThanSigned(signed_max_values[i], typed_value)) {
						signed_max_values[i] = typed_value;
					}
				}
			}
		}
	}

	for (idx_t i = 0; i < num_fields; i++) {
		if (!initialized[i] || min_values[i].type().id() != LogicalTypeId::UUID) {
			continue;
		}
		if (min_values[i] != signed_min_values[i] || max_values[i] != signed_max_values[i]) {
			// Either differing extremum can cause false pruning. Omit the entire optional list:
			// null field bounds mean all-null/NaN, and a partial list would lose field positions.
			has_partitions = false;
			field_summary.clear();
			return;
		}
	}

	// Serialize the min/max values as bounds
	for (idx_t i = 0; i < num_fields; i++) {
		if (!initialized[i]) {
			// Bounds exclude nulls and NaNs. A field containing only those values has null bounds.
			field_summary[i].lower_bound = Value(LogicalType::BLOB);
			field_summary[i].upper_bound = Value(LogicalType::BLOB);
			continue;
		}
		// min/max_values already in their partition result value types. We cast those to varchar to serialize them
		// again unless they are blob (binary or fixed[L]), which already hold the serialized bytes.
		auto &value_type = min_values[i].type();
		SerializeResult lower_result = SerializeResult(value_type, min_values[i]);
		SerializeResult upper_result = SerializeResult(value_type, max_values[i]);
		if (value_type.id() == LogicalTypeId::UUID) {
			// File metrics only provide unsigned extrema, so they cannot perform this compatibility check.
			// Keep UUID serialization here, after checking both orders over all partition values.
			lower_result = SerializeResult(value_type, SerializeUUIDBound(min_values[i]));
			upper_result = SerializeResult(value_type, SerializeUUIDBound(max_values[i]));
		} else {
			auto blob_bounds = value_type.id() == LogicalTypeId::BLOB;
			auto lower_input = blob_bounds ? min_values[i] : min_values[i].DefaultCastAs(LogicalType::VARCHAR);
			auto upper_input = blob_bounds ? max_values[i] : max_values[i].DefaultCastAs(LogicalType::VARCHAR);
			lower_result = IcebergValue::SerializeValue(lower_input, value_type, SerializeBound::LOWER_BOUND);
			upper_result = IcebergValue::SerializeValue(upper_input, value_type, SerializeBound::UPPER_BOUND);
		}

		if (!lower_result.HasValue() || !upper_result.HasValue()) {
			// Unlike data-file metrics, null partition bounds mean all values are null or NaN.
			// If either bound is unavailable, omit the entire optional summary list so readers
			// cannot prune a manifest containing ordinary values. Partial lists are not valid.
			has_partitions = false;
			field_summary.clear();
			return;
		}
		field_summary[i].lower_bound = lower_result.GetValue();
		field_summary[i].upper_bound = upper_result.GetValue();
	}
}

const vector<IcebergManifestListEntry> &IcebergManifestList::GetManifestFilesConst() const {
	return manifest_entries;
}

idx_t IcebergManifestList::GetManifestListEntriesCount() const {
	return manifest_entries.size();
}

vector<IcebergManifestListEntry> IcebergManifestList::TakeManifestListEntries() {
	return std::move(manifest_entries);
}

LogicalType IcebergManifestList::FieldSummaryType() {
	child_list_t<LogicalType> children;
	children.emplace_back("contains_null", LogicalType::BOOLEAN);
	children.emplace_back("contains_nan", LogicalType::BOOLEAN);
	children.emplace_back("lower_bound", LogicalType::BLOB);
	children.emplace_back("upper_bound", LogicalType::BLOB);
	auto field_summary = LogicalType::STRUCT(children);

	return LogicalType::LIST(field_summary);
}

namespace manifest_list {

namespace {

using std::optional;

struct AvroBindSchemaMetadata {
	child_list_t<Value> field_ids;
	vector<Identifier> names;
	vector<LogicalType> types;
};

using FieldSummaryListWriter = VectorWriter<VectorListType<VectorStructType<bool, bool, string_t, string_t>>>;

static Value CreateFieldID(int32_t field_id, bool nullable) {
	child_list_t<Value> fields;
	fields.emplace_back("__duckdb_field_id", Value::INTEGER(field_id));
	fields.emplace_back("__duckdb_nullable", Value::BOOLEAN(nullable));
	return Value::STRUCT(fields);
}

static void AddSimpleColumn(AvroBindSchemaMetadata &metadata, const string &name, const LogicalType &type,
                            int32_t field_id, bool nullable) {
	metadata.names.push_back(Identifier(name));
	metadata.types.push_back(type);
	metadata.field_ids.emplace_back(name, CreateFieldID(field_id, nullable));
}

template <class WRITER>
static void WriteBlobField(WRITER &writer, const Value &value) {
	if (value.IsNull()) {
		writer.WriteNull();
		return;
	}
	writer.WriteValue(value.GetValueUnsafe<string_t>());
}

static void WritePartitions(FieldSummaryListWriter &writer, const ManifestPartitions &partitions) {
	if (!partitions.has_partitions) {
		writer.WriteNull();
		return;
	}
	auto summaries = writer.WriteList(partitions.field_summary.size());
	auto it = partitions.field_summary.begin();
	for (auto &summary_writer : summaries) {
		auto &summary = *it++;
		summary_writer.WriteValue([&](auto &contains_null_writer, auto &contains_nan_writer, auto &lower_bound_writer,
		                              auto &upper_bound_writer) {
			contains_null_writer.WriteValue(summary.contains_null);
			if (summary.contains_nan) {
				contains_nan_writer.WriteValue(*summary.contains_nan);
			} else {
				contains_nan_writer.WriteNull();
			}
			WriteBlobField(lower_bound_writer, summary.lower_bound);
			WriteBlobField(upper_bound_writer, summary.upper_bound);
		});
	}
}

template <class T>
static void WriteManifestCount(VectorWriter<T> &writer, const optional<idx_t> &count, bool required, const char *name) {
	if (!count) {
		if (required) {
			throw InvalidConfigurationException("manifest_file.%s is not set", name);
		}
		writer.WriteNull();
		return;
	}
	writer.WriteValue(static_cast<T>(*count));
}

struct ManifestListVectorWriters {
	explicit ManifestListVectorWriters(DataChunk &data, idx_t row_count, bool counts_required_p)
	    : manifest_path(data.data[MANIFEST_PATH_INDEX], row_count, 0),
	      manifest_length(data.data[MANIFEST_LENGTH_INDEX], row_count, 0),
	      partition_spec_id(data.data[PARTITION_SPEC_ID_INDEX], row_count, 0),
	      added_snapshot_id(data.data[ADDED_SNAPSHOT_ID_INDEX], row_count, 0),
	      added_files_count(data.data[ADDED_FILES_COUNT_INDEX], row_count, 0),
	      existing_files_count(data.data[EXISTING_FILES_COUNT_INDEX], row_count, 0),
	      deleted_files_count(data.data[DELETED_FILES_COUNT_INDEX], row_count, 0),
	      added_rows_count(data.data[ADDED_ROWS_COUNT_INDEX], row_count, 0),
	      existing_rows_count(data.data[EXISTING_ROWS_COUNT_INDEX], row_count, 0),
	      deleted_rows_count(data.data[DELETED_ROWS_COUNT_INDEX], row_count, 0),
	      partitions(data.data[PARTITIONS_INDEX], row_count, 0), counts_required(counts_required_p) {
		if (data.ColumnCount() > CONTENT_INDEX) {
			content.emplace(data.data[CONTENT_INDEX], row_count, 0);
			sequence_number.emplace(data.data[SEQUENCE_NUMBER_INDEX], row_count, 0);
			min_sequence_number.emplace(data.data[MIN_SEQUENCE_NUMBER_INDEX], row_count, 0);
		}
		if (data.ColumnCount() > FIRST_ROW_ID_INDEX) {
			first_row_id.emplace(data.data[FIRST_ROW_ID_INDEX], row_count, 0);
		}
	}

	void WriteRow(const IcebergManifestFile &manifest, idx_t *next_row_id = nullptr) {
		manifest_path.WriteValue(string_t(manifest.manifest_path));
		manifest_length.WriteValue(manifest.manifest_length);
		partition_spec_id.WriteValue(manifest.partition_spec_id);
		added_snapshot_id.WriteValue(manifest.added_snapshot_id);
		IcebergManifestCounts empty_counts;
		auto &counts = manifest.counts ? *manifest.counts : empty_counts;
		WriteManifestCount(added_files_count, counts.added_files_count, counts_required, "added_files_count");
		WriteManifestCount(existing_files_count, counts.existing_files_count, counts_required, "existing_files_count");
		WriteManifestCount(deleted_files_count, counts.deleted_files_count, counts_required, "deleted_files_count");
		WriteManifestCount(added_rows_count, counts.added_rows_count, counts_required, "added_rows_count");
		WriteManifestCount(existing_rows_count, counts.existing_rows_count, counts_required, "existing_rows_count");
		WriteManifestCount(deleted_rows_count, counts.deleted_rows_count, counts_required, "deleted_rows_count");
		WritePartitions(partitions, manifest.partitions);

		if (content) {
			content->WriteValue(static_cast<int32_t>(manifest.content));
			sequence_number->WriteValue(manifest.sequence_number);
			if (!manifest.min_sequence_number) {
				min_sequence_number->WriteValue(int64_t(-1));
			} else {
				min_sequence_number->WriteValue(*manifest.min_sequence_number);
			}
		}

		if (!first_row_id) {
			return;
		}
		auto row_id = manifest.first_row_id;
		if (!row_id && manifest.content == IcebergManifestContentType::DATA) {
			D_ASSERT(next_row_id);
			if (!manifest.counts || !manifest.counts->added_rows_count || !manifest.counts->existing_rows_count) {
				throw InvalidConfigurationException("manifest_file row counts are not set");
			}
			row_id = static_cast<int64_t>(*next_row_id);
			*next_row_id += *manifest.counts->added_rows_count;
			*next_row_id += *manifest.counts->existing_rows_count;
		}
		if (row_id) {
			first_row_id->WriteValue(*row_id);
		} else {
			first_row_id->WriteNull();
		}
	}

private:
	static constexpr idx_t MANIFEST_PATH_INDEX = 0;
	static constexpr idx_t MANIFEST_LENGTH_INDEX = 1;
	static constexpr idx_t PARTITION_SPEC_ID_INDEX = 2;
	static constexpr idx_t ADDED_SNAPSHOT_ID_INDEX = 3;
	static constexpr idx_t ADDED_FILES_COUNT_INDEX = 4;
	static constexpr idx_t EXISTING_FILES_COUNT_INDEX = 5;
	static constexpr idx_t DELETED_FILES_COUNT_INDEX = 6;
	static constexpr idx_t ADDED_ROWS_COUNT_INDEX = 7;
	static constexpr idx_t EXISTING_ROWS_COUNT_INDEX = 8;
	static constexpr idx_t DELETED_ROWS_COUNT_INDEX = 9;
	static constexpr idx_t PARTITIONS_INDEX = 10;
	static constexpr idx_t CONTENT_INDEX = 11;
	static constexpr idx_t SEQUENCE_NUMBER_INDEX = 12;
	static constexpr idx_t MIN_SEQUENCE_NUMBER_INDEX = 13;
	static constexpr idx_t FIRST_ROW_ID_INDEX = 14;

	VectorWriter<string_t> manifest_path;
	VectorWriter<int64_t> manifest_length;
	VectorWriter<int32_t> partition_spec_id;
	VectorWriter<int64_t> added_snapshot_id;
	VectorWriter<int32_t> added_files_count;
	VectorWriter<int32_t> existing_files_count;
	VectorWriter<int32_t> deleted_files_count;
	VectorWriter<int64_t> added_rows_count;
	VectorWriter<int64_t> existing_rows_count;
	VectorWriter<int64_t> deleted_rows_count;
	FieldSummaryListWriter partitions;
	optional<VectorWriter<int32_t>> content;
	optional<VectorWriter<int64_t>> sequence_number;
	optional<VectorWriter<int64_t>> min_sequence_number;
	optional<VectorWriter<int64_t>> first_row_id;
	bool counts_required;
};

} // namespace

static Value FieldSummaryFieldIds() {
	child_list_t<Value> children;
	children.emplace_back("contains_null", CreateFieldID(FIELD_SUMMARY_CONTAINS_NULL, false));
	children.emplace_back("contains_nan", CreateFieldID(FIELD_SUMMARY_CONTAINS_NAN, true));
	children.emplace_back("lower_bound", CreateFieldID(FIELD_SUMMARY_LOWER_BOUND, true));
	children.emplace_back("upper_bound", CreateFieldID(FIELD_SUMMARY_UPPER_BOUND, true));
	children.emplace_back("__duckdb_field_id", Value::INTEGER(PARTITIONS_ELEMENT));
	children.emplace_back("__duckdb_nullable", Value::BOOLEAN(false));
	auto field_summary = Value::STRUCT(children);

	child_list_t<Value> list_children;
	list_children.emplace_back("list", field_summary);
	list_children.emplace_back("__duckdb_field_id", Value::INTEGER(PARTITIONS));
	return Value::STRUCT(list_children);
}

void WriteToFile(const IcebergTableMetadata &table_metadata, const IcebergManifestList &manifest_list,
                 CopyFunction &copy, DatabaseInstance &db, ClientContext &context) {
	auto &allocator = db.GetBufferManager().GetBufferAllocator();

	//! Create the types for the DataChunk

	AvroBindSchemaMetadata metadata;

	// manifest_path: string - 500
	AddSimpleColumn(metadata, "manifest_path", LogicalType::VARCHAR, MANIFEST_PATH, false);

	// manifest_length: long - 501
	AddSimpleColumn(metadata, "manifest_length", LogicalType::BIGINT, MANIFEST_LENGTH, false);

	// partition_spec_id: long - 502
	AddSimpleColumn(metadata, "partition_spec_id", LogicalType::INTEGER, PARTITION_SPEC_ID, false);

	// added_snapshot_id: long - 503
	AddSimpleColumn(metadata, "added_snapshot_id", LogicalType::BIGINT, ADDED_SNAPSHOT_ID, false);

	const bool counts_nullable = table_metadata.iceberg_version == 1;

	// added_files_count: int - 504
	AddSimpleColumn(metadata, "added_files_count", LogicalType::INTEGER, ADDED_FILES_COUNT, counts_nullable);

	// existing_files_count: int - 505
	AddSimpleColumn(metadata, "existing_files_count", LogicalType::INTEGER, EXISTING_FILES_COUNT, counts_nullable);

	// deleted_files_count: int - 506
	AddSimpleColumn(metadata, "deleted_files_count", LogicalType::INTEGER, DELETED_FILES_COUNT, counts_nullable);

	// added_rows_count: long - 512
	AddSimpleColumn(metadata, "added_rows_count", LogicalType::BIGINT, ADDED_ROWS_COUNT, counts_nullable);

	// existing_rows_count: long - 513
	AddSimpleColumn(metadata, "existing_rows_count", LogicalType::BIGINT, EXISTING_ROWS_COUNT, counts_nullable);

	// deleted_rows_count: long - 514
	AddSimpleColumn(metadata, "deleted_rows_count", LogicalType::BIGINT, DELETED_ROWS_COUNT, counts_nullable);

	// partitions: list<508: field_summary> - 507
	metadata.names.push_back("partitions");
	metadata.types.push_back(IcebergManifestList::FieldSummaryType());
	metadata.field_ids.emplace_back("partitions", FieldSummaryFieldIds());

	if (table_metadata.iceberg_version >= 2) {
		// content: int - 517
		AddSimpleColumn(metadata, "content", LogicalType::INTEGER, CONTENT, false);

		// sequence_number: long - 515
		AddSimpleColumn(metadata, "sequence_number", LogicalType::BIGINT, SEQUENCE_NUMBER, false);

		// min_sequence_number: long - 516
		AddSimpleColumn(metadata, "min_sequence_number", LogicalType::BIGINT, MIN_SEQUENCE_NUMBER, false);
	}

	if (table_metadata.iceberg_version >= 3) {
		//! first_row_id: long - 520
		AddSimpleColumn(metadata, "first_row_id", LogicalType::BIGINT, FIRST_ROW_ID, true);
	}

	//! Populate the DataChunk with the manifests
	auto &manifest_files = manifest_list.GetManifestFilesConst();
	DataChunk data;
	data.Initialize(allocator, metadata.types, STANDARD_VECTOR_SIZE);

	idx_t next_row_id;
	if (table_metadata.next_row_id) {
		next_row_id = *table_metadata.next_row_id;
	} else {
		next_row_id = 0;
	}

	CopyInfo copy_info;
	copy_info.is_from = false;
	copy_info.options["root_name"].push_back(Value("manifest_file"));
	copy_info.options["field_ids"].push_back(Value::STRUCT(metadata.field_ids));
	copy_info.options["SANITIZE_FIELD_NAMES"].push_back(Value::BOOLEAN(true));

	//! write.manifest.compression-codec: let the Avro COPY writer emit the codec natively.
	//! "null" is the COPY default (uncompressed), so only set the option for a compressing codec.
	auto avro_codec =
	    iceberg_avro_codec::ResolveAvroCodec(table_metadata.GetTableProperty("write.manifest.compression-codec"));
	if (!StringUtil::CIEquals(avro_codec, "null")) {
		copy_info.options["codec"].push_back(Value(avro_codec));
	}

	CopyFunctionBindInput input(copy_info, copy.function_info);
	input.file_extension = "avro";

	ThreadContext thread_context(context);
	ExecutionContext execution_context(context, thread_context, nullptr);
	auto bind_data = copy.copy_to_bind(context, input, metadata.names, metadata.types);

	auto global_state = copy.copy_to_initialize_global(context, *bind_data, manifest_list.GetPath());
	auto local_state = copy.copy_to_initialize_local(execution_context, *bind_data);

	for (idx_t offset = 0; offset < manifest_files.size(); offset += STANDARD_VECTOR_SIZE) {
		const auto chunk_count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, manifest_files.size() - offset);
		if (offset > 0) {
			data.Reset();
		}

		ManifestListVectorWriters writers(data, chunk_count, table_metadata.iceberg_version >= 2);
		for (idx_t i = 0; i < chunk_count; i++) {
			const auto &manifest_entry = manifest_files[offset + i];
			const auto &manifest = manifest_entry.GetFile();
			writers.WriteRow(manifest, table_metadata.iceberg_version >= 3 ? &next_row_id : nullptr);
		}

		data.SetChildCardinality(chunk_count);
		copy.copy_to_sink(execution_context, *bind_data, *global_state, *local_state, data);
	}
	copy.copy_to_combine(execution_context, *bind_data, *global_state, *local_state);
	copy.copy_to_finalize(context, *bind_data, *global_state);
}

} // namespace manifest_list

Value IcebergManifestList::FieldSummaryFieldIds() {
	return manifest_list::FieldSummaryFieldIds();
}

void IcebergManifestList::LoadManifestFiles(const IcebergSnapshotScanInfo &snapshot_info,
                                            const IcebergTableMetadata &metadata, ClientContext &context,
                                            vector<IcebergManifestListEntry> &result, IcebergFileSecret file_secret) {
	auto &snapshot = *snapshot_info.snapshot;
	if (snapshot.root_manifest) {
		throw NotImplementedException("Avro manifest-list inspection is not supported for a Parquet root manifest");
	}
	if (!snapshot.manifests.empty()) {
		result.reserve(result.size() + snapshot.manifests.size());
		for (auto &manifest_path : snapshot.manifests) {
			IcebergManifest manifest_file(metadata.default_spec_id, IcebergManifestContentType::DATA, 0);
			manifest_file.min_sequence_number = 0;
			result.emplace_back(IcebergManifestFile(manifest_path, 0, snapshot.snapshot_id, std::move(manifest_file)));
		}
		return;
	}
	if (snapshot.manifest_list.empty()) {
		throw InvalidConfigurationException("Snapshot must contain either 'manifest-list' or 'manifests'");
	}

	auto scan =
	    AvroScan::ScanManifestList(snapshot_info, metadata, context, snapshot.manifest_list, result, file_secret);
	auto manifest_list_reader = make_uniq<manifest_list::ManifestListReader>(*scan);
	while (!manifest_list_reader->Finished()) {
		manifest_list_reader->Read();
	}
}

unique_ptr<IcebergManifestList> IcebergManifestList::Load(const string &iceberg_path,
                                                          const IcebergTableMetadata &metadata,
                                                          const IcebergSnapshotScanInfo &snapshot_info,
                                                          ClientContext &context, const IcebergOptions &options,
                                                          IcebergFileSecret file_secret) {
	auto &snapshot = *snapshot_info.snapshot;
	if (snapshot.root_manifest) {
		throw NotImplementedException("Avro manifest-list inspection is not supported for a Parquet root manifest");
	}
	if (!snapshot.sequence_number) {
		throw InvalidConfigurationException("snapshot.sequence_number is not set");
	}
	auto ret = make_uniq<IcebergManifestList>(snapshot.manifest_list);

	auto &fs = FileSystem::GetFileSystem(context);
	if (!snapshot.manifests.empty()) {
		LoadManifestFiles(snapshot_info, metadata, context, ret->manifest_entries, file_secret);
	} else {
		auto manifest_list_full_path = options.allow_moved_paths
		                                   ? IcebergUtils::GetFullPath(iceberg_path, snapshot.manifest_list, fs)
		                                   : snapshot.manifest_list;
		auto scan = AvroScan::ScanManifestList(snapshot_info, metadata, context, manifest_list_full_path,
		                                       ret->manifest_entries, file_secret);
		auto manifest_list_reader = make_uniq<manifest_list::ManifestListReader>(*scan);
		while (!manifest_list_reader->Finished()) {
			manifest_list_reader->Read();
		}
	}

	if (ret->manifest_entries.empty()) {
		return ret;
	}

	//! Read all manifest files, producing 'manifest_entry' items
	auto manifest_scan = AvroScan::ScanManifest(snapshot_info, ret->manifest_entries, options, fs, iceberg_path,
	                                            metadata, context, nullptr, {}, file_secret);
	auto manifest_file_reader = make_uniq<manifest_file::ManifestReader>(*manifest_scan);

	while (!manifest_file_reader->Finished()) {
		manifest_file_reader->Read();
	}
	manifest_scan->Complete();
	return ret;
}

} // namespace duckdb
