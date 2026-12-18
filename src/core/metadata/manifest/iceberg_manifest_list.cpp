#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/manifest/iceberg_pending_manifest.hpp"
#include "core/metadata/manifest/iceberg_root_manifest.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/operator/add.hpp"

#include "core/metadata/partition/iceberg_partition_spec.hpp"
#include "core/expression/iceberg_value.hpp"
#include "core/expression/iceberg_transform.hpp"
#include "planning/metadata_io/avro/avro_scan.hpp"
#include "common/iceberg_utils.hpp"
#include "planning/metadata_io/manifest/iceberg_manifest_reader.hpp"
#include "planning/metadata_io/manifest_list/iceberg_manifest_list_reader.hpp"
#include "catalog/rest/api/catalog_utils.hpp"
#include "duckdb/common/json_document.hpp"
#include "rest_catalog/objects/json_utils.hpp"

#include <cmath>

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

void IcebergManifestList::LoadManifestFiles(const IcebergSnapshotScanInfo &snapshot_info,
                                            const IcebergTableMetadata &metadata, ClientContext &context,
                                            vector<IcebergManifestListEntry> &result, IcebergFileSecret file_secret,
                                            optional_ptr<const string> moved_table_location) {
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

	auto path = moved_table_location ? IcebergUtils::GetFullPath(*moved_table_location, snapshot.manifest_list,
	                                                             FileSystem::GetFileSystem(context))
	                                 : snapshot.manifest_list;
	auto scan = AvroScan::ScanManifestList(snapshot_info, metadata, context, path, result, file_secret);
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
	LoadManifestFiles(snapshot_info, metadata, context, ret->manifest_entries, file_secret,
	                  options.allow_moved_paths ? &iceberg_path : nullptr);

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
