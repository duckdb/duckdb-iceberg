#include "core/metadata/iceberg_table_metadata.hpp"
#include "storage/metadata/iceberg_schema_json.hpp"
#include "common/iceberg_location.hpp"
#include "rest_catalog/objects/list.hpp"
#include "duckdb/common/operator/cast_operators.hpp"

namespace duckdb {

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

JSONMutableValue IcebergTableMetadata::SchemasToJSON(JSONWriter &writer) const {
	auto schemas_array = writer.CreateArray();
	schemas.ForEachSchema([&](const IcebergTableSchema &schema) {
		auto schema_obj = writer.CreateObject();
		IcebergSchemaJSON::PopulateSchema(writer, schema_obj, schema);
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
		IcebergSchemaJSON::PopulateSchema(writer, schema_obj, GetSchemaFromId(current_schema_id));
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

IcebergPartitionSpecField IcebergPartitionSpecField::ParseFromJson(const rest_api_objects::PartitionField &field,
                                                                   optional_idx assigned_field_id) {
	IcebergPartitionSpecField result;

	result.name = field.name;
	result.transform = field.transform.value;
	if (field.source_id <= 0) {
		throw InvalidConfigurationException("Invalid source id %d for partition field '%s'", field.source_id,
		                                    field.name);
	}
	result.source_id = field.source_id;
	if (assigned_field_id.IsValid()) {
		result.partition_field_id = assigned_field_id.GetIndex();
	} else {
		if (!field.field_id) {
			throw InvalidConfigurationException("Partition field '%s' is missing 'field-id'", field.name);
		}
		if (*field.field_id <= 0) {
			throw InvalidConfigurationException("Invalid partition field id %d for '%s'", *field.field_id, field.name);
		}
		result.partition_field_id = *field.field_id;
	}
	return result;
}

IcebergPartitionSpec IcebergPartitionSpec::ParseFromJson(const rest_api_objects::PartitionSpec &partition_spec,
                                                         int32_t iceberg_version) {
	if (!partition_spec.spec_id || *partition_spec.spec_id < 0) {
		throw InvalidConfigurationException("Iceberg partition spec must have a non-negative 'spec-id'");
	}
	return FromFields(partition_spec.fields, *partition_spec.spec_id, iceberg_version);
}

IcebergPartitionSpec IcebergPartitionSpec::FromFields(const vector<rest_api_objects::PartitionField> &fields,
                                                      int32_t spec_id, int32_t iceberg_version) {
	IcebergPartitionSpec result(spec_id);
	idx_t missing_field_ids = 0;
	for (auto &field : fields) {
		if (!field.field_id) {
			missing_field_ids++;
		}
	}
	//! v1 partition field ids are optional and default to 1000 + position in the spec
	bool assign_field_ids = iceberg_version == 1 && missing_field_ids > 0;
	if (assign_field_ids && missing_field_ids != fields.size()) {
		// ids assigned by position could collide with the ones that are set
		throw InvalidConfigurationException(
		    "Cannot parse partition spec %d with missing field IDs: %d missing of %d fields", result.spec_id,
		    missing_field_ids, fields.size());
	}
	unordered_set<idx_t> field_ids;
	for (idx_t i = 0; i < fields.size(); i++) {
		optional_idx assigned_field_id;
		if (assign_field_ids) {
			assigned_field_id = 1000 + i;
		}
		auto field = IcebergPartitionSpecField::ParseFromJson(fields[i], assigned_field_id);
		if (!field_ids.insert(field.partition_field_id).second) {
			throw InvalidConfigurationException("Duplicate partition field id %d in spec %d", field.partition_field_id,
			                                    spec_id);
		}
		result.fields.push_back(std::move(field));
	}
	return result;
}

JSONMutableValue IcebergPartitionSpec::FieldsToJSON(JSONWriter &writer) const {
	auto fields_array = writer.CreateArray();
	for (auto &field : fields) {
		auto field_obj = writer.CreateObject();
		fields_array.Append(field_obj);
		field_obj.AddString("name", field.GetPartitionSpecFieldName());
		field_obj.AddString("transform", field.transform.RawType());
		field_obj.Add("source-id", writer.CreateUnsignedInteger(field.source_id));
		field_obj.Add("field-id", writer.CreateUnsignedInteger(field.partition_field_id));
	}
	return fields_array;
}

string IcebergPartitionSpec::FieldsToJSONString() const {
	JSONWriter writer;
	writer.SetRoot(FieldsToJSON(writer));
	return writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);
}

JSONMutableValue IcebergPartitionSpec::ToJSON(JSONWriter &writer) const {
	auto partition_obj = writer.CreateObject();
	partition_obj.Add("spec-id", writer.CreateSignedInteger(spec_id));
	partition_obj.Add("fields", FieldsToJSON(writer));
	return partition_obj;
}

IcebergSortOrderField IcebergSortOrderField::ParseFromJson(const rest_api_objects::SortField &field) {
	IcebergSortOrderField result;
	if (field.source_id <= 0) {
		throw InvalidConfigurationException("Invalid source id %d in Iceberg sort order", field.source_id);
	}
	result.source_id = field.source_id;
	result.transform = field.transform.value;
	result.direction = field.direction.value;
	result.null_order = field.null_order.value;
	return result;
}

IcebergSortOrder IcebergSortOrder::ParseFromJson(const rest_api_objects::SortOrder &sort_order_spec) {
	if (sort_order_spec.order_id < 0) {
		throw InvalidConfigurationException("Iceberg sort order must have a non-negative 'order-id'");
	}
	IcebergSortOrder result(sort_order_spec.order_id);
	for (auto &field : sort_order_spec.fields) {
		result.fields.push_back(IcebergSortOrderField::ParseFromJson(field));
	}

	return result;
}

JSONMutableValue IcebergSortOrderField::ToJSON(JSONWriter &writer) const {
	auto res = writer.CreateObject();
	res.AddString("transform", transform.RawType());
	//! FIXME: 'source-ids' (array) if >= V3
	res.Add("source-id", writer.CreateSignedInteger(source_id));
	res.AddString("direction", direction);
	res.AddString("null-order", null_order);
	return res;
}

JSONMutableValue IcebergSortOrder::ToJSON(JSONWriter &writer) const {
	auto res = writer.CreateObject();
	res.Add("order-id", writer.CreateSignedInteger(sort_order_id));
	auto fields_arr = writer.CreateArray();
	for (auto &field : fields) {
		fields_arr.Append(field.ToJSON(writer));
	}
	res.Add("fields", fields_arr);
	return res;
}

static string OperationTypeToString(IcebergSnapshotOperationType type) {
	switch (type) {
	case IcebergSnapshotOperationType::APPEND:
		return "append";
	case IcebergSnapshotOperationType::REPLACE:
		return "replace";
	case IcebergSnapshotOperationType::OVERWRITE:
		return "overwrite";
	case IcebergSnapshotOperationType::DELETE:
		return "delete";
	default:
		throw InvalidConfigurationException("Operation type not implemented: %d", static_cast<uint8_t>(type));
	}
}

rest_api_objects::Snapshot IcebergSnapshot::ToMetadataObject() const {
	rest_api_objects::Snapshot res;

	res.snapshot_id = snapshot_id;
	res.timestamp_ms = timestamp_ms.value;
	if (root_manifest) {
		res.root_manifest = root_manifest->location;
		res.root_size_in_bytes = root_manifest->size_in_bytes;
		res.key_id = root_manifest->key_id;
	} else if (!manifest_list.empty()) {
		res.manifest_list = manifest_list;
	} else if (!manifests.empty()) {
		res.manifests = manifests;
	} else {
		throw InvalidConfigurationException("Snapshot must contain 'root-manifest', 'manifest-list' or 'manifests'");
	}

	res.summary.operation = OperationTypeToString(operation);
	// Keep the summary as committed (it may hold properties of other engines), unless there is none yet
	res.summary.additional_properties = summary.empty() ? metrics.ToString() : summary;

	if (parent_snapshot_id) {
		res.parent_snapshot_id = *parent_snapshot_id;
	}

	if (added_rows) {
		res.added_rows = *added_rows;
	}

	res.sequence_number = sequence_number;

	res.schema_id = schema_id;

	// Snapshots committed before a table was upgraded to v3 have no first-row-id
	if (first_row_id) {
		res.first_row_id = *first_row_id;
	}

	return res;
}

rest_api_objects::Snapshot IcebergSnapshot::ToRESTObject(const IcebergTableMetadata &table_metadata) const {
	auto res = ToMetadataObject();
	res.summary.additional_properties = metrics.ToString();
	if (!first_row_id && table_metadata.iceberg_version >= 3) {
		throw InvalidConfigurationException("first-row-id required for V3 tables!");
	}
	return res;
}

IcebergSnapshot IcebergSnapshot::ParseSnapshot(const rest_api_objects::Snapshot &snapshot,
                                               IcebergTableMetadata &metadata) {
	//! The schema-id is optional, so it stays unset if the snapshot doesn't record it
	IcebergSnapshot ret(snapshot.schema_id, snapshot.snapshot_id);
	if (metadata.iceberg_version == 1) {
		//! SPEC: Snapshot field sequence-number must default to 0
		ret.sequence_number = 0;
	} else if (metadata.iceberg_version >= 2) {
		if (!snapshot.sequence_number || *snapshot.sequence_number < 0) {
			throw InvalidConfigurationException("Snapshot %d must have a non-negative 'sequence-number'",
			                                    snapshot.snapshot_id);
		}
		ret.sequence_number = *snapshot.sequence_number;
	}
	if (snapshot.schema_id && *snapshot.schema_id < 0) {
		throw InvalidConfigurationException("Snapshot %d has an invalid 'schema-id': %d", snapshot.snapshot_id,
		                                    *snapshot.schema_id);
	}

	ret.timestamp_ms = timestamp_ms_t(snapshot.timestamp_ms);
	if (snapshot.root_manifest) {
		if (metadata.iceberg_version < 4 || snapshot.manifests || snapshot.manifest_list ||
		    snapshot.root_manifest->empty() || snapshot.root_size_in_bytes.value_or(0) < 0) {
			throw InvalidConfigurationException("Invalid root-manifest reference in snapshot %lld",
			                                    snapshot.snapshot_id);
		}
		ret.root_manifest =
		    IcebergRootManifestRef {*snapshot.root_manifest, snapshot.root_size_in_bytes, snapshot.key_id};
	} else if (snapshot.root_size_in_bytes) {
		throw InvalidConfigurationException("Snapshot %lld has root-size-in-bytes without root-manifest",
		                                    snapshot.snapshot_id);
	} else if (snapshot.manifest_list) {
		ret.manifest_list = *snapshot.manifest_list;
	} else if (snapshot.manifests) {
		ret.manifests = *snapshot.manifests;
	} else if (metadata.iceberg_version < 4) {
		throw InvalidConfigurationException("Snapshot must contain either 'manifest-list' or 'manifests'");
	} else {
		throw InvalidConfigurationException("Snapshot must contain 'root-manifest', 'manifest-list' or 'manifests'");
	}
	ret.metrics = IcebergSnapshotMetrics(snapshot.summary.additional_properties);
	ret.summary = snapshot.summary.additional_properties;

	if (snapshot.parent_snapshot_id) {
		ret.parent_snapshot_id = *snapshot.parent_snapshot_id;
	}

	auto &op = snapshot.summary.operation;
	if (op == "append") {
		ret.operation = IcebergSnapshotOperationType::APPEND;
	} else if (op == "replace") {
		ret.operation = IcebergSnapshotOperationType::REPLACE;
	} else if (op == "overwrite") {
		ret.operation = IcebergSnapshotOperationType::OVERWRITE;
	} else if (op == "delete") {
		ret.operation = IcebergSnapshotOperationType::DELETE;
	} else {
		throw InvalidConfigurationException("Unknown snapshot operation type: '%s'", op);
	}

	if (snapshot.first_row_id) {
		ret.first_row_id = *snapshot.first_row_id;
	}

	if (snapshot.added_rows) {
		ret.added_rows = *snapshot.added_rows;
	}
	return ret;
}

} // namespace duckdb
