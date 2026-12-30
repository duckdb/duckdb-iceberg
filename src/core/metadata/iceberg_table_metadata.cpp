#include "core/metadata/iceberg_table_metadata.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/operator/cast_operators.hpp"

#include "core/metadata/snapshot/iceberg_snapshot.hpp"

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

IcebergTableMetadata::IcebergTableMetadata(IcebergTableMetadataSchemas schemas) : schemas(std::move(schemas)) {
}

void IcebergTableMetadata::RequireWritableVersion(int32_t max_version) const {
	if (iceberg_version > max_version) {
		throw NotImplementedException("This operation is not supported for Iceberg format-version %d tables",
		                              iceberg_version);
	}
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

idx_t IcebergTableMetadata::GetDeleteTargetFileSize() const {
	auto entry = table_properties.find(WRITE_DELETE_TARGET_FILE_SIZE_BYTES);
	if (entry == table_properties.end()) {
		return 64ULL * 1024 * 1024;
	}
	int64_t size;
	if (!TryCast::Operation<string_t, int64_t>(string_t(entry->second), size, true) || size <= 0) {
		throw InvalidInputException("Iceberg: '%s' must be a positive integer number of bytes, got '%s'",
		                            WRITE_DELETE_TARGET_FILE_SIZE_BYTES, entry->second);
	}
	return static_cast<idx_t>(size);
}

IcebergDeleteGranularity IcebergTableMetadata::GetDeleteGranularity() const {
	constexpr const char *PROPERTY = "write.delete.granularity";
	auto entry = table_properties.find(PROPERTY);
	if (entry == table_properties.end()) {
		return IcebergDeleteGranularity::FILE;
	}
	if (StringUtil::CIEquals(entry->second, "file")) {
		return IcebergDeleteGranularity::FILE;
	}
	if (StringUtil::CIEquals(entry->second, "partition")) {
		return IcebergDeleteGranularity::PARTITION;
	}
	throw InvalidInputException("Iceberg: '%s' must be 'file' or 'partition', got '%s'", PROPERTY, entry->second);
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

optional_ptr<const LogicalType>
IcebergTableMetadataSchemas::GetPartitionSourceType(ClientContext &context, int32_t field_id,
                                                    const IcebergTableSchema &schema) const {
	auto column = schema.TryGetColumnByFieldId(field_id);
	if (column) {
		return column->type;
	}
	// A dropped source can have several historical types. Iceberg promotions widen types, so use
	// the widest historical version to read partitions from all schemas without narrowing values.
	optional_ptr<const LogicalType> source_type;
	ForEachSchema([&](const IcebergTableSchema &historical_schema) {
		auto historical_column = historical_schema.TryGetColumnByFieldId(field_id);
		if (!historical_column) {
			return;
		}
		auto &historical_type = historical_column->type;
		if (!source_type) {
			source_type = historical_type;
			return;
		}
		LogicalType widest_type;
		if (LogicalType::TryGetMaxLogicalTypeUnchecked(context, *source_type, historical_type, widest_type) &&
		    widest_type == historical_type) {
			source_type = historical_type;
		}
	});
	return source_type;
}

} // namespace duckdb
