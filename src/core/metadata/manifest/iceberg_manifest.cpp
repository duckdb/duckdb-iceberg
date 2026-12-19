#include "core/metadata/manifest/iceberg_manifest.hpp"

#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/partition/iceberg_partition_constants.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"

namespace duckdb {

string IcebergManifestEntryContentTypeToString(IcebergManifestEntryContentType type) {
	switch (type) {
	case IcebergManifestEntryContentType::DATA:
		return "DATA";
	case IcebergManifestEntryContentType::POSITION_DELETES:
		return "POSITION_DELETES";
	case IcebergManifestEntryContentType::EQUALITY_DELETES:
		return "EQUALITY_DELETES";
	default:
		throw InvalidConfigurationException("Invalid Manifest Entry Content Type");
	}
}

string IcebergManifestEntryStatusTypeToString(IcebergManifestEntryStatusType type) {
	switch (type) {
	case IcebergManifestEntryStatusType::EXISTING:
		return "EXISTING";
	case IcebergManifestEntryStatusType::ADDED:
		return "ADDED";
	case IcebergManifestEntryStatusType::DELETED:
		return "DELETED";
	default:
		throw InvalidConfigurationException("Invalid matifest entry type");
	}
}

static optional<LogicalType> GetPartitionSourceType(ClientContext &context, const IcebergPartitionSpecField &field,
                                                    const IcebergTableSchema &schema,
                                                    const IcebergTableMetadata &metadata) {
	auto source_type = IcebergPartitionConstants::GetType(context, field.source_id, schema, metadata.GetSchemas());
	if (source_type) {
		return *source_type;
	}
	// Iceberg allows int for a void field whose source is absent from every retained schema.
	if (field.transform.Type() == IcebergTransformType::VOID_TRANSFORM) {
		return LogicalType(LogicalType::INTEGER);
	}
	return std::nullopt;
}

map<idx_t, LogicalType> IcebergDataFile::GetFieldIdToTypeMapping(ClientContext &context,
                                                                 const IcebergSnapshotScanInfo &snapshot_info,
                                                                 const IcebergTableMetadata &metadata,
                                                                 const IcebergPartitionSpec &spec) {
	auto &schema = metadata.GetSchemaFromId(snapshot_info.schema_id);

	map<idx_t, LogicalType> partition_field_id_to_type;
	for (auto &field : spec.GetFields()) {
		auto type = GetPartitionSourceType(context, field, schema, metadata);
		if (type) {
			partition_field_id_to_type.emplace(field.partition_field_id, field.transform.GetBoundsType(*type));
		}
	}
	return partition_field_id_to_type;
}

LogicalType IcebergDataFile::PartitionStructType(const map<idx_t, LogicalType> &partition_field_id_to_type) {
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

const vector<IcebergExtendedPartitionInfo>
IcebergDataFile::GetExtendedPartitionInfo(ClientContext &context, const IcebergTableMetadata &metadata,
                                          const IcebergTableSchema &target_schema,
                                          const IcebergPartitionSpec &spec) const {
	// The manifest's spec defines the tuple. In v1 an evolved field can retain its ID and become void.
	vector<IcebergExtendedPartitionInfo> ret;
	ret.reserve(spec.fields.size());
	unordered_map<uint64_t, idx_t> position_by_field_id;
	for (auto &field : spec.fields) {
		auto source_type = GetPartitionSourceType(context, field, target_schema, metadata);
		if (!source_type) {
			throw InvalidConfigurationException(
			    "Partition %s with field_id %llu in data_file %s with source_id %llu not found in any table schema",
			    field.GetPartitionSpecFieldName(), field.partition_field_id, file_path, field.source_id);
		}
		position_by_field_id.emplace(field.partition_field_id, ret.size());
		IcebergExtendedPartitionInfo extended;
		extended.name = field.GetPartitionSpecFieldName();
		extended.field_id = field.partition_field_id;
		extended.source_id = field.source_id;
		extended.transform = field.transform;
		extended.source_type = *source_type;
		ret.push_back(std::move(extended));
	}
	for (auto &info : partition_info) {
		auto it = position_by_field_id.find(info.field_id);
		if (it == position_by_field_id.end()) {
			throw InvalidConfigurationException("Partition field_id %llu not found in partition spec %d", info.field_id,
			                                    spec.spec_id);
		}
		ret[it->second].value = info.value;
	}
	return ret;
}

void IcebergDataFile::SetFirstRowId(optional<int64_t> value) {
	first_row_id = value;
}

bool IcebergDataFile::HasFirstRowId() const {
	return !!first_row_id;
}

int64_t IcebergDataFile::GetFirstRowId() const {
	D_ASSERT(HasFirstRowId());
	return *first_row_id;
}

optional_ptr<const string> IcebergDataFile::SingleReferencedDataFile() const {
	if (referenced_data_file) {
		return &*referenced_data_file;
	}
	if (content != IcebergManifestEntryContentType::POSITION_DELETES) {
		return nullptr;
	}
	//! SPEC: Lower bounds must be less than or equal to all non-null and non-NaN values and upper bounds must be
	//! greater than or equal to all non-null and non-NaN values.
	//! Equal 'file_path' bounds therefore mean that every row of this delete file refers to that one data file.
	//! Writers may leave 'referenced_data_file' unset and record only these bounds (Spark does), and Iceberg Java
	//! reads them the same way (ContentFileUtil.referencedDataFile). Missing or unequal bounds prove nothing.
	//! This relies on the bounds being valid: if a writer truncates both to the same prefix, no data file path
	//! equals it and the deletes in the file are not applied.
	auto lower = lower_bounds.find(MultiFileReader::DELETE_FILE_PATH_FIELD_ID);
	auto upper = upper_bounds.find(MultiFileReader::DELETE_FILE_PATH_FIELD_ID);
	if (lower == lower_bounds.end() || upper == upper_bounds.end()) {
		return nullptr;
	}
	if (lower->second.IsNull() || upper->second.IsNull()) {
		return nullptr;
	}
	auto &path = StringValue::Get(lower->second);
	if (path != StringValue::Get(upper->second)) {
		return nullptr;
	}
	return &path;
}

bool IcebergDataFile::IsDeletionVector() const {
	if (!referenced_data_file) {
		return false;
	}
	if (!content_offset) {
		return false;
	}
	if (!content_size_in_bytes) {
		return false;
	}
	return true;
}

int64_t IcebergDataFile::GetContentSizeInBytes() const {
	if (IsDeletionVector()) {
		return *content_size_in_bytes;
	}
	return file_size_in_bytes;
}

LogicalType IcebergDataFile::GetType(const IcebergTableMetadata &metadata, const LogicalType &partition_type) {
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

void IcebergManifestEntry::SetSequenceNumber(optional<sequence_number_t> value) {
	sequence_number = value;
}

void IcebergManifestEntry::SetFileSequenceNumber(optional<sequence_number_t> value) {
	file_sequence_number = value;
}

optional<sequence_number_t> IcebergManifestEntry::ExplicitSequenceNumber() const {
	return sequence_number;
}

optional<sequence_number_t> IcebergManifestEntry::ExplicitFileSequenceNumber() const {
	return file_sequence_number;
}

static optional<sequence_number_t> InheritSequenceNumber(const optional<sequence_number_t> &explicit_value,
                                                         IcebergManifestEntryStatusType status,
                                                         const IcebergManifest &manifest_file) {
	if (explicit_value) {
		return explicit_value;
	}
	// Only ADDED entries inherit the manifest's sequence number when theirs is NULL
	if (status == IcebergManifestEntryStatusType::ADDED) {
		return manifest_file.sequence_number;
	}
	return nullopt;
}

optional<sequence_number_t> IcebergManifestEntry::TryGetSequenceNumber(const IcebergManifest &manifest_file) const {
	return InheritSequenceNumber(sequence_number, status, manifest_file);
}

optional<sequence_number_t> IcebergManifestEntry::TryGetFileSequenceNumber(const IcebergManifest &manifest_file) const {
	return InheritSequenceNumber(file_sequence_number, status, manifest_file);
}

sequence_number_t RequireDataSequenceNumber(optional<sequence_number_t> sequence_number) {
	if (!sequence_number) {
		throw InvalidConfigurationException(
		    "'manifest_entry.sequence_number' is only allowed to be NULL for ADDED entries");
	}
	return *sequence_number;
}

sequence_number_t IcebergManifestEntry::GetSequenceNumber(const IcebergManifest &manifest_file) const {
	return RequireDataSequenceNumber(TryGetSequenceNumber(manifest_file));
}

sequence_number_t IcebergManifestEntry::GetFileSequenceNumber(const IcebergManifest &manifest_file) const {
	auto result = TryGetFileSequenceNumber(manifest_file);
	if (!result) {
		throw InvalidConfigurationException(
		    "'manifest_entry.file_sequence_number' is only allowed to be NULL for ADDED entries");
	}
	return *result;
}

void IcebergManifestEntry::SetSnapshotId(optional<int64_t> value) {
	snapshot_id = value;
}

bool IcebergManifestEntry::HasSnapshotId() const {
	return !!snapshot_id;
}

int64_t IcebergManifestEntry::GetSnapshotId() const {
	D_ASSERT(HasSnapshotId());
	return *snapshot_id;
}

int64_t IcebergManifestEntry::GetSnapshotId(const IcebergManifestFile &manifest_file) const {
	if (snapshot_id) {
		return *snapshot_id;
	}
	return manifest_file.added_snapshot_id;
}

} // namespace duckdb
