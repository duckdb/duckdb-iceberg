#include "tracked_file_decoder.hpp"

#include "storage/metadata/mumbling_bitmap.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"

namespace duckdb {

TrackedFileSchema::TrackedFileSchema(const vector<MultiFileColumnDefinition> &columns) {
	for (auto &column : columns) {
		Add(column);
	}
}

void TrackedFileSchema::Add(const MultiFileColumnDefinition &column) {
	if (!column.identifier.IsNull() && !indexes.emplace(column.GetIdentifierFieldId(), children.size()).second) {
		throw InvalidInputException("Duplicate field ID %d in Parquet manifest", column.GetIdentifierFieldId());
	}
	if (column.type.id() == LogicalTypeId::STRUCT || column.type.id() == LogicalTypeId::LIST) {
		children.emplace_back(column.children);
	} else {
		children.emplace_back();
	}
}

namespace {

using namespace tracked_file;

// A struct and its physical schema. All accesses, including nested stats and list elements, use Iceberg field IDs.
struct Record {
	const TrackedFileSchema &schema;
	const vector<Value> &values;
	IcebergMetadataReservation &bitmap_memory;

	const Value &Get(int32_t id) const {
		static const Value missing;
		auto it = schema.indexes.find(id);
		return it == schema.indexes.end() ? missing : values[it->second];
	}

	static void CheckType(const Value &value, int32_t id, LogicalTypeId type) {
		if (value.IsNull() || value.type().id() != type) {
			throw InvalidInputException("Parquet manifest field %d requires a non-null %s", id,
			                            LogicalTypeIdToString(type));
		}
	}

	template <class T>
	T Required(int32_t id) const {
		const auto &value = Get(id);
		static const auto type = Value(T {}).type().id();
		CheckType(value, id, type);
		return value.GetValueUnsafe<T>();
	}

	template <class T>
	optional<T> Optional(int32_t id) const {
		if (Get(id).IsNull()) {
			return nullopt;
		}
		return Required<T>(id);
	}

	template <class T>
	T Count(int32_t id) const {
		auto value = Required<T>(id);
		if (value < 0) {
			throw InvalidInputException("Negative count in Parquet manifest field %d", id);
		}
		return value;
	}

	optional<vector<data_t>> Bytes(int32_t id) const {
		const auto &value = Get(id);
		if (value.IsNull()) {
			return nullopt;
		}
		CheckType(value, id, LogicalTypeId::BLOB);
		auto &bytes = StringValue::Get(value);
		return vector<data_t>(bytes.begin(), bytes.end());
	}

	optional<roaring::Roaring> Positions(int32_t id, int64_t record_count) const {
		const auto &value = Get(id);
		if (value.IsNull()) {
			return nullopt;
		}
		CheckType(value, id, LogicalTypeId::BLOB);
		auto bitmap = DecodeMumblingBitmap(StringValue::Get(value), &bitmap_memory);
		if (!bitmap.isEmpty() && bitmap.maximum() >= record_count) {
			throw InvalidInputException("Position %u in manifest field %d exceeds the last entry (record_count %lld)",
			                            bitmap.maximum(), id, record_count);
		}
		return bitmap;
	}

	const TrackedFileSchema &ChildSchema(int32_t id) const {
		return schema.children[schema.indexes.at(id)];
	}

	Record Struct(int32_t id) const {
		auto &value = Get(id);
		CheckType(value, id, LogicalTypeId::STRUCT);
		return {ChildSchema(id), StructValue::GetChildren(value), bitmap_memory};
	}

	template <class FUNC>
	void ForEachElement(int32_t list_id, int32_t element_id, LogicalTypeId type, FUNC read) const {
		auto &list = Get(list_id);
		CheckType(list, list_id, LogicalTypeId::LIST);
		auto &elements = ChildSchema(list_id);
		if (elements.indexes.find(element_id) == elements.indexes.end()) {
			throw InvalidInputException("Parquet manifest list %d requires element field ID %d", list_id, element_id);
		}
		auto &element_schema = elements.children[elements.indexes.at(element_id)];
		for (auto &element : ListValue::GetChildren(list)) {
			CheckType(element, element_id, type);
			read(element, element_schema);
		}
	}
};

optional<int32_t> StatsFieldId(int32_t base) {
	if (base == 9000) {
		return MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID;
	}
	if (base == 9200) {
		return MultiFileReader::ROW_ID_FIELD_ID;
	}
	return ColumnIdFromStatsId(base);
}

Value ReadBound(const Record &stats, int32_t id, int32_t first_coordinate) {
	auto &bound = stats.Get(id);
	if (bound.IsNull() || bound.type().id() != LogicalTypeId::STRUCT) {
		return bound;
	}
	// Geo bounds are structs. Give coordinates their canonical names even if Parquet renamed or reordered them.
	auto geo = stats.Struct(id);
	static constexpr const char *NAMES[] = {"x", "y", "z", "m"};
	child_list_t<Value> coordinates;
	for (int32_t i = 0; i < 4; i++) {
		auto &coordinate = geo.Get(first_coordinate + i);
		if (i < 2 || !coordinate.IsNull()) {
			Record::CheckType(coordinate, first_coordinate + i, LogicalTypeId::DOUBLE);
			coordinates.emplace_back(NAMES[i], coordinate);
		}
	}
	return Value::STRUCT(std::move(coordinates));
}

void ReadStats(const Record &stats, unordered_map<int32_t, IcebergFieldStats> &result) {
	for (auto &column : stats.schema.indexes) {
		auto base = column.first;
		auto field_id = StatsFieldId(base);
		if (!field_id || stats.Get(base).IsNull()) {
			continue;
		}
		auto field = stats.Struct(base);
		auto &out = result[*field_id];
		out.lower_bound = ReadBound(field, base + 1, base + 10);
		out.upper_bound = ReadBound(field, base + 2, base + 14);
		out.value_count = field.Optional<int64_t>(base + 3);
		out.null_value_count = field.Optional<int64_t>(base + 4);
		out.nan_value_count = field.Optional<int64_t>(base + 5);
		out.total_bytes = field.Optional<int64_t>(base + 6);
	}
}

void ReadFields(const Record &row, IcebergTrackedFileFields &out) {
	out.location = row.Required<string>(LOCATION);
	out.file_format = row.Required<string>(FILE_FORMAT);
	out.file_size_in_bytes = row.Count<int64_t>(FILE_SIZE);
	out.record_count = row.Count<int64_t>(RECORD_COUNT);
	out.key_metadata = row.Bytes(KEY_METADATA);
	if (!row.Get(SPLIT_OFFSETS).IsNull()) {
		auto &offsets = out.split_offsets.emplace();
		row.ForEachElement(SPLIT_OFFSETS, 133, LogicalTypeId::BIGINT,
		                   [&](const Value &element, const TrackedFileSchema &) {
			                   auto offset = element.GetValueUnsafe<int64_t>();
			                   if (offset < 0 || (!offsets.empty() && offset < offsets.back())) {
				                   throw InvalidInputException("Invalid split_offsets in Parquet manifest");
			                   }
			                   offsets.push_back(offset);
		                   });
	}
	out.spec_id = row.Optional<int32_t>(SPEC_ID);
	if (!row.Get(PARTITION).IsNull()) {
		auto partition = row.Struct(PARTITION);
		auto &fields = out.partition.emplace();
		if (partition.schema.indexes.size() != partition.values.size()) {
			throw InvalidInputException("Missing partition field ID in Parquet manifest");
		}
		fields.resize(partition.values.size());
		for (auto &field : partition.schema.indexes) {
			fields[field.second] = {NumericCast<uint64_t>(field.first), partition.values[field.second]};
		}
	}
	out.sort_order_id = row.Optional<int32_t>(SORT_ORDER_ID);
	if (!row.Get(CONTENT_STATS).IsNull()) {
		ReadStats(row.Struct(CONTENT_STATS), out.content_stats.emplace());
	}
	out.tight_stats = row.Optional<bool>(TIGHT_STATS);
}

IcebergTracking ReadTracking(const Record &tracking, bool root, bool needs_row_id) {
	IcebergTracking result;
	auto status = tracking.Required<int32_t>(manifest_file::STATUS);
	if (status < 0 || status > static_cast<int32_t>(IcebergTrackingStatus::MODIFIED)) {
		throw InvalidInputException("Unknown Parquet manifest tracking status %d", status);
	}
	result.status = static_cast<IcebergTrackingStatus>(status);
	result.snapshot_id = tracking.Optional<int64_t>(manifest_file::SNAPSHOT_ID);
	result.modified_snapshot_id = tracking.Optional<int64_t>(5);
	result.sequence_number = tracking.Optional<int64_t>(manifest_file::SEQUENCE_NUMBER);
	result.file_sequence_number = tracking.Optional<int64_t>(manifest_file::FILE_SEQUENCE_NUMBER);
	result.first_row_id = tracking.Optional<int64_t>(manifest_file::FIRST_ROW_ID);
	auto &timestamp = tracking.Get(SNAPSHOT_TIMESTAMP);
	if (!timestamp.IsNull()) {
		Record::CheckType(timestamp, SNAPSHOT_TIMESTAMP, LogicalTypeId::TIMESTAMP_TZ);
		result.snapshot_timestamp = timestamp.GetValueUnsafe<timestamp_tz_t>();
	}
	if (result.sequence_number.value_or(0) < 0 || result.file_sequence_number.value_or(0) < 0 ||
	    result.first_row_id.value_or(0) < 0) {
		throw InvalidInputException("Parquet manifest tracking requires nonnegative sequence numbers and first_row_id");
	}
	if (root && (!result.snapshot_id || !result.sequence_number || !result.file_sequence_number ||
	             (needs_row_id && !result.first_row_id))) {
		throw InvalidInputException("Missing tracking identity in Parquet root manifest");
	}
	return result;
}

optional<vector<IcebergColumnFile>> ReadColumnFiles(const Record &row) {
	if (row.Get(COLUMN_FILES).IsNull()) {
		return nullopt;
	}
	vector<IcebergColumnFile> files;
	unordered_map<int32_t, idx_t> field_owners;
	row.ForEachElement(
	    COLUMN_FILES, 159, LogicalTypeId::STRUCT, [&](const Value &element, const TrackedFileSchema &schema) {
		    Record column {schema, StructValue::GetChildren(element), row.bitmap_memory};
		    IcebergColumnFile file;
		    file.location = column.Required<string>(160);
		    column.ForEachElement(161, 162, LogicalTypeId::INTEGER, [&](const Value &id, const TrackedFileSchema &) {
			    auto field_id = id.GetValueUnsafe<int32_t>();
			    auto owner = field_owners.emplace(field_id, files.size());
			    if (!owner.second && owner.first->second != files.size()) {
				    throw InvalidInputException("Field ID %d belongs to multiple column files in Parquet manifest",
				                                field_id);
			    }
			    file.field_ids.push_back(field_id);
		    });
		    file.file_format = column.Required<string>(163);
		    file.file_size_in_bytes = column.Count<int64_t>(164);
		    file.key_metadata = column.Bytes(165);
		    files.push_back(std::move(file));
	    });
	return files;
}

IcebergTrackedDataFile ReadDataFile(const Record &row, bool root) {
	IcebergTrackedDataFile file;
	auto tracking = row.Struct(TRACKING);
	if (!row.Get(MANIFEST_INFO).IsNull() || !tracking.Get(6).IsNull() || !tracking.Get(7).IsNull()) {
		throw InvalidInputException("Parquet manifest data entry carries manifest-only metadata");
	}
	ReadFields(row, file);
	file.tracking = ReadTracking(tracking, root, true);
	if (!row.Get(DELETION_VECTOR).IsNull()) {
		auto dv = row.Struct(DELETION_VECTOR);
		auto &out = file.deletion_vector.emplace();
		out.location = dv.Required<string>(155);
		out.offset = dv.Count<int64_t>(144);
		out.size_in_bytes = dv.Count<int64_t>(145);
		out.cardinality = dv.Count<int64_t>(156);
		out.key_metadata = dv.Bytes(149);
	}
	file.column_files = ReadColumnFiles(row);
	return file;
}

void ReadManifestRef(const Record &row, const Record &info, bool data_manifest, IcebergManifestRef &ref) {
	if (!row.Get(DELETION_VECTOR).IsNull()) {
		throw InvalidInputException("A manifest reference cannot carry a row deletion vector");
	}
	ReadFields(row, ref);
	auto tracking = row.Struct(TRACKING);
	static_cast<IcebergTracking &>(ref.tracking) = ReadTracking(tracking, true, data_manifest);
	if (!data_manifest && ref.tracking.first_row_id) {
		throw InvalidInputException("Delete manifest '%s' must have a null first_row_id", ref.location);
	}
	auto &deleted = ref.tracking.deleted_positions;
	auto &replaced = ref.tracking.replaced_positions;
	deleted = tracking.Positions(6, ref.record_count);
	replaced = tracking.Positions(7, ref.record_count);
	auto &out = ref.manifest_info;
	out.dv = info.Positions(522, ref.record_count);
	if (deleted && replaced && deleted->intersect(*replaced)) {
		throw InvalidInputException("Manifest deleted_positions and replaced_positions overlap in '%s'", ref.location);
	}
	auto covered_by_dv = [&](const optional<roaring::Roaring> &positions) {
		return !positions || positions->isEmpty() || (out.dv && positions->isSubset(*out.dv));
	};
	if (!covered_by_dv(deleted) || !covered_by_dv(replaced)) {
		throw InvalidInputException("Manifest changed positions must be present in manifest_info.dv for '%s'",
		                            ref.location);
	}
	out.added_files_count = info.Count<int32_t>(504);
	out.existing_files_count = info.Count<int32_t>(505);
	out.modified_files_count = info.Count<int32_t>(525);
	out.deleted_files_count = info.Count<int32_t>(506);
	out.replaced_files_count = info.Count<int32_t>(523);
	if (int64_t(out.added_files_count) + out.existing_files_count + out.modified_files_count + out.deleted_files_count +
	        out.replaced_files_count !=
	    ref.record_count) {
		throw InvalidInputException("Parquet manifest file counts do not sum to record_count for '%s'", ref.location);
	}
	out.added_rows_count = info.Count<int64_t>(512);
	out.existing_rows_count = info.Count<int64_t>(513);
	out.modified_rows_count = info.Count<int64_t>(526);
	out.deleted_rows_count = info.Count<int64_t>(514);
	out.replaced_rows_count = info.Count<int64_t>(524);
	out.min_sequence_number = info.Count<int64_t>(516);
}

void Append(const Record &row, vector<IcebergTrackedFile> &root) {
	auto content = row.Required<int32_t>(CONTENT_TYPE);
	if (content == DATA) {
		root.emplace_back(ReadDataFile(row, true));
		return;
	}
	if (content != DATA_MANIFEST && content != DELETE_MANIFEST) {
		throw InvalidInputException("Unknown Parquet root manifest content_type %d", content);
	}
	auto info = row.Struct(MANIFEST_INFO);
	auto version = info.Required<int32_t>(521);
	auto format = row.Required<string>(FILE_FORMAT);
	bool parquet = version == IcebergLeafManifest::FORMAT_VERSION && StringUtil::CIEquals(format, "parquet") &&
	               content == DATA_MANIFEST;
	bool avro =
	    version == IcebergAvroDataManifest::MANIFEST_INFO_FORMAT_VERSION && StringUtil::CIEquals(format, "avro");
	if (!parquet && !avro) {
		throw InvalidInputException(
		    "Invalid manifest reference with content_type %d, format_version %d and format '%s'", content, version,
		    format);
	}
	if (avro && !row.Get(COLUMN_FILES).IsNull()) {
		throw InvalidInputException("An Avro manifest reference cannot carry column files");
	}
	if (content == DATA_MANIFEST) {
		IcebergDataManifestRef ref;
		ReadManifestRef(row, info, true, ref);
		if (parquet) {
			ref.target = IcebergLeafManifestRef {ReadColumnFiles(row), nullptr};
		}
		root.emplace_back(std::move(ref));
	} else {
		IcebergDeleteManifestRef ref;
		ReadManifestRef(row, info, false, ref);
		root.emplace_back(std::move(ref));
	}
}

void Append(const Record &row, vector<IcebergTrackedDataFile> &leaf) {
	auto content = row.Required<int32_t>(CONTENT_TYPE);
	if (content != DATA) {
		throw InvalidInputException("Parquet leaf manifest requires DATA entries, found content_type %d", content);
	}
	leaf.push_back(ReadDataFile(row, false));
}

template <class ENTRY>
void DecodeRows(const TrackedFileSchema &schema, DataChunk &chunk, idx_t first_position, vector<ENTRY> &entries,
                IcebergMetadataReservation &bitmap_memory) {
	auto column_count = chunk.ColumnCount() - 1;
	vector<Value> values(column_count);
	for (idx_t row = 0; row < chunk.size(); row++) {
		// Manifest deletion vectors address physical rows, including DELETED and REPLACED entries.
		auto position = chunk.GetValue(column_count, row).GetValueUnsafe<int64_t>();
		if (position != NumericCast<int64_t>(first_position + row)) {
			throw InvalidInputException("Unexpected physical row %lld in Parquet manifest", position);
		}
		for (idx_t col = 0; col < column_count; col++) {
			values[col] = chunk.GetValue(col, row);
		}
		Append({schema, values, bitmap_memory}, entries);
	}
}

} // namespace

TrackedFileDecoder::TrackedFileDecoder(const vector<MultiFileColumnDefinition> &columns) {
	unordered_map<int32_t, idx_t> physical;
	for (idx_t i = 0; i < columns.size(); i++) {
		auto &column = columns[i];
		if (!column.identifier.IsNull() && !physical.emplace(column.GetIdentifierFieldId(), i).second) {
			throw InvalidInputException("Duplicate Parquet manifest field ID %d", column.GetIdentifierFieldId());
		}
	}
	// Bind by ID, projecting only known tracked_file fields.
	struct Field {
		TrackedFileField id;
		LogicalTypeId type;
		bool required;
	};
	static constexpr Field FIELDS[] = {
	    {CONTENT_TYPE, LogicalTypeId::INTEGER, true},    {TRACKING, LogicalTypeId::STRUCT, true},
	    {LOCATION, LogicalTypeId::VARCHAR, true},        {FILE_FORMAT, LogicalTypeId::VARCHAR, true},
	    {FILE_SIZE, LogicalTypeId::BIGINT, true},        {RECORD_COUNT, LogicalTypeId::BIGINT, true},
	    {KEY_METADATA, LogicalTypeId::BLOB, false},      {SPLIT_OFFSETS, LogicalTypeId::LIST, false},
	    {SPEC_ID, LogicalTypeId::INTEGER, false},        {PARTITION, LogicalTypeId::STRUCT, false},
	    {SORT_ORDER_ID, LogicalTypeId::INTEGER, false},  {CONTENT_STATS, LogicalTypeId::STRUCT, false},
	    {TIGHT_STATS, LogicalTypeId::BOOLEAN, false},    {MANIFEST_INFO, LogicalTypeId::STRUCT, false},
	    {DELETION_VECTOR, LogicalTypeId::STRUCT, false}, {COLUMN_FILES, LogicalTypeId::LIST, false}};
	for (auto &field : FIELDS) {
		auto it = physical.find(field.id);
		if (it == physical.end()) {
			if (field.required) {
				throw InvalidInputException("Missing required Parquet manifest field ID %d", int32_t(field.id));
			}
			continue;
		}
		auto &column = columns[it->second];
		if (column.type.id() != field.type) {
			throw InvalidInputException("Parquet manifest field %d requires %s", int32_t(field.id),
			                            LogicalTypeIdToString(field.type));
		}
		column_ids.push_back(it->second);
		schema.Add(column);
	}
	auto &tracking = schema.children[schema.indexes.at(TRACKING)];
	auto status = tracking.indexes.find(manifest_file::STATUS);
	if (status == tracking.indexes.end() ||
	    columns[physical.at(TRACKING)].children[status->second].type.id() != LogicalTypeId::INTEGER) {
		throw InvalidInputException("Parquet manifest tracking requires INTEGER status with field ID 0");
	}
}

void TrackedFileDecoder::Decode(DataChunk &chunk, idx_t first_position, vector<IcebergTrackedFile> &root,
                                IcebergMetadataReservation &bitmap_memory) const {
	DecodeRows(schema, chunk, first_position, root, bitmap_memory);
}

void TrackedFileDecoder::Decode(DataChunk &chunk, idx_t first_position, vector<IcebergTrackedDataFile> &leaf,
                                IcebergMetadataReservation &bitmap_memory) const {
	DecodeRows(schema, chunk, first_position, leaf, bitmap_memory);
}

} // namespace duckdb
