#include "storage/metadata/iceberg_schema_json.hpp"
#include "storage/metadata/avro/iceberg_avro_manifest_writer.hpp"

#include "catalog/rest/api/iceberg_create_table_request.hpp"
#include "storage/metadata/avro/iceberg_avro_codec.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/function/copy_function.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

namespace manifest_file {

namespace {

using IntIntMapWriter = VectorWriter<VectorListType<VectorStructType<int32_t, int64_t>>>;
using IntStringMapWriter = VectorWriter<VectorListType<VectorStructType<int32_t, string_t>>>;
using Int32ListWriter = VectorWriter<VectorListType<int32_t>>;
using Int64ListWriter = VectorWriter<VectorListType<int64_t>>;

template <class MAP>
static void WriteIntIntMap(IntIntMapWriter &writer, const MAP &map) {
	auto list = writer.WriteList(map.size());
	auto it = map.begin();
	for (auto &entry_writer : list) {
		auto &entry = *it++;
		entry_writer.WriteValue([&](auto &key_writer, auto &value_writer) {
			key_writer.WriteValue(entry.first);
			value_writer.WriteValue(entry.second);
		});
	}
}

static void WriteBoundsMap(IntStringMapWriter &writer, const unordered_map<int32_t, Value> &bounds) {
	auto list = writer.WriteList(bounds.size());
	auto it = bounds.begin();
	for (auto &entry_writer : list) {
		auto &entry = *it++;
		entry_writer.WriteValue([&](auto &key_writer, auto &value_writer) {
			key_writer.WriteValue(entry.first);
			if (entry.second.IsNull()) {
				value_writer.WriteNull();
			} else {
				value_writer.WriteValue(entry.second.GetValueUnsafe<string_t>());
			}
		});
	}
}

static void WriteInt32List(Int32ListWriter &writer, const vector<int32_t> &values) {
	auto list = writer.WriteList(values.size());
	auto it = values.begin();
	for (auto &entry_writer : list) {
		entry_writer.WriteValue(*it++);
	}
}

static void WriteInt64List(Int64ListWriter &writer, const vector<int64_t> &values) {
	auto list = writer.WriteList(values.size());
	auto it = values.begin();
	for (auto &entry_writer : list) {
		entry_writer.WriteValue(*it++);
	}
}

static void WritePartitionValue(Vector &vector, idx_t row_idx, const Value &value) {
	if (value.IsNull()) {
		FlatVector::SetNull(vector, row_idx, true);
		return;
	}
	string error_message;
	auto cast_value = value.DefaultTryCastAs(vector.GetType(), &error_message, true);
	if (!cast_value) {
		throw InvalidInputException("Could not cast partition value %s to %s", value.type().ToString(),
		                            vector.GetType().ToString());
	}
	vector.SetValue(row_idx, *cast_value);
}

static void WritePartitionStructRow(Vector &partition_vector, idx_t row_idx, const IcebergDataFile &data_file,
                                    const vector<IcebergExtendedPartitionInfo> &schema_partition_info) {
	auto &partition_children = StructVector::GetEntries(partition_vector);
	if (schema_partition_info.empty()) {
		D_ASSERT(!partition_children.empty());
		FlatVector::SetNull(partition_children[0], row_idx, true);
		return;
	}

	unordered_map<uint64_t, const Value *> value_by_field_id;
	for (auto &entry : data_file.partition_info) {
		value_by_field_id.emplace(entry.field_id, &entry.value);
	}
	for (idx_t child_idx = 0; child_idx < schema_partition_info.size(); child_idx++) {
		auto &schema_entry = schema_partition_info[child_idx];
		auto value_it = value_by_field_id.find(schema_entry.field_id);
		if (value_it == value_by_field_id.end()) {
			FlatVector::SetNull(partition_children[child_idx], row_idx, true);
			continue;
		}
		WritePartitionValue(partition_children[child_idx], row_idx, *value_it->second);
	}
}

struct DataFileVectorWriters {
	explicit DataFileVectorWriters(Vector &data_file_vector, idx_t row_count, int32_t manifest_format_version)
	    : data_file_entries(StructVector::GetEntries(data_file_vector)),
	      file_path(data_file_entries[FILE_PATH_INDEX], row_count, 0),
	      file_format(data_file_entries[FILE_FORMAT_INDEX], row_count, 0),
	      partition(data_file_entries[PARTITION_INDEX]),
	      record_count(data_file_entries[RECORD_COUNT_INDEX], row_count, 0),
	      file_size_in_bytes(data_file_entries[FILE_SIZE_IN_BYTES_INDEX], row_count, 0),
	      column_sizes(data_file_entries[COLUMN_SIZES_INDEX], row_count, 0),
	      value_counts(data_file_entries[VALUE_COUNTS_INDEX], row_count, 0),
	      null_value_counts(data_file_entries[NULL_VALUE_COUNTS_INDEX], row_count, 0),
	      nan_value_counts(data_file_entries[NAN_VALUE_COUNTS_INDEX], row_count, 0),
	      lower_bounds(data_file_entries[LOWER_BOUNDS_INDEX], row_count, 0),
	      upper_bounds(data_file_entries[UPPER_BOUNDS_INDEX], row_count, 0),
	      split_offsets(data_file_entries[SPLIT_OFFSETS_INDEX], row_count, 0),
	      equality_ids(data_file_entries[EQUALITY_IDS_INDEX], row_count, 0),
	      sort_order_id(data_file_entries[SORT_ORDER_ID_INDEX], row_count, 0) {
		if (manifest_format_version >= 2) {
			content.emplace(data_file_entries[CONTENT_INDEX], row_count, 0);
			referenced_data_file.emplace(data_file_entries[REFERENCED_DATA_FILE_INDEX], row_count, 0);
		}
		if (manifest_format_version >= 3) {
			first_row_id.emplace(data_file_entries[FIRST_ROW_ID_INDEX], row_count, 0);
			content_offset.emplace(data_file_entries[CONTENT_OFFSET_INDEX], row_count, 0);
			content_size_in_bytes.emplace(data_file_entries[CONTENT_SIZE_IN_BYTES_INDEX], row_count, 0);
		}
	}

	void WriteRow(idx_t row_idx, const IcebergDataFile &data_file,
	              const vector<IcebergExtendedPartitionInfo> &schema_partition_info) {
		if (content) {
			content->WriteValue(static_cast<int32_t>(data_file.content));
		}

		file_path.WriteValue(string_t(data_file.file_path));
		file_format.WriteValue(string_t(data_file.file_format));

		WritePartitionStructRow(partition, row_idx, data_file, schema_partition_info);

		record_count.WriteValue(data_file.record_count);
		file_size_in_bytes.WriteValue(data_file.file_size_in_bytes);

		WriteIntIntMap(column_sizes, data_file.column_sizes);
		WriteIntIntMap(value_counts, data_file.value_counts);
		WriteIntIntMap(null_value_counts, data_file.null_value_counts);
		WriteIntIntMap(nan_value_counts, data_file.nan_value_counts);

		WriteBoundsMap(lower_bounds, data_file.lower_bounds);
		WriteBoundsMap(upper_bounds, data_file.upper_bounds);

		if (data_file.split_offsets.empty()) {
			split_offsets.WriteNull();
		} else {
			WriteInt64List(split_offsets, data_file.split_offsets);
		}

		if (data_file.equality_ids.empty()) {
			equality_ids.WriteNull();
		} else {
			WriteInt32List(equality_ids, data_file.equality_ids);
		}

		if (data_file.sort_order_id) {
			sort_order_id.WriteValue(*data_file.sort_order_id);
		} else {
			sort_order_id.WriteNull();
		}

		if (first_row_id) {
			if (data_file.HasFirstRowId()) {
				first_row_id->WriteValue(data_file.GetFirstRowId());
			} else {
				first_row_id->WriteNull();
			}
		}

		if (referenced_data_file) {
			if (!data_file.referenced_data_file) {
				referenced_data_file->WriteNull();
			} else {
				referenced_data_file->WriteValue(string_t(*data_file.referenced_data_file));
			}
		}

		if (content_offset) {
			if (!data_file.content_offset) {
				content_offset->WriteNull();
			} else {
				content_offset->WriteValue(*data_file.content_offset);
			}
		}

		if (content_size_in_bytes) {
			if (!data_file.content_size_in_bytes) {
				content_size_in_bytes->WriteNull();
			} else {
				content_size_in_bytes->WriteValue(*data_file.content_size_in_bytes);
			}
		}
	}

private:
	static constexpr idx_t FILE_PATH_INDEX = 0;
	static constexpr idx_t FILE_FORMAT_INDEX = 1;
	static constexpr idx_t PARTITION_INDEX = 2;
	static constexpr idx_t RECORD_COUNT_INDEX = 3;
	static constexpr idx_t FILE_SIZE_IN_BYTES_INDEX = 4;
	static constexpr idx_t COLUMN_SIZES_INDEX = 5;
	static constexpr idx_t VALUE_COUNTS_INDEX = 6;
	static constexpr idx_t NULL_VALUE_COUNTS_INDEX = 7;
	static constexpr idx_t NAN_VALUE_COUNTS_INDEX = 8;
	static constexpr idx_t LOWER_BOUNDS_INDEX = 9;
	static constexpr idx_t UPPER_BOUNDS_INDEX = 10;
	static constexpr idx_t SPLIT_OFFSETS_INDEX = 11;
	static constexpr idx_t EQUALITY_IDS_INDEX = 12;
	static constexpr idx_t SORT_ORDER_ID_INDEX = 13;
	static constexpr idx_t CONTENT_INDEX = 14;
	static constexpr idx_t REFERENCED_DATA_FILE_INDEX = 15;
	static constexpr idx_t FIRST_ROW_ID_INDEX = 16;
	static constexpr idx_t CONTENT_OFFSET_INDEX = 17;
	static constexpr idx_t CONTENT_SIZE_IN_BYTES_INDEX = 18;

public:
	vector<Vector> &data_file_entries;
	VectorWriter<string_t> file_path;
	VectorWriter<string_t> file_format;
	Vector &partition;
	VectorWriter<int64_t> record_count;
	VectorWriter<int64_t> file_size_in_bytes;
	IntIntMapWriter column_sizes;
	IntIntMapWriter value_counts;
	IntIntMapWriter null_value_counts;
	IntIntMapWriter nan_value_counts;
	IntStringMapWriter lower_bounds;
	IntStringMapWriter upper_bounds;
	Int64ListWriter split_offsets;
	Int32ListWriter equality_ids;
	VectorWriter<int32_t> sort_order_id;
	optional<VectorWriter<int32_t>> content;
	optional<VectorWriter<string_t>> referenced_data_file;
	optional<VectorWriter<int64_t>> first_row_id;
	optional<VectorWriter<int64_t>> content_offset;
	optional<VectorWriter<int64_t>> content_size_in_bytes;
};

static LogicalType PartitionStructType(const vector<IcebergExtendedPartitionInfo> &extended_partition_info) {
	child_list_t<LogicalType> children;
	if (extended_partition_info.empty()) {
		children.emplace_back("__duckdb_empty_struct_marker", LogicalType::INTEGER);
	} else {
		//! NOTE: all entries in the file should have the same schema, otherwise it can't be in the same manifest file
		//! anyways
		for (auto &entry : extended_partition_info) {
			switch (entry.transform.Type()) {
			case IcebergTransformType::TRUNCATE:
			case IcebergTransformType::IDENTITY:
			case IcebergTransformType::VOID_TRANSFORM:
				children.emplace_back(entry.name, entry.source_type);
				break;
			case IcebergTransformType::BUCKET:
			case IcebergTransformType::DAY:
			case IcebergTransformType::MONTH:
			case IcebergTransformType::YEAR:
			case IcebergTransformType::HOUR:
				children.emplace_back(entry.name, LogicalType::INTEGER);
				break;
			case IcebergTransformType::INVALID:
				throw InvalidInputException("Cannot use this transform type");
				break;
			default:
				throw InvalidInputException("Unrecognized transform");
			}
		}
	}
	return LogicalType::STRUCT(children);
}

static Value FieldIdsForMap(int32_t map_field_id, int32_t map_key_field_id, int32_t map_value_field_id) {
	child_list_t<Value> members;
	members.emplace_back("__duckdb_field_id", Value::INTEGER(map_field_id));

	members.emplace_back("key", AvroFieldId(map_key_field_id, false));
	members.emplace_back("value", AvroFieldId(map_value_field_id, false));
	return Value::STRUCT(members);
}

static Value FieldIdsForList(int32_t list_field_id, int32_t element_field_id) {
	child_list_t<Value> members;
	members.emplace_back("list", AvroFieldId(element_field_id, false));
	members.emplace_back("__duckdb_field_id", Value::INTEGER(list_field_id));
	return Value::STRUCT(members);
}

static void WriteEntrySequenceNumber(VectorWriter<int64_t> &writer, optional<sequence_number_t> sequence_number,
                                     IcebergManifestEntryStatusType status, const char *field) {
	if (sequence_number) {
		writer.WriteValue(*sequence_number);
	} else if (status == IcebergManifestEntryStatusType::ADDED) {
		writer.WriteNull();
	} else {
		throw InvalidConfigurationException("'manifest_entry.%s' is only allowed to be NULL for ADDED entries", field);
	}
}

static Value ManifestHeader(const IcebergManifestMetadata &metadata, const IcebergTableSchema &schema,
                            const IcebergPartitionSpec &spec) {
	JSONWriter writer;
	auto schema_object = writer.CreateObject();
	writer.SetRoot(schema_object);
	IcebergSchemaJSON::PopulateSchema(writer, schema_object, schema);
	return Value::STRUCT(
	    {{"schema", Value(writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN))},
	     {"schema-id", Value(std::to_string(schema.schema_id))},
	     {"partition-spec", Value(spec.FieldsToJSONString())},
	     {"partition-spec-id", Value(std::to_string(metadata.partition_spec_id))},
	     {"format-version", Value(std::to_string(metadata.format_version))},
	     {"content", Value(metadata.content == IcebergManifestContentType::DATA ? "data" : "deletes")}});
}

} // namespace

idx_t WriteToFile(const IcebergTableMetadata &table_metadata, const IcebergManifestMetadata &entry_metadata,
                  const vector<IcebergManifestEntry> &manifest_entries, const string &path, CopyFunction &copy,
                  DatabaseInstance &db, ClientContext &context) {
	if (entry_metadata.format_version < 2) {
		throw NotImplementedException("Writing Iceberg V%d manifests is not supported", entry_metadata.format_version);
	}
	auto &target_schema = table_metadata.GetSchemaFromId(entry_metadata.GetSchemaIdForWrite());
	auto spec = table_metadata.FindPartitionSpecById(entry_metadata.partition_spec_id);
	if (!spec) {
		throw InvalidConfigurationException("Cannot find partition spec with id %d", entry_metadata.partition_spec_id);
	}
	auto manifest_format_version = entry_metadata.format_version;
	D_ASSERT(!manifest_entries.empty());
	auto &allocator = db.GetBufferManager().GetBufferAllocator();

	//! Create the types for the DataChunk

	child_list_t<Value> field_ids;
	vector<Identifier> names;
	vector<LogicalType> types;

	// status: int
	names.push_back("status");
	types.push_back(LogicalType::INTEGER);
	field_ids.emplace_back("status", AvroFieldId(STATUS, false));

	// snapshot_id: long
	names.push_back("snapshot_id");
	types.push_back(LogicalType::BIGINT);
	field_ids.emplace_back("snapshot_id", Value::INTEGER(SNAPSHOT_ID));

	// sequence_number: long
	names.push_back("sequence_number");
	types.push_back(LogicalType::BIGINT);
	field_ids.emplace_back("sequence_number", Value::INTEGER(SEQUENCE_NUMBER));

	// file_sequence_number: long
	names.push_back("file_sequence_number");
	types.push_back(LogicalType::BIGINT);
	field_ids.emplace_back("file_sequence_number", Value::INTEGER(FILE_SEQUENCE_NUMBER));

	//! DataFile struct

	child_list_t<Value> data_file_field_ids;
	child_list_t<LogicalType> children;

	// file_path: string
	children.emplace_back("file_path", LogicalType::VARCHAR);
	data_file_field_ids.emplace_back("file_path", AvroFieldId(FILE_PATH, false));

	// file_format: string
	children.emplace_back("file_format", LogicalType::VARCHAR);
	data_file_field_ids.emplace_back("file_format", AvroFieldId(FILE_FORMAT, false));

	auto &first_entry = manifest_entries.front();
	auto &data_file = first_entry.data_file;

	auto extended_partition_info = data_file.GetExtendedPartitionInfo(context, table_metadata, target_schema, *spec);
	child_list_t<Value> partition;
	// partition: struct(...)
	children.emplace_back("partition", PartitionStructType(extended_partition_info));
	partition.emplace_back("__duckdb_field_id", Value::INTEGER(PARTITION));
	partition.emplace_back("__duckdb_nullable", Value::BOOLEAN(false));
	for (auto &entry : extended_partition_info) {
		//! SQLNULL is already Avro "null"; a nullable union would contain "null" twice.
		auto partition_type = entry.transform.GetBoundsType(entry.source_type);
		partition.emplace_back(entry.name, AvroFieldId(static_cast<int32_t>(entry.field_id),
		                                               partition_type.id() != LogicalTypeId::SQLNULL));
	}
	data_file_field_ids.emplace_back("partition", Value::STRUCT(partition));

	// record_count: long
	children.emplace_back("record_count", LogicalType::BIGINT);
	data_file_field_ids.emplace_back("record_count", AvroFieldId(RECORD_COUNT, false));

	// file_size_in_bytes: long
	children.emplace_back("file_size_in_bytes", LogicalType::BIGINT);
	data_file_field_ids.emplace_back("file_size_in_bytes", AvroFieldId(FILE_SIZE_IN_BYTES, false));

	child_list_t<LogicalType> map_int_long_fields;
	map_int_long_fields.emplace_back("key", LogicalType::INTEGER);
	map_int_long_fields.emplace_back("value", LogicalType::BIGINT);

	// column_sizes: map<int, long>
	children.emplace_back("column_sizes", LogicalType::MAP(LogicalType::STRUCT(map_int_long_fields)));
	data_file_field_ids.emplace_back("column_sizes",
	                                 FieldIdsForMap(COLUMN_SIZES, COLUMN_SIZES_KEY, COLUMN_SIZES_VALUE));

	// value_counts: map<int, long>
	children.emplace_back("value_counts", LogicalType::MAP(LogicalType::STRUCT(map_int_long_fields)));
	data_file_field_ids.emplace_back("value_counts",
	                                 FieldIdsForMap(VALUE_COUNTS, VALUE_COUNTS_KEY, VALUE_COUNTS_VALUE));

	// null_value_counts: map<int, long>
	children.emplace_back("null_value_counts", LogicalType::MAP(LogicalType::STRUCT(map_int_long_fields)));
	data_file_field_ids.emplace_back("null_value_counts",
	                                 FieldIdsForMap(NULL_VALUE_COUNTS, NULL_VALUE_COUNTS_KEY, NULL_VALUE_COUNTS_VALUE));

	// nan_value_counts: map<int, long>
	children.emplace_back("nan_value_counts", LogicalType::MAP(LogicalType::STRUCT(map_int_long_fields)));
	data_file_field_ids.emplace_back("nan_value_counts",
	                                 FieldIdsForMap(NAN_VALUE_COUNTS, NAN_VALUE_COUNTS_KEY, NAN_VALUE_COUNTS_VALUE));

	child_list_t<LogicalType> bounds_fields;
	bounds_fields.emplace_back("key", LogicalType::INTEGER);
	bounds_fields.emplace_back("value", LogicalType::BLOB);

	// lower bounds: map<int, binary>
	children.emplace_back("lower_bounds", LogicalType::MAP(LogicalType::STRUCT(bounds_fields)));
	data_file_field_ids.emplace_back("lower_bounds",
	                                 FieldIdsForMap(LOWER_BOUNDS, LOWER_BOUNDS_KEY, LOWER_BOUNDS_VALUE));

	// upper bounds: map<int, binary>
	children.emplace_back("upper_bounds", LogicalType::MAP(LogicalType::STRUCT(bounds_fields)));
	data_file_field_ids.emplace_back("upper_bounds",
	                                 FieldIdsForMap(UPPER_BOUNDS, UPPER_BOUNDS_KEY, UPPER_BOUNDS_VALUE));

	// split_offsets: list<long>
	children.emplace_back("split_offsets", LogicalType::LIST(LogicalType::BIGINT));
	data_file_field_ids.emplace_back("split_offsets", FieldIdsForList(SPLIT_OFFSETS, SPLIT_OFFSETS_ELEMENT));

	// equality_ids: list<int> - the field-ids an equality-delete file applies to
	children.emplace_back("equality_ids", LogicalType::LIST(LogicalType::INTEGER));
	data_file_field_ids.emplace_back("equality_ids", FieldIdsForList(EQUALITY_IDS, EQUALITY_IDS_ELEMENT));

	// sort_order_id: optional int
	children.emplace_back("sort_order_id", LogicalType::INTEGER);
	data_file_field_ids.emplace_back("sort_order_id", AvroFieldId(SORT_ORDER_ID, true));

	// v2-only suffix
	if (manifest_format_version >= 2) {
		// content: int
		children.emplace_back("content", LogicalType::INTEGER);
		data_file_field_ids.emplace_back("content", AvroFieldId(CONTENT, false));

		// referenced_data_file: string
		children.emplace_back("referenced_data_file", LogicalType::VARCHAR);
		data_file_field_ids.emplace_back("referenced_data_file", AvroFieldId(REFERENCED_DATA_FILE, true));
	}

	// v3-only suffix
	if (manifest_format_version >= 3) {
		// first_row_id: optional long
		children.emplace_back("first_row_id", LogicalType::BIGINT);
		data_file_field_ids.emplace_back("first_row_id", AvroFieldId(FIRST_ROW_ID, true));

		// content_offset: long
		children.emplace_back("content_offset", LogicalType::BIGINT);
		data_file_field_ids.emplace_back("content_offset", AvroFieldId(CONTENT_OFFSET, true));

		// content_size_in_bytes: long
		children.emplace_back("content_size_in_bytes", LogicalType::BIGINT);
		data_file_field_ids.emplace_back("content_size_in_bytes", AvroFieldId(CONTENT_SIZE_IN_BYTES, true));
	}

	// data_file: struct(...)
	names.push_back("data_file");
	types.push_back(LogicalType::STRUCT(std::move(children)));
	data_file_field_ids.emplace_back("__duckdb_field_id", Value::INTEGER(DATA_FILE));
	data_file_field_ids.emplace_back("__duckdb_nullable", Value::BOOLEAN(false));
	field_ids.emplace_back("data_file", Value::STRUCT(data_file_field_ids));

	//! Populate the DataChunk with the data files

	DataChunk chunk;
	chunk.Initialize(allocator, types, STANDARD_VECTOR_SIZE);

	CopyInfo copy_info;
	copy_info.is_from = false;
	copy_info.options["root_name"].push_back(Value("manifest_entry"));
	copy_info.options["field_ids"].push_back(Value::STRUCT(field_ids));
	copy_info.options["metadata"].push_back(ManifestHeader(entry_metadata, target_schema, *spec));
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
	auto bind_data = copy.copy_to_bind(context, input, names, types);

	auto global_state = copy.copy_to_initialize_global(context, *bind_data, path);
	auto local_state = copy.copy_to_initialize_local(execution_context, *bind_data);
	CopyFunctionFileStatistics stats;
	copy.copy_to_get_written_statistics(context, *bind_data, *global_state, stats);

	for (idx_t offset = 0; offset < manifest_entries.size(); offset += STANDARD_VECTOR_SIZE) {
		const auto chunk_count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, manifest_entries.size() - offset);
		if (offset > 0) {
			chunk.Reset();
		}

		auto status_writer = FlatVector::Writer<int32_t>(chunk.data[0], chunk_count);
		auto snapshot_id_writer = FlatVector::Writer<int64_t>(chunk.data[1], chunk_count);
		auto sequence_number_writer = FlatVector::Writer<int64_t>(chunk.data[2], chunk_count);
		auto file_sequence_number_writer = FlatVector::Writer<int64_t>(chunk.data[3], chunk_count);
		DataFileVectorWriters data_file_writers(chunk.data[4], chunk_count, manifest_format_version);

		for (idx_t i = 0; i < chunk_count; i++) {
			auto &manifest_entry = manifest_entries[offset + i];
			status_writer.WriteValue(static_cast<int32_t>(manifest_entry.status));
			//! SPEC: Snapshot id where the file was added, or deleted if status is 2. Inherited when null.
			// snapshot_id: long
			if (manifest_entry.HasSnapshotId()) {
				snapshot_id_writer.WriteValue(manifest_entry.GetSnapshotId());
			} else {
				snapshot_id_writer.WriteNull();
			}
			WriteEntrySequenceNumber(sequence_number_writer, manifest_entry.ExplicitSequenceNumber(),
			                         manifest_entry.status, "sequence_number");
			WriteEntrySequenceNumber(file_sequence_number_writer, manifest_entry.ExplicitFileSequenceNumber(),
			                         manifest_entry.status, "file_sequence_number");

			data_file_writers.WriteRow(i, manifest_entry.data_file, extended_partition_info);
		}

		chunk.SetChildCardinality(chunk_count);
		copy.copy_to_sink(execution_context, *bind_data, *global_state, *local_state, chunk);
	}
	copy.copy_to_combine(execution_context, *bind_data, *global_state, *local_state);
	copy.copy_to_finalize(context, *bind_data, *global_state);
	if (stats.row_count != manifest_entries.size()) {
		throw InternalException("Avro copy for manifest failed, expected %d written, found only %d",
		                        manifest_entries.size(), stats.row_count);
	}
	return stats.file_size_bytes;
}

} // namespace manifest_file

} // namespace duckdb
