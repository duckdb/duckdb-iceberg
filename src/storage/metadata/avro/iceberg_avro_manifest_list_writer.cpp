#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "storage/metadata/avro/iceberg_avro_manifest_schema.hpp"
#include "storage/metadata/avro/iceberg_avro_manifest_writer.hpp"

#include "storage/metadata/avro/iceberg_avro_codec.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/function/copy_function.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

namespace manifest_list {

namespace {

struct AvroBindSchemaMetadata {
	child_list_t<Value> field_ids;
	vector<Identifier> names;
	vector<LogicalType> types;
};

using FieldSummaryListWriter = VectorWriter<VectorListType<VectorStructType<bool, bool, string_t, string_t>>>;

static void AddSimpleColumn(AvroBindSchemaMetadata &metadata, const string &name, const LogicalType &type,
                            int32_t field_id, bool nullable) {
	metadata.names.push_back(Identifier(name));
	metadata.types.push_back(type);
	metadata.field_ids.emplace_back(name, AvroFieldId(field_id, nullable));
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

	void WriteRow(const IcebergManifestFile &manifest) {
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
		if (manifest.first_row_id) {
			first_row_id->WriteValue(*manifest.first_row_id);
		} else if (manifest.content == IcebergManifestContentType::DATA) {
			throw InternalException("Iceberg data manifest is missing its assigned first row ID");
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

static Value FieldSummaryFieldIds() {
	child_list_t<Value> children;
	children.emplace_back("contains_null", AvroFieldId(FIELD_SUMMARY_CONTAINS_NULL, false));
	children.emplace_back("contains_nan", AvroFieldId(FIELD_SUMMARY_CONTAINS_NAN, true));
	children.emplace_back("lower_bound", AvroFieldId(FIELD_SUMMARY_LOWER_BOUND, true));
	children.emplace_back("upper_bound", AvroFieldId(FIELD_SUMMARY_UPPER_BOUND, true));
	children.emplace_back("__duckdb_field_id", Value::INTEGER(PARTITIONS_ELEMENT));
	children.emplace_back("__duckdb_nullable", Value::BOOLEAN(false));
	auto field_summary = Value::STRUCT(children);

	child_list_t<Value> list_children;
	list_children.emplace_back("list", field_summary);
	list_children.emplace_back("__duckdb_field_id", Value::INTEGER(PARTITIONS));
	return Value::STRUCT(list_children);
}

} // namespace

void WriteToFile(const IcebergTableMetadata &table_metadata, const IcebergLoadedManifestList &manifest_list,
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
	metadata.types.push_back(IcebergAvroManifestSchema::FieldSummaryType());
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
			writers.WriteRow(manifest);
		}

		data.SetChildCardinality(chunk_count);
		copy.copy_to_sink(execution_context, *bind_data, *global_state, *local_state, data);
	}
	copy.copy_to_combine(execution_context, *bind_data, *global_state, *local_state);
	copy.copy_to_finalize(context, *bind_data, *global_state);
}

} // namespace manifest_list

} // namespace duckdb
