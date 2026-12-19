#include "execution/operator/copy/iceberg_delete_writer.hpp"

#include "common/iceberg_utils.hpp"
#include "storage/iceberg_deletion_vector_codec.hpp"
#include "storage/metadata/iceberg_puffin_io.hpp"
#include "storage/metadata/iceberg_table_metadata_io.hpp"
#include "storage/statistics/iceberg_bounds.hpp"
#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "iceberg_logging.hpp"
#include "execution/scan/iceberg_multi_file_list.hpp"

namespace duckdb {

static void WritePositionalDeleteFile(ClientContext &context, const IcebergTableMetadata &metadata,
                                      IcebergDataFile &delete_file, const set<idx_t> &sorted_deletes) {
	const auto &filename = *delete_file.referenced_data_file;
	const auto &delete_file_path = delete_file.file_path;
	auto info = make_uniq<CopyInfo>();
	info->file_path = delete_file_path;
	info->format = "parquet";
	info->is_from = false;

	// generate the field ids to be written by the parquet writer
	// these field ids follow icebergs ids and names for the delete files
	child_list_t<Value> values;
	values.emplace_back("file_path", Value::INTEGER(MultiFileReader::DELETE_FILE_PATH_FIELD_ID));
	values.emplace_back("pos", Value::INTEGER(MultiFileReader::DELETE_POS_FIELD_ID));
	auto field_ids = Value::STRUCT(std::move(values));
	vector<Value> field_input;
	field_input.push_back(std::move(field_ids));
	info->options["field_ids"] = std::move(field_input);

	auto codec = metadata.GetDeleteCompressionCodec();
	if (!codec.empty()) {
		info->options["codec"].emplace_back(codec);
	}

	vector<string> names_to_write {"file_path", "pos"};
	vector<LogicalType> types_to_write {LogicalType::VARCHAR, LogicalType::BIGINT};

	auto &copy_fun = IcebergUtils::GetCopyFunction(context, "parquet");
	CopyFunctionBindInput bind_input(*info);

	auto function_data =
	    copy_fun.function.copy_to_bind(context, bind_input, StringsToIdentifiers(names_to_write), types_to_write);
	auto copy_global_state = copy_fun.function.copy_to_initialize_global(context, *function_data, delete_file_path);

	ThreadContext thread_context(context);
	ExecutionContext execution_context(context, thread_context, nullptr);
	auto copy_local_state = copy_fun.function.copy_to_initialize_local(execution_context, *function_data);

	CopyFunctionFileStatistics stats;
	copy_fun.function.copy_to_get_written_statistics(context, *function_data, *copy_global_state, stats);

	// run the copy to file
	DataChunk write_chunk;
	write_chunk.Initialize(context, types_to_write);
	// the first vector is constant (the file name)
	Value filename_val(filename);
	write_chunk.data[0].Reference(filename_val, count_t(STANDARD_VECTOR_SIZE));

	idx_t row_count = 0;
	auto row_data = FlatVector::GetDataMutable<int64_t>(write_chunk.data[1]);
	for (auto &row_idx : sorted_deletes) {
		row_data[row_count++] = NumericCast<int64_t>(row_idx);
		if (row_count >= STANDARD_VECTOR_SIZE) {
			write_chunk.SetChildCardinality(row_count);
			copy_fun.function.copy_to_sink(execution_context, *function_data, *copy_global_state, *copy_local_state,
			                               write_chunk);
			row_count = 0;
		}
	}
	if (row_count > 0) {
		write_chunk.SetChildCardinality(row_count);
		copy_fun.function.copy_to_sink(execution_context, *function_data, *copy_global_state, *copy_local_state,
		                               write_chunk);
	}

	copy_fun.function.copy_to_combine(execution_context, *function_data, *copy_global_state, *copy_local_state);
	copy_fun.function.copy_to_finalize(context, *function_data, *copy_global_state);

	delete_file.file_format = "parquet";
	delete_file.record_count = stats.row_count;
	delete_file.file_size_in_bytes = stats.file_size_bytes;
	DUCKDB_LOG(context, IcebergLogType,
	           "Iceberg DELETE, wrote positional_delete_file '%s' for data_file '%s', delete_count=%llu, "
	           "file_size=%llu bytes",
	           delete_file_path, filename, stats.row_count, stats.file_size_bytes);
}

static string DeleteFilePath(FileSystem &fs, const string &filename, const string &format) {
	// External writers can use forward slashes for Windows paths. Normalize only
	// the output directory; delete matching must retain the original data-file path.
	auto normalized_filename = fs.ConvertSeparators(filename);
	auto last_sep = normalized_filename.rfind(fs.PathSeparator(normalized_filename));
	if (last_sep == string::npos) {
		throw InvalidConfigurationException("Cannot create valid file path for delete file");
	}
	// A shared Puffin file lives beside its first data file. Each blob retains its own partition in the manifest.
	return fs.JoinPath(normalized_filename.substr(0, last_sep + 1),
	                   UUID::ToString(UUID::GenerateRandomUUID()) + "-deletes." + format);
}

IcebergPuffinBlobMetadata IcebergDeleteWriter::VectorMetadata(const IcebergDataFile &file) {
	IcebergPuffinBlobMetadata metadata;
	metadata.type = "deletion-vector-v1";
	metadata.fields.push_back(MultiFileReader::DELETE_POS_FIELD_ID);
	metadata.snapshot_id = -1;
	metadata.sequence_number = -1;
	metadata.properties = unordered_map<string, string> {{"referenced-data-file", *file.referenced_data_file},
	                                                     {"cardinality", std::to_string(file.record_count)}};
	return metadata;
}

void IcebergDeleteWriter::WriteDeletionVectors(ClientContext &context,
                                               vector<reference<IcebergDeleteFileWrite>> &inputs) {
	auto &fs = FileSystem::GetFileSystem(context);
	IcebergPuffinWriter writer(fs, DeleteFilePath(fs, *inputs[0].get().entry.data_file.referenced_data_file, "puffin"),
	                           context);
	for (auto &entry : inputs) {
		context.InterruptCheck();
		auto &input = entry.get();
		auto &file = input.entry.data_file;
		file.file_path = writer.GetPath();
		file.content_offset = writer.WriteBlob(input.deletion_vector, VectorMetadata(file));
		input.deletion_vector = vector<data_t>();
	}
	auto file_size = writer.Finish();
	for (auto &input : inputs) {
		input.get().entry.data_file.file_size_in_bytes = file_size;
	}
	DUCKDB_LOG(context, IcebergLogType,
	           "Iceberg DELETE, wrote deletion_vector_file '%s', vector_count=%llu, file_size=%llu bytes",
	           writer.GetPath(), inputs.size(), file_size);
}

IcebergDeleteFileWrite IcebergDeleteWriter::Materialize(ClientContext &context, const IcebergTableMetadata &metadata,
                                                        const IcebergMultiFileList &files, const string &filename,
                                                        set<idx_t> positions) {
	auto target = files.GetScanPlanner().GetDeleteTarget(filename);
	IcebergDeleteFileWrite write {};
	write.spec_id = target.partition.partition_spec_id;
	write.entry.status = IcebergManifestEntryStatusType::ADDED;
	auto &file = write.entry.data_file;
	file.content = IcebergManifestEntryContentType::POSITION_DELETES;
	file.partition_info = std::move(target.partition.fields);
	file.referenced_data_file = filename;
	// Filename bounds contain the raw UTF-8 bytes of the referenced path.
	file.lower_bounds[MultiFileReader::DELETE_FILE_PATH_FIELD_ID] = Value::BLOB_RAW(filename);
	file.upper_bounds[MultiFileReader::DELETE_FILE_PATH_FIELD_ID] = Value::BLOB_RAW(filename);
	if (target.leaf_location) {
		write.updated_leaves.push_back(*target.leaf_location);
	}
	if (metadata.iceberg_version < 3) {
		file.file_path = DeleteFilePath(FileSystem::GetFileSystem(context), filename, "parquet");
		WritePositionalDeleteFile(context, metadata, file, positions);
		return write;
	}

	// Replacing a vector retains all its positions and retires only its range in a shared Puffin file.
	auto prior = files.GetExistingPositionalDeleteData(filename);
	if (prior) {
		prior->ToSet(positions);
		write.superseded_files = prior->source_files;
		write.updated_leaves.insert(write.updated_leaves.end(), prior->source_manifests.begin(),
		                            prior->source_manifests.end());
	}
	write.deletion_vector = IcebergDeletionVectorCodec::ToBlob(positions);
	file.file_format = "puffin";
	file.record_count = positions.size();
	file.content_size_in_bytes = write.deletion_vector.size();
	return write;
}

void IcebergDeleteWriteResult::Add(IcebergDeleteFileWrite &&write) {
	updated_leaves.insert(write.updated_leaves.begin(), write.updated_leaves.end());
	for (const auto &file : write.superseded_files) {
		altered_manifests.InvalidateFile(file);
	}
	entries[write.spec_id].push_back(std::move(write.entry));
}

//! This writer gives an equality delete no partition values, so only an unpartitioned spec makes it apply at
//! all; a partitioned one would scope it to a partition it never names. Lowest id, to keep the choice stable.
static int32_t GlobalEqualityDeleteSpecId(const IcebergTableMetadata &metadata) {
	int32_t result = 0;
	bool found = false;
	for (auto &entry : metadata.GetPartitionSpecs()) {
		if (!entry.second.IsUnpartitioned()) {
			continue;
		}
		if (!found || entry.first < result) {
			result = entry.first;
			found = true;
		}
	}
	if (!found) {
		throw NotImplementedException(
		    "Cannot write an equality delete for this table: none of its partition specs are unpartitioned, and "
		    "writing partition-scoped equality deletes is not supported");
	}
	return result;
}

IcebergDeleteWriteResult
IcebergDeleteWriter::WriteEqualityDelete(ClientContext &context, const IcebergTableMetadata &metadata,
                                         const vector<IcebergEqualityDeletePredicate> &equality_predicates) {
	D_ASSERT(!equality_predicates.empty());

	auto &fs = FileSystem::GetFileSystem(context);
	auto data_path = IcebergTableMetadataIO::GetDataPath(metadata, fs);
	string delete_filename = UUID::ToString(UUID::GenerateRandomUUID()) + "-equality-deletes.parquet";
	string delete_file_path = fs.JoinPath(data_path, delete_filename);

	auto info = make_uniq<CopyInfo>();
	info->file_path = delete_file_path;
	info->format = "parquet";
	info->is_from = false;

	// Generate the field ids for the parquet writer: every column carries, as PARQUET:field_id
	// metadata, the iceberg field-id that the equality delete applies to.
	child_list_t<Value> field_id_values;
	vector<string> names_to_write;
	vector<LogicalType> types_to_write;
	vector<int32_t> equality_ids;
	for (auto &predicate : equality_predicates) {
		field_id_values.emplace_back(predicate.column_name, Value::INTEGER(predicate.field_id));
		names_to_write.push_back(predicate.column_name);
		types_to_write.push_back(predicate.type);
		equality_ids.push_back(predicate.field_id);
	}
	vector<Value> field_input;
	field_input.push_back(Value::STRUCT(std::move(field_id_values)));
	info->options["field_ids"] = std::move(field_input);

	auto codec = metadata.GetDeleteCompressionCodec();
	if (!codec.empty()) {
		info->options["codec"].emplace_back(codec);
	}

	auto &copy_fun = IcebergUtils::GetCopyFunction(context, "parquet");
	CopyFunctionBindInput bind_input(*info);

	auto function_data =
	    copy_fun.function.copy_to_bind(context, bind_input, StringsToIdentifiers(names_to_write), types_to_write);
	auto copy_global_state = copy_fun.function.copy_to_initialize_global(context, *function_data, delete_file_path);

	ThreadContext thread_context(context);
	ExecutionContext execution_context(context, thread_context, nullptr);
	auto copy_local_state = copy_fun.function.copy_to_initialize_local(execution_context, *function_data);

	CopyFunctionFileStatistics stats;
	copy_fun.function.copy_to_get_written_statistics(context, *function_data, *copy_global_state, stats);

	// Materialize the equality-delete rows: the cross product of every column's value set. Within a row
	// the columns are AND-ed and rows are OR-ed, encoding `(col0 IN vals0) AND (col1 IN vals1) AND ...`.
	vector<vector<Value>> rows;
	rows.emplace_back();
	for (auto &predicate : equality_predicates) {
		vector<vector<Value>> expanded;
		for (auto &existing_row : rows) {
			for (auto &value : predicate.values) {
				auto new_row = existing_row;
				new_row.push_back(value);
				expanded.push_back(std::move(new_row));
			}
		}
		rows = std::move(expanded);
	}

	// Write the delete tuples (one per row), chunking at STANDARD_VECTOR_SIZE.
	idx_t rows_written = 0;
	while (rows_written < rows.size()) {
		idx_t chunk_count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, rows.size() - rows_written);
		DataChunk write_chunk;
		write_chunk.Initialize(context, types_to_write);
		for (idx_t row_idx = 0; row_idx < chunk_count; row_idx++) {
			auto &row = rows[rows_written + row_idx];
			for (idx_t col_idx = 0; col_idx < row.size(); col_idx++) {
				write_chunk.data[col_idx].SetValue(row_idx, row[col_idx]);
			}
		}
		write_chunk.SetChildCardinality(chunk_count);
		copy_fun.function.copy_to_sink(execution_context, *function_data, *copy_global_state, *copy_local_state,
		                               write_chunk);
		rows_written += chunk_count;
	}

	copy_fun.function.copy_to_combine(execution_context, *function_data, *copy_global_state, *copy_local_state);
	copy_fun.function.copy_to_finalize(context, *function_data, *copy_global_state);

	IcebergManifestEntry entry;
	entry.status = IcebergManifestEntryStatusType::ADDED;
	auto &delete_file = entry.data_file;
	delete_file.content = IcebergManifestEntryContentType::EQUALITY_DELETES;
	delete_file.file_path = delete_file_path;
	delete_file.file_format = "parquet";
	delete_file.record_count = rows.size();
	delete_file.file_size_in_bytes = stats.file_size_bytes;
	delete_file.equality_ids = std::move(equality_ids);
	//! An equality delete targets no single data file, so it is not tied to any one partition.
	const auto spec_id = GlobalEqualityDeleteSpecId(metadata);

	// Record per-field metrics for the equality-delete values so scans can prune this delete file when its
	// equality-field range is disjoint from the scan predicate / a data file's bounds. Bounds span the min/max
	// of the non-null, non-NaN values because Iceberg bounds exclude nulls and NaNs.
	for (auto &predicate : equality_predicates) {
		optional<Value> min_value;
		optional<Value> max_value;
		bool has_null = false;
		bool has_nan = false;
		for (auto &value : predicate.values) {
			if (value.IsNull()) {
				has_null = true;
				continue;
			}
			bool is_nan = false;
			if (predicate.type.id() == LogicalTypeId::FLOAT) {
				is_nan = Value::IsNan(value.GetValue<float>());
			} else if (predicate.type.id() == LogicalTypeId::DOUBLE) {
				is_nan = Value::IsNan(value.GetValue<double>());
			}
			if (is_nan) {
				has_nan = true;
				continue;
			}
			if (!min_value || value < *min_value) {
				min_value = value;
			}
			if (!max_value || value > *max_value) {
				max_value = value;
			}
		}
		if (!has_null) {
			delete_file.null_value_counts[predicate.field_id] = 0;
		}
		if (predicate.type.id() == LogicalTypeId::FLOAT || predicate.type.id() == LogicalTypeId::DOUBLE) {
			if (!has_nan) {
				delete_file.nan_value_counts[predicate.field_id] = 0;
			}
		}
		if (!min_value || !max_value) {
			continue;
		}
		auto lower = IcebergBounds::SerializeFileBound(*min_value, predicate.type, SerializeBound::LOWER_BOUND);
		if (lower.HasError()) {
			throw InvalidConfigurationException(lower.GetError());
		} else if (lower.HasValue()) {
			delete_file.lower_bounds[predicate.field_id] = lower.GetValue();
		}
		auto upper = IcebergBounds::SerializeFileBound(*max_value, predicate.type, SerializeBound::UPPER_BOUND);
		if (upper.HasError()) {
			throw InvalidConfigurationException(upper.GetError());
		} else if (upper.HasValue()) {
			delete_file.upper_bounds[predicate.field_id] = upper.GetValue();
		}
	}

	IcebergDeleteWriteResult result;
	result.entries[spec_id].push_back(std::move(entry));
	return result;
}

} // namespace duckdb
