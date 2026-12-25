#include "execution/operator/copy/iceberg_position_delete_writer.hpp"

#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"

#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"

namespace duckdb {

IcebergPositionDeleteWriter::IcebergPositionDeleteWriter(ClientContext &context, const IcebergTableMetadata &metadata,
                                                         const string &output_path)
    : context(context), thread_context(context), execution_context(context, thread_context, nullptr) {
	CopyInfo info;
	info.file_path = output_path;
	info.format = "parquet";
	info.is_from = false;
	// generate the field ids to be written by the parquet writer
	// these field ids follow icebergs ids and names for the delete files
	child_list_t<Value> values;
	values.emplace_back("file_path", Value::INTEGER(MultiFileReader::DELETE_FILE_PATH_FIELD_ID));
	values.emplace_back("pos", Value::INTEGER(MultiFileReader::DELETE_POS_FIELD_ID));
	info.options["field_ids"].push_back(Value::STRUCT(std::move(values)));
	auto codec = metadata.GetDeleteCompressionCodec();
	if (!codec.empty()) {
		info.options["codec"].emplace_back(codec);
	}

	vector<string> names_to_write {"file_path", "pos"};
	vector<LogicalType> types_to_write {LogicalType::VARCHAR, LogicalType::BIGINT};
	copy_function = IcebergUtils::GetCopyFunction(context, "parquet");
	auto &function = copy_function->function;
	CopyFunctionBindInput bind_input(info);
	bind_data = function.copy_to_bind(context, bind_input, StringsToIdentifiers(names_to_write), types_to_write);
	global_state = function.copy_to_initialize_global(context, *bind_data, output_path);
	local_state = function.copy_to_initialize_local(execution_context, *bind_data);
	function.copy_to_get_written_statistics(context, *bind_data, *global_state, stats);
	chunk.Initialize(context, types_to_write);
}

void IcebergPositionDeleteWriter::StartDataFile(const string &data_file_path) {
	if (finalized) {
		throw InternalException("IcebergPositionDeleteWriter: deletes added after Finalize");
	}
	if (!last_data_file_path.empty() && !(last_data_file_path < data_file_path)) {
		throw InternalException("IcebergPositionDeleteWriter: data file '%s' added after '%s'", data_file_path,
		                        last_data_file_path);
	}
	last_data_file_path = data_file_path;
	// The file_path vector is constant, so one chunk carries the positions of one data file only.
	chunk.data[0].Reference(Value(data_file_path), count_t(STANDARD_VECTOR_SIZE));
}

void IcebergPositionDeleteWriter::Sink(idx_t row_count) {
	chunk.SetChildCardinality(row_count);
	copy_function->function.copy_to_sink(execution_context, *bind_data, *global_state, *local_state, chunk);
}

void IcebergPositionDeleteWriter::AddDeletes(const string &data_file_path, const set<idx_t> &positions) {
	StartDataFile(data_file_path);
	auto row_data = FlatVector::GetDataMutable<int64_t>(chunk.data[1]);
	idx_t row_count = 0;
	for (auto &row_idx : positions) {
		row_data[row_count++] = NumericCast<int64_t>(row_idx);
		if (row_count >= STANDARD_VECTOR_SIZE) {
			Sink(row_count);
			row_count = 0;
		}
	}
	if (row_count > 0) {
		Sink(row_count);
	}
}

void IcebergPositionDeleteWriter::AddDeletes(const string &data_file_path,
                                             const roaring::api::roaring64_bitmap_t &positions) {
	using namespace roaring::api;
	StartDataFile(data_file_path);
	unique_ptr<roaring64_iterator_t, decltype(&roaring64_iterator_free)> iterator(roaring64_iterator_create(&positions),
	                                                                              roaring64_iterator_free);
	if (!iterator) {
		throw OutOfMemoryException("Failed to allocate Iceberg positional delete iterator");
	}
	auto row_data = FlatVector::GetDataMutable<int64_t>(chunk.data[1]);
	uint64_t buffer[STANDARD_VECTOR_SIZE];
	while (true) {
		auto read = roaring64_iterator_read(iterator.get(), buffer, STANDARD_VECTOR_SIZE);
		if (read == 0) {
			break;
		}
		for (idx_t row = 0; row < read; row++) {
			row_data[row] = NumericCast<int64_t>(buffer[row]);
		}
		Sink(read);
	}
}

const CopyFunctionFileStatistics &IcebergPositionDeleteWriter::Finalize() {
	if (finalized) {
		throw InternalException("IcebergPositionDeleteWriter: Finalize called twice");
	}
	if (last_data_file_path.empty()) {
		throw InternalException("IcebergPositionDeleteWriter: no data file was added");
	}
	finalized = true;
	auto &function = copy_function->function;
	function.copy_to_combine(execution_context, *bind_data, *global_state, *local_state);
	function.copy_to_finalize(context, *bind_data, *global_state);
	return stats;
}

string IcebergPositionDeleteWriter::DeleteFilePath(FileSystem &fs, const string &data_file_path, const string &format) {
	// External writers can use forward slashes for Windows paths. Normalize only
	// the output directory; delete matching must retain the original data-file path.
	auto normalized_filename = fs.ConvertSeparators(data_file_path);
	auto last_sep = normalized_filename.rfind(fs.PathSeparator(normalized_filename));
	if (last_sep == string::npos) {
		throw InvalidConfigurationException("Cannot create valid file path for delete file");
	}
	// A shared Puffin file lives beside its first data file. Each blob retains its own partition in the manifest.
	return fs.JoinPath(normalized_filename.substr(0, last_sep + 1),
	                   UUID::ToString(UUID::GenerateRandomUUID()) + "-deletes." + format);
}

} // namespace duckdb
