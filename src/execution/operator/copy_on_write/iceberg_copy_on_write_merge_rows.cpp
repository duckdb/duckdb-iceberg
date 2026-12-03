#include "execution/operator/copy_on_write/iceberg_copy_on_write_merge_rows.hpp"

#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/vector/flat_vector.hpp"

namespace duckdb {

IcebergCopyOnWriteMergeRows::IcebergCopyOnWriteMergeRows(ClientContext &context, const LogicalType &file_type,
                                                         const LogicalType &position_type)
    : position_types {LogicalType::BIGINT, position_type}, file_types {file_type, LogicalType::BIGINT},
      positions(make_uniq<ColumnDataCollection>(context, position_types)),
      files(make_uniq<ColumnDataCollection>(context, file_types)) {
	files->InitializeAppend(files_append);
}

unique_ptr<IcebergCopyOnWriteMergeRowsLocalState>
IcebergCopyOnWriteMergeRows::InitializeLocal(ClientContext &context) const {
	auto result = make_uniq<IcebergCopyOnWriteMergeRowsLocalState>();
	result->positions = make_uniq<ColumnDataCollection>(context, position_types);
	result->positions->InitializeAppend(result->append);
	return result;
}

void IcebergCopyOnWriteMergeRows::Append(ClientContext &context, IcebergCopyOnWriteMergeRowsLocalState &local,
                                         DataChunk &chunk, idx_t filename_column, idx_t position_column) {
	//! Store a file number per row, the path once per file
	auto &file_names = chunk.data[filename_column];
	DataChunk rows;
	rows.Initialize(Allocator::Get(context), position_types, chunk.size());
	auto file_numbers_out = FlatVector::GetDataMutable<int64_t>(rows.data[0]);
	UnifiedVectorFormat file_name_data;
	file_names.ToUnifiedFormat(file_name_data);
	auto file_name_values = UnifiedVectorFormat::GetData<string_t>(file_name_data);
	for (idx_t i = 0; i < chunk.size(); i++) {
		auto file_idx = file_name_data.sel->get_index(i);
		if (!file_name_data.validity.RowIsValid(file_idx)) {
			throw InternalException("Filename cannot be NULL!");
		}
		auto &file_name = file_name_values[file_idx];
		if (local.last_file_no == 0 || file_name != string_t(local.last_file)) {
			local.last_file = file_name.GetString();
			local.last_file_no = FileNumber(local.last_file);
		}
		file_numbers_out[i] = local.last_file_no;
	}
	rows.data[1].Reference(chunk.data[position_column]);
	rows.SetChildCardinality(chunk.size());
	local.positions->Append(local.append, rows);
}

int64_t IcebergCopyOnWriteMergeRows::FileNumber(const string &file) {
	lock_guard<mutex> guard(lock);
	auto entry = file_numbers.find(file);
	if (entry != file_numbers.end()) {
		return entry->second;
	}
	auto file_no = NumericCast<int64_t>(file_numbers.size() + 1);
	file_numbers.emplace(file, file_no);
	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), file_types, 1);
	chunk.data[0].Append(Value(file));
	chunk.data[1].Append(Value::BIGINT(file_no));
	chunk.SetChildCardinality(1);
	files->Append(files_append, chunk);
	return file_no;
}

void IcebergCopyOnWriteMergeRows::Combine(IcebergCopyOnWriteMergeRowsLocalState &local) {
	lock_guard<mutex> guard(lock);
	positions->Combine(*local.positions);
}

idx_t IcebergCopyOnWriteMergeRows::Count() {
	lock_guard<mutex> guard(lock);
	return positions->Count();
}

void IcebergCopyOnWriteMergeRows::Reset() {
	lock_guard<mutex> guard(lock);
	positions->Reset();
	files_append.current_chunk_state.handles.clear();
	files->Reset();
	files->InitializeAppend(files_append);
	file_numbers.clear();
}

} // namespace duckdb
