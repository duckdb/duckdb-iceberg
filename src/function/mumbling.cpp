#include "function/iceberg_functions.hpp"

#include "storage/metadata/mumbling_bitmap.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/function/table_function_input.hpp"
#include "duckdb/common/exception/binder_exception.hpp"

namespace duckdb {
namespace {

struct WriteMumblingGlobal : GlobalFunctionData {
	explicit WriteMumblingGlobal(string path) : path(std::move(path)) {
	}
	string path;
	mutex lock;
	roaring::Roaring positions;
};

struct WriteMumblingLocal : LocalFunctionData {
	roaring::Roaring positions;
};

unique_ptr<FunctionData> BindWrite(ClientContext &, CopyFunctionBindInput &, const vector<Identifier> &,
                                   const vector<LogicalType> &types) {
	if (types.size() != 1 || !types[0].IsIntegral()) {
		throw BinderException("COPY (FORMAT mumbling) requires one integer column of positions");
	}
	return make_uniq<TableFunctionData>();
}

void SinkPositions(ExecutionContext &context, const FunctionData &, GlobalFunctionData &, LocalFunctionData &local,
                   DataChunk &input) {
	auto &bitmap = local.Cast<WriteMumblingLocal>().positions;
	Vector positions(LogicalType::UINTEGER, input.size());
	string error;
	if (!VectorOperations::TryCast(context.client, input.data[0], positions, input.size(), &error)) {
		throw InvalidInputException("Mumbling bitmap positions must be between 0 and %u", MUMBLING_MAX_POSITIONS - 1);
	}
	roaring::BulkContext bulk {};
	for (auto entry : positions.Values<uint32_t>()) {
		if (!entry.IsValid()) {
			throw InvalidInputException("Mumbling bitmap positions cannot be NULL");
		}
		auto position = entry.GetValue();
		if (position >= MUMBLING_MAX_POSITIONS) {
			throw InvalidInputException("Mumbling bitmap positions must be between 0 and %u",
			                            MUMBLING_MAX_POSITIONS - 1);
		}
		bitmap.addBulk(bulk, position);
	}
}

void CombinePositions(ExecutionContext &, const FunctionData &, GlobalFunctionData &global, LocalFunctionData &local) {
	auto &writer = global.Cast<WriteMumblingGlobal>();
	lock_guard<mutex> guard(writer.lock);
	writer.positions |= local.Cast<WriteMumblingLocal>().positions;
}

void FinishWrite(ClientContext &context, const FunctionData &, GlobalFunctionData &global) {
	auto &writer = global.Cast<WriteMumblingGlobal>();
	auto bytes = EncodeMumblingBitmap(writer.positions);
	auto &fs = FileSystem::GetFileSystem(context);
	auto file = fs.OpenFile(writer.path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
	try {
		idx_t offset = 0;
		while (offset < bytes.size()) {
			auto written = file->Write(context.GetContext(), &bytes[offset], bytes.size() - offset);
			if (written <= 0) {
				throw IOException("Failed to write Mumbling bitmap to '%s'", writer.path);
			}
			offset += NumericCast<idx_t>(written);
		}
		file->Close();
	} catch (...) {
		file->AbortWrite();
		throw;
	}
}

struct ReadMumblingBindData : TableFunctionData {
	explicit ReadMumblingBindData(Value source) : source(std::move(source)) {
	}
	Value source;
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<ReadMumblingBindData>(source);
	}
	bool Equals(const FunctionData &other) const override {
		auto &rhs = other.Cast<ReadMumblingBindData>().source;
		return source.type() == rhs.type() && source == rhs;
	}
};

struct ReadMumblingState : GlobalTableFunctionState {
	explicit ReadMumblingState(roaring::Roaring positions) : positions(std::move(positions)) {
		roaring::api::roaring_iterator_init(&this->positions.roaring, &iterator);
	}
	roaring::Roaring positions;
	roaring::api::roaring_uint32_iterator_t iterator;
};

unique_ptr<FunctionData> BindRead(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &types,
                                  vector<Identifier> &names) {
	if (input.inputs[0].IsNull()) {
		throw BinderException("read_mumbling requires a non-NULL path or BLOB");
	}
	types.push_back(LogicalType::UINTEGER);
	names.emplace_back("position");
	return make_uniq<ReadMumblingBindData>(input.inputs[0]);
}

unique_ptr<GlobalTableFunctionState> InitRead(ClientContext &context, TableFunctionInitInput &input) {
	auto &source = input.bind_data->Cast<ReadMumblingBindData>().source;
	auto &value = StringValue::Get(source);
	if (source.type().id() == LogicalTypeId::BLOB) {
		return make_uniq<ReadMumblingState>(DecodeMumblingBitmap(value));
	}
	auto file = FileSystem::GetFileSystem(context).OpenFile(value, FileFlags::FILE_FLAGS_READ);
	// At most 32 PFOR chunks and 8192 containers. Each container needs at most 32 payload bytes,
	// one descriptor byte across the two packed arrays, and one exception offset.
	constexpr idx_t MAX_BYTES = 6 + 32 * 3 + (MUMBLING_MAX_POSITIONS / 256) * (32 + 2);
	string bytes;
	char buffer[8192];
	while (auto count = file->Read(context.GetContext(), buffer, sizeof(buffer))) {
		if (bytes.size() + NumericCast<idx_t>(count) > MAX_BYTES) {
			throw InvalidInputException("File '%s' exceeds the maximum Mumbling v1 bitmap size", value);
		}
		bytes.append(buffer, count);
	}
	return make_uniq<ReadMumblingState>(DecodeMumblingBitmap(bytes));
}

void ScanPositions(ClientContext &, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<ReadMumblingState>();
	auto positions = FlatVector::GetDataMutable<uint32_t>(output.data[0]);
	auto count = roaring::api::roaring_uint32_iterator_read(&state.iterator, positions, STANDARD_VECTOR_SIZE);
	output.SetChildCardinality(count);
}

} // namespace

CopyFunction IcebergFunctions::GetMumblingCopyFunction() {
	CopyFunction function("mumbling");
	function.extension = "mumbling";
	function.copy_options = [](ClientContext &, CopyOptionsInput &) {
	};
	function.copy_to_bind = BindWrite;
	function.copy_to_initialize_global = [](ClientContext &, const FunctionData &,
	                                        const string &path) -> unique_ptr<GlobalFunctionData> {
		return make_uniq<WriteMumblingGlobal>(path);
	};
	function.copy_to_initialize_local = [](ExecutionContext &, const FunctionData &) -> unique_ptr<LocalFunctionData> {
		return make_uniq<WriteMumblingLocal>();
	};
	function.copy_to_sink = SinkPositions;
	function.copy_to_combine = CombinePositions;
	function.copy_to_finalize = FinishWrite;
	function.execution_mode = [](bool, bool) {
		return CopyFunctionExecutionMode::PARALLEL_COPY_TO_FILE;
	};
	return function;
}

TableFunctionSet IcebergFunctions::GetReadMumblingFunction() {
	TableFunctionSet functions("read_mumbling");
	for (auto type : {LogicalType::VARCHAR, LogicalType::BLOB}) {
		functions.AddFunction(
		    TableFunction(FunctionSignature().AddPositionalOnly(type == LogicalType::BLOB ? "bitmap" : "path", type),
		                  ScanPositions, BindRead, InitRead));
	}
	return functions;
}

} // namespace duckdb
