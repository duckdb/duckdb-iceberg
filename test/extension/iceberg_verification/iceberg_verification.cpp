#define DUCKDB_EXTENSION_MAIN
#include "duckdb_static_extension.h"
#include "duckdb/common/json_document.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/function/table_function_input.hpp"

#include "common/iceberg_type.hpp"
#include "core/expression/iceberg_transform.hpp"
#include "core/metadata/schema/iceberg_table_schema.hpp"

#include <algorithm>

namespace duckdb {
namespace {

// Small, constant fixture inputs. Keep the production parser and transforms responsible for decoding.
struct VerificationRows : TableFunctionData {
	vector<vector<Value>> rows;
};

struct VerificationScan : GlobalTableFunctionState {
	idx_t offset = 0;
};

unique_ptr<GlobalTableFunctionState> InitScan(ClientContext &, TableFunctionInitInput &) {
	return make_uniq<VerificationScan>();
}

void ScanRows(ClientContext &, TableFunctionInput &input, DataChunk &output) {
	auto &rows = input.bind_data->Cast<VerificationRows>().rows;
	auto &offset = input.global_state->Cast<VerificationScan>().offset;
	auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, rows.size() - offset);
	for (idx_t i = 0; i < count; i++) {
		auto &row = rows[offset++];
		for (idx_t col = 0; col < row.size(); col++) {
			output.data[col].SetValue(i, row[col]);
		}
	}
	output.SetChildCardinality(count);
}

void AppendField(VerificationRows &result, const IcebergColumnDefinition &field, const Value &parent,
                 const Value &schema_id, const Value &identifiers, bool serialize) {
	auto &type = field.type;
	// Nested children get their own rows, in document order. For leaves, keep the full logical type
	// (including decimal precision/scale, fixed length and CRS).
	auto type_name = type.IsNested() ? LogicalTypeIdToString(type.id()) : type.ToString();
	result.rows.push_back({schema_id, identifiers, Value::INTEGER(field.id), Value(field.name), parent,
	                       Value::BOOLEAN(field.required), Value(type_name), field.doc ? Value(*field.doc) : Value(),
	                       serialize ? Value(IcebergTypeHelper::LogicalTypeToIcebergType(type)) : Value()});
	for (auto &child : field.GetChildren()) {
		AppendField(result, *child, Value::INTEGER(field.id), schema_id, identifiers, serialize);
	}
}

unique_ptr<FunctionData> BindSchema(ClientContext &, TableFunctionBindInput &input, vector<LogicalType> &types,
                                    vector<Identifier> &names) {
	auto json = StringValue::Get(input.inputs[0]);
	auto doc = JSONDocument::Parse(json.data(), json.size());
	auto schema = IcebergTableSchema::ParseSchema(rest_api_objects::Schema::FromJSON(doc->GetRoot()));
	auto ids = schema->identifier_field_ids;
	std::sort(ids.begin(), ids.end());
	vector<Value> identifiers;
	for (auto id : ids) {
		identifiers.push_back(Value::INTEGER(id));
	}
	auto id_list = Value::LIST(LogicalType::INTEGER, std::move(identifiers));
	auto result = make_uniq<VerificationRows>();
	for (auto &field : schema->columns) {
		AppendField(*result, *field, Value(LogicalType::INTEGER), Value::INTEGER(schema->schema_id), id_list,
		            BooleanValue::Get(input.inputs[1]));
	}
	names = {"schema_id", "identifiers", "field_id", "name", "parent", "required", "type", "doc", "canonical"};
	types = {LogicalType::INTEGER, id_list.type(),       LogicalType::INTEGER,
	         LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::BOOLEAN,
	         LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR};
	return std::move(result);
}

unique_ptr<FunctionData> BindTransform(ClientContext &context, TableFunctionBindInput &input,
                                       vector<LogicalType> &types, vector<Identifier> &names) {
	auto source = IcebergColumnDefinition::ParsePrimitiveTypeString(StringValue::Get(input.inputs[1]));
	IcebergTransform transform(StringValue::Get(input.inputs[0]));
	if (!transform.CanTransform(source)) {
		throw BinderException("Cannot apply %s to %s", transform.RawType(), source.ToString());
	}
	auto result_type = transform.GetResultType(source);
	auto result = make_uniq<VerificationRows>();
	for (auto &value : ListValue::GetChildren(input.inputs[2])) {
		auto transformed = transform.ApplyTransform(value.CastAs(context, source));
		// The pruning code uses a serialized day ordinal. Present it as the spec's logical date.
		if (transform.Type() == IcebergTransformType::DAY && transformed.type() == LogicalType::INTEGER) {
			transformed =
			    transformed.IsNull() ? Value(LogicalType::DATE) : Value::DATE(date_t(IntegerValue::Get(transformed)));
		}
		if (transformed.type() != result_type) {
			throw InvalidInputException("Transform returned %s, bound as %s", transformed.type(), result_type);
		}
		result->rows.push_back({Value::BIGINT(result->rows.size() + 1), Value(result_type.ToString()), transformed});
	}
	names = {"pos", "result_type", "val"};
	types = {LogicalType::BIGINT, LogicalType::VARCHAR, result_type};
	return std::move(result);
}

} // namespace
} // namespace duckdb

extern "C" {
DUCKDB_CPP_EXTENSION_ENTRY(iceberg_verification, loader) {
	using namespace duckdb;
	loader.RegisterFunction(TableFunction("iceberg_test_schema", {LogicalType::VARCHAR, LogicalType::BOOLEAN}, ScanRows,
	                                      BindSchema, InitScan));
	loader.RegisterFunction(TableFunction(
	    "iceberg_test_transform", {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::LIST(LogicalType::ANY)},
	    ScanRows, BindTransform, InitScan));
}

static int32_t DescribeVerification(duckdb_extension_descriptor *descriptor) {
	descriptor->version = DUCKDB_EXTENSION_DESCRIPTOR_VERSION;
	descriptor->name = "iceberg_verification";
	descriptor->entry_cpp = reinterpret_cast<void (*)(void)>(iceberg_verification_duckdb_cpp_init);
	return 0;
}
}

static const int32_t registered = duckdb_register_static_extension(DescribeVerification);
