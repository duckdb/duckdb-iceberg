#include "catalog/catalog_entry/table/iceberg_schema_binding.hpp"
#include "core/metadata/schema/iceberg_column_definition.hpp"
#include "common/iceberg_default.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/function/scalar/struct_functions.hpp"

namespace duckdb {

static Value GetWriteDefault(const IcebergColumnDefinition &field) {
	//! An omitted write-default is null - the initial-default only applies to rows written before the field existed
	Value result = field.write_default ? *field.write_default : Value(field.type);
	if (field.type.id() != LogicalTypeId::STRUCT || !result.IsNull() || !IcebergDefault::InterpretStructNullAsEmpty()) {
		return result;
	}
	vector<Value> child_defaults;
	child_defaults.reserve(field.GetChildren().size());
	for (auto &child : field.GetChildren()) {
		child_defaults.push_back(GetWriteDefault(*child));
	}
	return Value::STRUCT(field.type, std::move(child_defaults));
}

static Value GetWriteDefaultDescriptor(const IcebergColumnDefinition &field) {
	D_ASSERT(field.type.id() == LogicalTypeId::STRUCT);

	// Keep the default for every direct child. For nested STRUCT children, keep another descriptor instead of
	// eagerly materializing their children. The projection resolver can then distinguish:
	//   * an omitted nested STRUCT, which uses that child's `struct_default`; and
	//   * a supplied, non-NULL nested STRUCT, which recursively uses that child's `field_defaults`.
	child_list_t<Value> field_defaults;
	for (auto &child : field.GetChildren()) {
		if (child->type.id() == LogicalTypeId::STRUCT) {
			field_defaults.emplace_back(child->name, GetWriteDefaultDescriptor(*child));
		} else {
			field_defaults.emplace_back(child->name, GetWriteDefault(*child));
		}
	}
	child_list_t<Value> descriptor;
	descriptor.emplace_back("struct_default", GetWriteDefault(field));
	descriptor.emplace_back("field_defaults", Value::STRUCT(std::move(field_defaults)));
	return Value::STRUCT(std::move(descriptor));
}

ColumnDefinition GetColumnDefinition(const IcebergColumnDefinition &field) {
	auto res = ColumnDefinition(Identifier(field.name), field.type);

	auto write_default = GetWriteDefault(field);
	if (field.type.id() == LogicalTypeId::STRUCT) {
		// struct_extract(<descriptor>, 'struct_default') evaluates to the STRUCT's own default, and also carries
		// its fields' defaults for the projection resolver
		vector<unique_ptr<ParsedExpression>> arguments;
		arguments.push_back(ConstantExpression::FromValue(GetWriteDefaultDescriptor(field)));
		arguments.push_back(ConstantExpression::FromValue(Value("struct_default")));
		res.SetDefaultValue(make_uniq<FunctionExpression>(Identifier(StructExtractFun::Name), std::move(arguments)));
	} else if (!write_default.IsNull()) {
		if (field.type.IsNested()) {
			throw NotImplementedException("DEFAULT values for nested types are not supported yet");
		}
		res.SetDefaultValue(ConstantExpression::FromValue(write_default));
	}

	if (field.doc) {
		//! Surface the Iceberg field `doc` as the DuckDB column comment
		res.SetComment(Value(*field.doc));
	}
	return res;
}

} // namespace duckdb
