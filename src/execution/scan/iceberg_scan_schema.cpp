#include "execution/scan/iceberg_scan_schema.hpp"
#include "core/metadata/schema/iceberg_column_definition.hpp"
#include "common/iceberg_default.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/function/scalar/struct_functions.hpp"

namespace duckdb {

MultiFileColumnDefinition GetMultiFileColumnDefinition(const IcebergColumnDefinition &field) {
	MultiFileColumnDefinition column(field.name, field.type);
	column.default_expression = ConstantExpression::FromValue(field.GetInitialDefault());
	column.identifier = Value::INTEGER(field.id);
	for (auto &child : field.GetChildren()) {
		column.children.push_back(GetMultiFileColumnDefinition(*child));
	}
	if (field.type.id() == LogicalTypeId::MAP) {
		column.children[0].default_expression.reset();
	}
	return column;
}

} // namespace duckdb
