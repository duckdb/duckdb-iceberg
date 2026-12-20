#pragma once

#include "core/expression/iceberg_transform.hpp"
#include "duckdb/parser/parsed_expression.hpp"

namespace duckdb {

struct IcebergTransformBinding {
	static IcebergTransform FromExpression(const ParsedExpression &expr, const IcebergTableSchema &schema,
	                                       vector<reference<const IcebergColumnDefinition>> &source_columns);
};

} // namespace duckdb
