#include "catalog/catalog_entry/table/iceberg_transform_binding.hpp"
#include "core/metadata/schema/iceberg_table_schema.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"

namespace duckdb {

IcebergTransform
IcebergTransformBinding::FromExpression(const ParsedExpression &expr, const IcebergTableSchema &schema,
                                        vector<reference<const IcebergColumnDefinition>> &source_columns) {
	auto expr_type = expr.GetExpressionType();
	switch (expr_type) {
	case ExpressionType::COLUMN_REF: {
		auto &colref = expr.Cast<ColumnRefExpression>();
		auto column_lookup = schema.GetFromPath(colref.ColumnNames(), nullptr);
		if (!column_lookup) {
			auto column_name = StringUtil::Join(colref.ColumnNames(), ".");
			throw InvalidInputException("No column by the name '%s' exists in the current schema (id: %d)", column_name,
			                            schema.schema_id);
		}
		source_columns.push_back(*column_lookup);
		return IcebergTransform("identity");
	}
	case ExpressionType::STRUCT_EXTRACT: {
		auto &struct_extract = expr.Cast<OperatorExpression>();
		auto &children = struct_extract.GetChildren();
		if (children.size() != 2) {
			break;
		}
		auto &base = children[0];
		auto &remaining_fields = children[1];
		if (base->GetExpressionType() != ExpressionType::COLUMN_REF) {
			break;
		}
		if (remaining_fields->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
			break;
		}
		auto &base_column = base->Cast<ColumnRefExpression>();
		auto &fields_literal = remaining_fields->Cast<ConstantExpression>().GetLiteral();
		if (fields_literal.kind != LiteralKind::STRING) {
			break;
		}
		auto fields = base_column.ColumnNames();
		auto parsed_fields = QualifiedName::ParseComponents(fields_literal.text);
		for (auto &parsed_field : parsed_fields) {
			fields.push_back(std::move(parsed_field));
		}
		auto column_lookup = schema.GetFromPath(fields, nullptr);
		if (!column_lookup) {
			auto column_name = StringUtil::Join(fields, ".");
			throw InvalidInputException("No column by the name '%s' exists in the current schema (id: %d)", column_name,
			                            schema.schema_id);
		}
		source_columns.push_back(*column_lookup);
		return IcebergTransform("identity");
	}
	case ExpressionType::FUNCTION: {
		auto &funcexpr = expr.Cast<FunctionExpression>();
		auto transform = funcexpr.FunctionName().GetIdentifierName();
		if (funcexpr.GetArguments().empty()) {
			throw NotImplementedException("Unrecognized transform ('%s')", transform);
		} else if (!IcebergTransform::TransformFunctionSupported(transform)) {
			throw NotImplementedException("Unrecognized transform ('%s')", transform);
		}

		auto &arguments = funcexpr.GetArguments();
		idx_t source_columns_offset = 0;
		idx_t constant_value;
		if (transform == "bucket" || transform == "truncate") {
			// Spark-compatible syntax: bucket(N, col) / truncate(W, col)
			if (arguments.size() < 2) {
				throw InvalidInputException("%s requires two arguments, e.g. %s(16, col)", transform, transform);
			}
			auto &param_expr = arguments[0].GetExpression();
			if (param_expr.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
				throw InvalidInputException("%s first argument must be a constant integer", transform);
			}
			auto &const_literal = param_expr.Cast<ConstantExpression>().GetLiteral();
			int64_t raw_val;
			if (!const_literal.TryGetInt64(raw_val)) {
				throw InvalidInputException("%s first argument must be a constant integer", transform);
			}
			if (raw_val <= 0 || raw_val > NumericLimits<int32_t>::Maximum()) {
				throw InvalidInputException("%s requires a positive integer argument, got %d", transform, raw_val);
			}
			constant_value = NumericCast<idx_t>(raw_val);
			transform = StringUtil::Format("%s[%d]", transform, constant_value);
			//! Source columns start behind the constant argument
			source_columns_offset = 1;
		}

		//! Figure out the source id(s) of the transforms
		for (idx_t i = source_columns_offset; i < arguments.size(); i++) {
			auto &func_expr = arguments[i].GetExpression();
			auto tmp = FromExpression(func_expr, schema, source_columns);
			if (tmp.Type() != IcebergTransformType::IDENTITY) {
				throw InvalidInputException("Encountered a non-column source for the transform (%s)",
				                            func_expr.ToString());
			}
		}

		auto res = IcebergTransform(transform);
		if (res.Type() == IcebergTransformType::BUCKET || res.Type() == IcebergTransformType::TRUNCATE) {
			res.SetBucketOrTruncateValue(constant_value);
		}
		return res;
	}
	default:
		break;
	}
	throw NotImplementedException("Unsupported partition key type: %s", expr.ToString());
}

} // namespace duckdb
