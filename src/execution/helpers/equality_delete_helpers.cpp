#include "execution/operator/iceberg_delete_state.hpp"

#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/function/scalar/struct_utils.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/constant_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "iceberg_options.hpp"

namespace duckdb {

//! Whether a physical-filter expression is built purely from equality-delete forms, i.e. `col = const`,
//! `col IN (const, ...)`, `col IS NULL`, and AND/OR of those. `col IN (...)` and `col = c1 OR ...` can leave such a
//! physical filter behind even though they also push down as a scan filter; recognizing it here keeps that delete on
//! the equality-delete path. Anything else (ranges, functions, arbitrary expressions) disqualifies.
static bool ExpressionIsEqualityDeleteForm(const Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	    expr.GetExpressionType() == ExpressionType::COMPARE_EQUAL) {
		auto &comparison = expr.Cast<BoundFunctionExpression>();
		auto &left = BoundComparisonExpression::Left(comparison);
		auto &right = BoundComparisonExpression::Right(comparison);
		//! Exactly one side must be a constant (the other is the column expression).
		return (left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) !=
		       (right.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT);
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR &&
	    expr.GetExpressionType() == ExpressionType::COMPARE_IN) {
		auto &op = expr.Cast<BoundOperatorExpression>();
		auto &children = op.GetChildren();
		if (children.size() < 2 || children[0]->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
			return false;
		}
		for (idx_t i = 1; i < children.size(); i++) {
			if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
				return false;
			}
		}
		return true;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR &&
	    expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL) {
		auto &children = expr.Cast<BoundOperatorExpression>().GetChildren();
		return children.size() == 1 && children[0]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
		auto &conjunction = expr.Cast<BoundConjunctionExpression>();
		for (auto &child : conjunction.GetChildren()) {
			if (!ExpressionIsEqualityDeleteForm(*child)) {
				return false;
			}
		}
		return true;
	}
	return false;
}

static bool HasUnsupportedEqualityDeleteInput(PhysicalOperator &plan) {
	if (plan.children.size() > 1) {
		return true;
	}
	if (plan.type == PhysicalOperatorType::FILTER) {
		auto &filter = plan.Cast<PhysicalFilter>();
		//! The DELETE predicate can leave a physical filter behind even when it is a pure equality form
		//! (`col IN (...)` / `col = c1 OR ...` also push down as a scan filter). Such a filter must not
		//! disqualify writing an equality delete; anything else does.
		if (!ExpressionIsEqualityDeleteForm(*filter.expression)) {
			return true;
		}
	}
	for (auto &child : plan.children) {
		if (HasUnsupportedEqualityDeleteInput(child.get())) {
			return true;
		}
	}
	return false;
}

namespace {

static bool TryGetColumnPath(const Expression &expr, vector<Identifier> &column_path);

static bool TryGetFunctionColumnPath(const BoundFunctionExpression &function, vector<Identifier> &column_path) {
	idx_t child_index;
	if (!TryGetStructExtractChildIndex(function, child_index) || function.GetChildren().empty()) {
		return false;
	}
	auto &base = *function.GetChildren()[0];
	if (!TryGetColumnPath(base, column_path) || base.GetReturnType().id() != LogicalTypeId::STRUCT ||
	    child_index >= StructType::GetChildCount(base.GetReturnType())) {
		return false;
	}
	//! Recurse into the base first so nested extracts produce a root-to-leaf field path.
	column_path.push_back(StructType::GetChildName(base.GetReturnType(), child_index));
	return true;
}

static bool TryGetOperatorColumnPath(const BoundOperatorExpression &struct_extract, vector<Identifier> &column_path) {
	auto &children = struct_extract.GetChildren();
	if (children.size() != 2 || children[1]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return false;
	}
	auto &field_value = children[1]->Cast<BoundConstantExpression>().GetValue();
	if (field_value.IsNull() || field_value.type().id() != LogicalTypeId::VARCHAR ||
	    !TryGetColumnPath(*children[0], column_path)) {
		return false;
	}

	auto remaining_fields = QualifiedName::ParseComponents(field_value.GetValue<string>());
	//! A STRUCT_EXTRACT operator can encode more than one remaining field in its constant.
	for (auto &field : remaining_fields) {
		column_path.push_back(std::move(field));
	}
	return !remaining_fields.empty();
}

static bool TryGetColumnPath(const Expression &expr, vector<Identifier> &column_path) {
	switch (expr.GetExpressionType()) {
	case ExpressionType::BOUND_REF:
	case ExpressionType::BOUND_COLUMN_REF:
		return true;
	case ExpressionType::STRUCT_EXTRACT:
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR) {
			return TryGetOperatorColumnPath(expr.Cast<BoundOperatorExpression>(), column_path);
		}
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
			return TryGetFunctionColumnPath(expr.Cast<BoundFunctionExpression>(), column_path);
		}
		return false;
	case ExpressionType::BOUND_FUNCTION:
		return TryGetFunctionColumnPath(expr.Cast<BoundFunctionExpression>(), column_path);
	default:
		return false;
	}
}

static bool SetOrMatchColumnExpression(optional_ptr<const Expression> &column_expression, const Expression &candidate) {
	if (!column_expression) {
		column_expression = candidate;
		return true;
	}
	//! Every disjunct of an OR must reference the same column.
	return Expression::Equals(*column_expression, candidate);
}

//! Extract the (single) column expression a filter targets and the set of values it deletes, for the
//! supported forms: `col = c`, `col IN (c1, ...)`, `col IS NULL`, and `col = c1 OR col = c2 OR ...` (which may
//! nest IN / IS NULL). NULL constants in equality and IN expressions are dropped because those predicates do
//! not match NULL; only IS NULL contributes a NULL equality-delete key. Returns false for any other shape.
static bool TryGetEqualityDeleteValuesFromExpression(const Expression &expr,
                                                     optional_ptr<const Expression> &column_expression,
                                                     vector<Value> &values) {
	//! `col IN (...)` / `col = c1 OR ...` push down as an optional scan filter, wrapped in an
	//! optional-filter scalar function whose real predicate lives in the bind info. Unwrap it.
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &func = expr.Cast<BoundFunctionExpression>();
		if (func.Function().GetName() == OptionalFilterScalarFun::NAME && func.BindInfo()) {
			auto &data = func.BindInfo()->Cast<OptionalFilterFunctionData>();
			return data.child_filter_expr &&
			       TryGetEqualityDeleteValuesFromExpression(*data.child_filter_expr, column_expression, values);
		}
		if (func.Function().GetName() == SelectivityOptionalFilterScalarFun::NAME && func.BindInfo()) {
			auto &data = func.BindInfo()->Cast<SelectivityOptionalFilterFunctionData>();
			return data.child_filter_expr &&
			       TryGetEqualityDeleteValuesFromExpression(*data.child_filter_expr, column_expression, values);
		}
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	    expr.GetExpressionType() == ExpressionType::COMPARE_EQUAL) {
		auto &compare_expr = expr.Cast<BoundFunctionExpression>();
		auto &left = BoundComparisonExpression::Left(compare_expr);
		auto &right = BoundComparisonExpression::Right(compare_expr);
		optional_ptr<const Expression> column;
		optional_ptr<const Value> constant;
		if (right.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
			column = left;
			constant = right.Cast<BoundConstantExpression>().GetValue();
		} else if (left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
			column = right;
			constant = left.Cast<BoundConstantExpression>().GetValue();
		} else {
			return false;
		}
		if (!SetOrMatchColumnExpression(column_expression, *column)) {
			return false;
		}
		if (!constant->IsNull()) {
			values.push_back(*constant);
		}
		return true;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR &&
	    expr.GetExpressionType() == ExpressionType::COMPARE_IN) {
		auto &op = expr.Cast<BoundOperatorExpression>();
		auto &children = op.GetChildren();
		if (children.size() < 2 || !SetOrMatchColumnExpression(column_expression, *children[0])) {
			return false;
		}
		for (idx_t i = 1; i < children.size(); i++) {
			if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
				return false;
			}
			auto &value = children[i]->Cast<BoundConstantExpression>().GetValue();
			if (!value.IsNull()) {
				values.push_back(value);
			}
		}
		return true;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR &&
	    expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL) {
		auto &children = expr.Cast<BoundOperatorExpression>().GetChildren();
		if (children.size() != 1 || !SetOrMatchColumnExpression(column_expression, *children[0])) {
			return false;
		}
		values.emplace_back(children[0]->GetReturnType());
		return true;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION &&
	    expr.GetExpressionType() == ExpressionType::CONJUNCTION_OR) {
		auto &conjunction = expr.Cast<BoundConjunctionExpression>();
		for (auto &child : conjunction.GetChildren()) {
			if (!TryGetEqualityDeleteValuesFromExpression(*child, column_expression, values)) {
				return false;
			}
		}
		return !conjunction.GetChildren().empty();
	}
	return false;
}

} // namespace

vector<IcebergEqualityDeletePredicate>
IcebergDeleteAction::GetEqualityDeletePredicates(ClientContext &context, IcebergTableSchemaVersion &table,
                                                 PhysicalOperator &child_plan, PhysicalTableScan &scan) {
	//! Gated behind an explicit testing-only setting.
	Value setting_value;
	if (!context.TryGetCurrentSetting(ENABLE_EQUALITY_DELETES_CONFIG_VARIABLE, setting_value) ||
	    setting_value.IsNull() || !setting_value.GetValue<bool>()) {
		return {};
	}

	//! Equality-delete writing is only supported for v2 & v3, unpartitioned tables.
	//! v1 has no delete files, and v4 forbids writing new equality deletes.
	auto &table_metadata = table.table_info.GetMetadata();
	if (table_metadata.iceberg_version != 2 && table_metadata.iceberg_version != 3) {
		return {};
	}
	if (table_metadata.HasPartitionSpec() && table_metadata.GetLatestPartitionSpec().IsPartitioned()) {
		return {};
	}

	//! A join or an unsupported residual filter can narrow the rows beyond the target predicates.
	if (HasUnsupportedEqualityDeleteInput(child_plan)) {
		return {};
	}

	if (!scan.table_filters || scan.table_filters->HasMultiColumnFilters()) {
		return {};
	}

	auto &schema = table_metadata.GetLatestSchema();
	auto &columns = schema.columns;
	vector<IcebergEqualityDeletePredicate> equality_predicates;
	for (auto &filter_entry : scan.table_filters->ColumnFilters()) {
		auto column_key = filter_entry.GetIndex().GetIndex();
		auto &table_filter = filter_entry.Filter().Cast<ExpressionFilter>();
		auto &expr = *table_filter.expr;

		//! Accept equality predicates, IN lists, and IS NULL (including OR combinations); reject anything else.
		optional_ptr<const Expression> column_expression;
		vector<Value> raw_values;
		if (!TryGetEqualityDeleteValuesFromExpression(expr, column_expression, raw_values)) {
			return {};
		}
		if (!column_expression || raw_values.empty()) {
			//! e.g. `col IN (NULL)` - nothing to delete via equality; fall back to positional.
			return {};
		}
		vector<Identifier> column_path;
		if (!TryGetColumnPath(*column_expression, column_path)) {
			return {};
		}

		if (column_key >= scan.column_ids.size()) {
			return {};
		}
		auto &column_index = scan.column_ids[column_key];
		if (column_index.IsVirtualColumn()) {
			return {};
		}
		auto primary_index = column_index.GetPrimaryIndex();
		if (primary_index >= columns.size()) {
			return {};
		}
		optional_ptr<const IcebergColumnDefinition> column_definition = columns[primary_index].get();
		for (auto &child_name : column_path) {
			column_definition = column_definition->GetChild(child_name.GetIdentifierName());
			if (!column_definition) {
				return {};
			}
		}
		//! The same column referenced more than once is not a clean equality delete.
		for (auto &existing : equality_predicates) {
			if (existing.field_id == column_definition->id) {
				return {};
			}
		}
		IcebergEqualityDeletePredicate predicate;
		predicate.field_id = column_definition->id;
		predicate.column_name = column_definition->name;
		predicate.type = column_definition->type;
		for (auto &raw_value : raw_values) {
			if (raw_value.IsNull()) {
				predicate.values.push_back(Value(column_definition->type));
				continue;
			}
			string error_message;
			auto delete_value = raw_value.DefaultTryCastAs(column_definition->type, &error_message, true);
			if (!delete_value) {
				return {};
			}
			predicate.values.push_back(std::move(*delete_value));
		}
		equality_predicates.push_back(std::move(predicate));
	}

	//! The equality-delete file materializes the cross product of every column's value set. Cap it so a
	//! very large delete falls back to positional deletes instead of writing a huge equality-delete file.
	static constexpr idx_t MAX_EQUALITY_DELETE_ROWS = 4096;
	idx_t total_rows = 1;
	for (auto &predicate : equality_predicates) {
		total_rows *= predicate.values.size();
		if (total_rows > MAX_EQUALITY_DELETE_ROWS) {
			return {};
		}
	}
	return equality_predicates;
}

} // namespace duckdb
