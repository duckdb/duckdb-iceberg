#include "function/scan_planning/iceberg_row_filter.hpp"

#include "duckdb/optimizer/filter_combiner.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/expression_binder/where_binder.hpp"

namespace duckdb {

static void ValidateRowFilter(const ParsedExpression &expression) {
	switch (expression.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF:
	case ExpressionClass::CONSTANT:
	case ExpressionClass::CAST:
	case ExpressionClass::COMPARISON:
	case ExpressionClass::CONJUNCTION:
	case ExpressionClass::BETWEEN:
	case ExpressionClass::OPERATOR:
		break;
	default:
		throw BinderException("Iceberg row_filter supports comparisons, Boolean operators, IN and null checks; "
		                      "subqueries, parameters and function calls are not supported");
	}
	ParsedExpressionIterator::EnumerateChildren(expression,
	                                            [](const ParsedExpression &child) { ValidateRowFilter(child); });
}

unique_ptr<Expression> IcebergRowFilter::Bind(ClientContext &context, const string &sql, const LogicalType &schema) {
	auto expressions = Parser(context).ParseExpressionList(sql);
	if (expressions.size() != 1) {
		throw BinderException("Iceberg row_filter requires exactly one Boolean expression");
	}
	ValidateRowFilter(*expressions[0]);
	auto binder = Binder::CreateBinder(context);
	vector<Identifier> names;
	vector<LogicalType> types;
	for (auto &field : StructType::GetChildTypes(schema)) {
		names.push_back(field.first);
		types.push_back(field.second);
	}
	binder->bind_context.AddGenericBinding(binder->GenerateTableIndex(), "iceberg_row", names, types);
	WhereBinder expression_binder(*binder, context);
	auto result = expression_binder.Bind(expressions[0]);
	if (!result->IsConsistent()) {
		throw BinderException("Iceberg row_filter must be deterministic");
	}
	return result;
}

static void FoldRowFilterConstants(ClientContext &context, unique_ptr<Expression> &expr) {
	if (expr->IsFoldable()) {
		Value value;
		if (ExpressionExecutor::TryEvaluateScalar(context, *expr, value)) {
			expr = make_uniq<BoundConstantExpression>(std::move(value));
			return;
		}
	}
	ExpressionIterator::EnumerateChildren(
	    *expr, [&](unique_ptr<Expression> &child) { FoldRowFilterConstants(context, child); });
}

TableFilterSet IcebergRowFilter::TableFilters(ClientContext &context, const Expression &expression,
                                              const vector<ColumnIndex> &columns, bool &always_false) {
	auto prepared = expression.Copy();
	// SQL row filters are bound outside the optimizer, so fold their typed literal casts before asking
	// FilterCombiner to recognize OR and IN shapes.
	FoldRowFilterConstants(context, prepared);
	FilterCombiner combiner(context);
	always_false = false;
	vector<unique_ptr<Expression>> predicates;
	predicates.push_back(std::move(prepared));
	LogicalFilter::SplitPredicates(predicates);
	for (auto &predicate : predicates) {
		if (combiner.AddFilter(std::move(predicate)) == FilterResult::UNSATISFIABLE) {
			always_false = true;
			return TableFilterSet();
		}
	}
	vector<FilterPushdownResult> results;
	auto filters = combiner.GenerateTableScanFilters(columns, results);
	//! The optimizer pushes a direct NULL check through FilterCombiner::TryPushdownGenericExpression, which needs a
	//! LogicalGet. Bind the remaining NULL checks to the same single-column filters.
	combiner.GenerateFilters([&](unique_ptr<Expression> remaining) {
		auto op = remaining->GetExpressionType();
		if (op != ExpressionType::OPERATOR_IS_NULL && op != ExpressionType::OPERATOR_IS_NOT_NULL) {
			return;
		}
		auto &child = remaining->Cast<BoundOperatorExpression>().GetChildrenMutable()[0];
		if (child->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return;
		}
		auto &column = child->Cast<BoundColumnRefExpression>();
		if (column.Depth() != 0) {
			return;
		}
		auto index = column.Binding().column_index;
		child = make_uniq<BoundReferenceExpression>(child->GetReturnType(), 0ULL);
		filters.PushFilter(index, make_uniq<ExpressionFilter>(std::move(remaining)));
	});
	return filters;
}

} // namespace duckdb
