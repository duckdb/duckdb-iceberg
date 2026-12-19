#include "planning/pruning/iceberg_predicate.hpp"

#include "common/iceberg_math.hpp"
#include "common/iceberg_hash.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/types/variant_iterator.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/filter/constant_filter.hpp"
#include "duckdb/planner/filter/conjunction_filter.hpp"
#include "duckdb/planner/filter/null_filter.hpp"
#include "duckdb/planner/filter/in_filter.hpp"
#include "duckdb/planner/filter/optional_filter.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/geometry_stats.hpp"

namespace duckdb {

namespace {

struct BoundExpressionReplacer : public LogicalOperatorVisitor {
public:
	BoundExpressionReplacer(const Value &val) : val(val) {
	}

public:
	unique_ptr<Expression> VisitReplace(BoundReferenceExpression &expr, unique_ptr<Expression> *expr_ptr) override {
		if (expr.Index() != 0) {
			return nullptr;
		}
		auto &return_type = expr.GetReturnType();
		return make_uniq<BoundConstantExpression>(val.DefaultCastAs(return_type, true));
	}

public:
	const Value &val;
};

} // namespace

static bool IsNaN(const Value &value) {
	switch (value.type().id()) {
	case LogicalTypeId::FLOAT:
		return Value::IsNan(value.GetValue<float>());
	case LogicalTypeId::DOUBLE:
		return Value::IsNan(value.GetValue<double>());
	default:
		return false;
	}
}

static bool NaNMayMatch(const Value &constant, ExpressionType comparison_type, const IcebergPredicateStats &stats) {
	auto type_id = constant.type().id();
	if ((stats.has_nan && !*stats.has_nan) || (type_id != LogicalTypeId::FLOAT && type_id != LogicalTypeId::DOUBLE)) {
		return false;
	}
	switch (comparison_type) {
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return true;
	case ExpressionType::COMPARE_EQUAL:
		return IsNaN(constant);
	default:
		return false;
	}
}

struct IdentityTransformBounds {
	static bool CompareEqual(const Value &constant, const IcebergPredicateStats &stats) {
		return constant >= stats.lower_bound && constant <= stats.upper_bound;
	}
	static bool CompareLessThan(const Value &constant, const IcebergPredicateStats &stats) {
		return stats.lower_bound < constant;
	}
	static bool CompareLessThanOrEqual(const Value &constant, const IcebergPredicateStats &stats) {
		return stats.lower_bound <= constant;
	}
	static bool CompareGreaterThan(const Value &constant, const IcebergPredicateStats &stats) {
		return stats.upper_bound > constant;
	}
	static bool CompareGreaterThanOrEqual(const Value &constant, const IcebergPredicateStats &stats) {
		return stats.upper_bound >= constant;
	}
};

struct TruncateTransformBounds {
	static bool CompareEqual(const Value &constant, const IcebergPredicateStats &stats) {
		return constant >= stats.lower_bound && constant <= stats.upper_bound;
	}
	static bool CompareLessThan(const Value &constant, const IcebergPredicateStats &stats) {
		return stats.lower_bound <= constant;
	}
	static bool CompareLessThanOrEqual(const Value &constant, const IcebergPredicateStats &stats) {
		return stats.lower_bound <= constant;
	}
	static bool CompareGreaterThan(const Value &constant, const IcebergPredicateStats &stats) {
		return stats.upper_bound >= constant;
	}
	static bool CompareGreaterThanOrEqual(const Value &constant, const IcebergPredicateStats &stats) {
		return stats.upper_bound >= constant;
	}
};

struct BucketTransformBounds {
	static bool CompareEqual(const Value &constant, const IcebergPredicateStats &stats) {
		// ApplyTransform returns null for null inputs (Iceberg spec) and for
		// unsupported types; in both cases skip filtering (conservative).
		if (constant.IsNull()) {
			return true;
		}
		if (!stats.lower_bound || stats.lower_bound->IsNull()) {
			return true;
		}
		if (!stats.upper_bound || stats.upper_bound->IsNull()) {
			return true;
		}

		int32_t bucket_id = constant.GetValue<int32_t>();
		int32_t lower_bucket = stats.lower_bound->GetValue<int32_t>();
		int32_t upper_bucket = stats.upper_bound->GetValue<int32_t>();
		return (bucket_id >= lower_bucket && bucket_id <= upper_bucket);
	}
	static bool CompareLessThan(const Value &constant, const IcebergPredicateStats &stats) {
		// Bucket transform doesn't preserve order, so we can't filter on <
		return true;
	}
	static bool CompareLessThanOrEqual(const Value &constant, const IcebergPredicateStats &stats) {
		// Bucket transform doesn't preserve order, so we can't filter on <=
		return true;
	}
	static bool CompareGreaterThan(const Value &constant, const IcebergPredicateStats &stats) {
		// Bucket transform doesn't preserve order, so we can't filter on >
		return true;
	}
	static bool CompareGreaterThanOrEqual(const Value &constant, const IcebergPredicateStats &stats) {
		// Bucket transform doesn't preserve order, so we can't filter on >=
		return true;
	}
};

template <class TRANSFORM>
static bool MatchBoundsConstantTemplated(const Value &constant, ExpressionType comparison_type,
                                         const IcebergPredicateStats &stats, const IcebergTransform &transform,
                                         bool adjust_legacy_time = false) {
	if (constant.IsNull()) {
		switch (comparison_type) {
		case ExpressionType::COMPARE_DISTINCT_FROM:
			return stats.has_not_null && !stats.BoundsAreNull();
		case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
			return stats.has_null;
		default:
			//! Ordinary comparisons with NULL are never true.
			return false;
		}
	}

	auto constant_value = transform.ApplyTransform(constant);
	if (constant_value.IsNull()) {
		//! Comparison with NULL is never true here
		return false;
	}

	if (stats.BoundsAreNull() || !stats.has_not_null) {
		// Explicit NULL partition bounds or null counts prove every value NULL.
		// Only IS DISTINCT FROM can match a non-NULL constant.
		D_ASSERT(comparison_type != ExpressionType::OPERATOR_IS_NOT_NULL);
		D_ASSERT(comparison_type != ExpressionType::OPERATOR_IS_NULL);
		return comparison_type == ExpressionType::COMPARE_DISTINCT_FROM;
	}

	if (!stats.upper_bound || !stats.lower_bound) {
		// we do not have upper or lower bounds, assume the file matches.
		return true;
	}

	if (NaNMayMatch(constant_value, comparison_type, stats)) {
		// bounds exclude NaN, but the file may hold NaN rows that match the comparison.
		return true;
	}

	// As in Iceberg's fixInclusiveTimeProjection, older writers could assign a negative period to the next
	// partition. Equality can match either partition, and an upper limit must include the later one.
	if (adjust_legacy_time) {
		auto period = IntegerValue::Get(constant_value);
		if (period < 0) {
			switch (comparison_type) {
			case ExpressionType::COMPARE_EQUAL:
				return TRANSFORM::CompareEqual(constant_value, stats) ||
				       TRANSFORM::CompareEqual(Value::INTEGER(period + 1), stats);
			case ExpressionType::COMPARE_LESSTHAN:
			case ExpressionType::COMPARE_LESSTHANOREQUALTO:
				constant_value = Value::INTEGER(period + 1);
				break;
			default:
				break;
			}
		}
	}

	switch (comparison_type) {
	case ExpressionType::COMPARE_EQUAL:
		return TRANSFORM::CompareEqual(constant_value, stats);
	case ExpressionType::COMPARE_GREATERTHAN:
		return TRANSFORM::CompareGreaterThan(constant_value, stats);
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return TRANSFORM::CompareGreaterThanOrEqual(constant_value, stats);
	case ExpressionType::COMPARE_LESSTHAN:
		return TRANSFORM::CompareLessThan(constant_value, stats);
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return TRANSFORM::CompareLessThanOrEqual(constant_value, stats);
	default:
		//! Conservative approach: we don't know, so we just say it's not filtered out
		return true;
	}
}

//! Inclusive evaluation: true if any value represented by the bounds might satisfy the comparison.
static bool MatchBoundsConstant(const Value &constant, ExpressionType comparison_type,
                                const IcebergPredicateStats &stats, const IcebergTransform &transform) {
	switch (transform.Type()) {
	case IcebergTransformType::IDENTITY:
		return MatchBoundsConstantTemplated<IdentityTransformBounds>(constant, comparison_type, stats, transform);
	case IcebergTransformType::BUCKET:
		return MatchBoundsConstantTemplated<BucketTransformBounds>(constant, comparison_type, stats, transform);
	case IcebergTransformType::TRUNCATE:
		return MatchBoundsConstantTemplated<TruncateTransformBounds>(constant, comparison_type, stats, transform);
	case IcebergTransformType::YEAR:
		return MatchBoundsConstantTemplated<TruncateTransformBounds>(constant, comparison_type, stats, transform, true);
	case IcebergTransformType::MONTH:
		return MatchBoundsConstantTemplated<TruncateTransformBounds>(constant, comparison_type, stats, transform, true);
	case IcebergTransformType::DAY:
		// day(DATE) directly stores the epoch day and has no rounding step.
		return MatchBoundsConstantTemplated<TruncateTransformBounds>(constant, comparison_type, stats, transform,
		                                                             constant.type().id() != LogicalTypeId::DATE);
	case IcebergTransformType::HOUR:
		return MatchBoundsConstantTemplated<TruncateTransformBounds>(constant, comparison_type, stats, transform, true);
	case IcebergTransformType::VOID_TRANSFORM:
		return true;
	default:
		throw InvalidConfigurationException("Transform '%s' not implemented", transform.RawType());
	}
}

//! Identity keeps the source value, so the predicate applies to the bounds unchanged - no projection.
static bool StrictMatchIdentityBounds(const Value &constant, ExpressionType comparison_type,
                                      const IcebergPredicateStats &stats) {
	D_ASSERT(stats.lower_bound);
	D_ASSERT(stats.upper_bound);
	//! File bounds exclude NaNs, which DuckDB orders above every other value.
	bool may_have_nan =
	    (stats.lower_bound->type().IsFloating() || constant.type().IsFloating()) && (!stats.has_nan || *stats.has_nan);
	switch (comparison_type) {
	case ExpressionType::COMPARE_EQUAL:
		return *stats.lower_bound == constant && *stats.upper_bound == constant && (!may_have_nan || IsNaN(constant));
	case ExpressionType::COMPARE_GREATERTHAN:
		return *stats.lower_bound > constant;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return *stats.lower_bound >= constant;
	case ExpressionType::COMPARE_LESSTHAN:
		return !may_have_nan && *stats.upper_bound < constant;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return *stats.upper_bound <= constant && (!may_have_nan || IsNaN(constant));
	default:
		return false;
	}
}

static bool IsTemporalTransform(const IcebergTransform &transform) {
	switch (transform.Type()) {
	case IcebergTransformType::YEAR:
	case IcebergTransformType::MONTH:
	case IcebergTransformType::DAY:
	case IcebergTransformType::HOUR:
		return true;
	default:
		return false;
	}
}

//! Strict projection as in Java's ProjectionUtil.*Strict: compare strictly, nudging <= and >= constants one unit.
//! Binding gives a direct column comparison's constant the column's type, so one unit is the column's resolution.
static bool StrictProjectBounds(const Value &constant, ExpressionType comparison_type,
                                const IcebergPredicateStats &stats, const IcebergTransform &transform) {
	D_ASSERT(stats.lower_bound && stats.upper_bound);
	bool test_upper_bound;
	//! Nudge the constant by this many units of its type before transforming it.
	int step = 0;
	switch (comparison_type) {
	case ExpressionType::COMPARE_LESSTHAN: // c <  T  ->  upper < t(T)
		test_upper_bound = true;
		break;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO: // c <= T  ->  upper < t(T + 1)
		test_upper_bound = true;
		step = 1;
		break;
	case ExpressionType::COMPARE_GREATERTHAN: // c >  T  ->  lower > t(T)
		test_upper_bound = false;
		break;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO: // c >= T  ->  lower > t(T - 1)
		test_upper_bound = false;
		step = -1;
		break;
	default:
		return false;
	}
	auto &bound = test_upper_bound ? *stats.upper_bound : *stats.lower_bound;

	Value stepped;
	const Value *literal = &constant;
	if (step != 0 && (step > 0 ? IcebergTryIncrement(constant, stepped) : IcebergTryDecrement(constant, stepped))) {
		literal = &stepped;
	}

	auto projected = transform.ApplyTransform(*literal);
	if (projected.IsNull()) {
		return false;
	}
	if (!test_upper_bound && IsTemporalTransform(transform)) {
		if (projected.type().id() != LogicalTypeId::INTEGER) {
			return false;
		}
		auto projected_value = projected.GetValue<int32_t>();
		if (projected_value <= 0) {
			//! Old writers (and DuckDB before #1633) rounded pre-1970 values toward zero, so as in Java's
			//! fixStrictTimeProjection, > and >= compare against the next partition value.
			projected = Value::INTEGER(projected_value + 1);
		}
	}
	return test_upper_bound ? bound < projected : bound > projected;
}

//! Strict counterpart to MatchBoundsConstant: true only when every row satisfies the comparison.
static bool StrictMatchBoundsConstant(const Value &constant, ExpressionType comparison_type,
                                      const IcebergPredicateStats &stats, const IcebergTransform &transform) {
	if (constant.IsNull() || stats.BoundsAreNull() || !stats.lower_bound || !stats.upper_bound || stats.has_null) {
		return false;
	}
	switch (transform.Type()) {
	case IcebergTransformType::IDENTITY:
		return StrictMatchIdentityBounds(constant, comparison_type, stats);
	case IcebergTransformType::TRUNCATE:
	case IcebergTransformType::YEAR:
	case IcebergTransformType::MONTH:
	case IcebergTransformType::DAY:
	case IcebergTransformType::HOUR:
		break;
	default:
		return false;
	}
	if (comparison_type == ExpressionType::COMPARE_EQUAL) {
		//! Equality is covered when both inequalities hold: the transform separates the constant from its
		//! neighbours, as with day(DATE) or truncate[1] on an integer or decimal.
		return StrictProjectBounds(constant, ExpressionType::COMPARE_GREATERTHANOREQUALTO, stats, transform) &&
		       StrictProjectBounds(constant, ExpressionType::COMPARE_LESSTHANOREQUALTO, stats, transform);
	}
	return StrictProjectBounds(constant, comparison_type, stats, transform);
}

static bool MatchBoundsIsNullFilter(const IcebergPredicateStats &stats) {
	return stats.has_null == true;
}

static bool MatchBoundsIsNotNullFilter(const IcebergPredicateStats &stats) {
	return stats.has_not_null == true;
}

//! variant_comparator keys start with a byte that ranks the value's type (all numbers share one rank)
static bool SameVariantTypeRank(const Value &key, const Value &other_key) {
	if (key.type().id() != LogicalTypeId::BLOB || other_key.type().id() != LogicalTypeId::BLOB) {
		return true;
	}
	auto &a = StringValue::Get(key);
	auto &b = StringValue::Get(other_key);
	return !a.empty() && !b.empty() && a[0] == b[0];
}

static bool TryEvaluateVariantScalarBound(ClientContext &context, const Expression &expr, Value &result) {
	auto &comparator = expr.Cast<BoundFunctionExpression>();
	D_ASSERT(comparator.Function().GetName() == "variant_comparator");
	D_ASSERT(comparator.GetChildren().size() == 1);

	Value bound;
	if (!ExpressionExecutor::TryEvaluateScalar(context, *comparator.GetChildren()[0], bound) || bound.IsNull()) {
		return false;
	}
	D_ASSERT(bound.type().id() == LogicalTypeId::VARIANT);
	Vector bound_vector(bound, count_t(1));
	VariantIterator iterator(bound_vector);
	switch (iterator.Root(0).GetTypeId()) {
	case LogicalTypeId::SQLNULL:
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::LIST:
		// Missing fields and reconstructed containers are not scalar bounds.
		return false;
	default:
		return ExpressionExecutor::TryEvaluateScalar(context, expr, result);
	}
}

bool MatchVariantBounds(ClientContext &context, ExpressionType comparison_type, const Expression &left,
                        const Expression &right, const IcebergPredicateStats &stats,
                        const IcebergTransform &transform) {
	if (comparison_type == ExpressionType::COMPARE_GREATERTHAN ||
	    comparison_type == ExpressionType::COMPARE_GREATERTHANOREQUALTO) {
		// Iceberg uses the same primitive bounds for a scalar and for the elements of an array.
		// An ARRAY variant sorts after every primitive, so it may match even when its elements do not.
		// Without the field's actual type, these bounds cannot rule out either comparison.
		return true;
	}
	if (!stats.lower_bound || !stats.upper_bound) {
		return true;
	}
	BoundExpressionReplacer lower_replacer(*stats.lower_bound);
	BoundExpressionReplacer upper_replacer(*stats.upper_bound);
	auto lower_copy = left.Copy();
	auto upper_copy = left.Copy();
	lower_replacer.VisitExpression(&lower_copy);
	upper_replacer.VisitExpression(&upper_copy);

	Value right_constant;
	if (!ExpressionExecutor::TryEvaluateScalar(context, right, right_constant)) {
		return true;
	}
	if (right_constant.IsNull()) {
		//! IS [NOT] DISTINCT FROM NULL is a null test, which the bounds of the field cannot answer
		return true;
	}

	Value transformed_lower_bound;
	Value transformed_upper_bound;
	if (!TryEvaluateVariantScalarBound(context, *lower_copy, transformed_lower_bound)) {
		return true;
	}
	if (!TryEvaluateVariantScalarBound(context, *upper_copy, transformed_upper_bound)) {
		return true;
	}
	if (transformed_lower_bound.IsNull() || transformed_upper_bound.IsNull()) {
		//! The bounds have no entry for this path, so nothing is known about its values
		return true;
	}
	if (!SameVariantTypeRank(transformed_lower_bound, right_constant) ||
	    !SameVariantTypeRank(transformed_upper_bound, right_constant)) {
		//! Bounds of another type say nothing about values of the filtered type
		return true;
	}
	IcebergPredicateStats transformed_stats(stats);
	transformed_stats.lower_bound = transformed_lower_bound;
	transformed_stats.upper_bound = transformed_upper_bound;

	return MatchBoundsConstant(right_constant, comparison_type, transformed_stats, transform);
}

static bool IsDirectReference(const Expression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_REF:
	case ExpressionClass::BOUND_COLUMN_REF:
		return true;
	default: {
		return false;
	}
	}
}

static bool IsVariantExtract(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &variant_extract = expr.Cast<BoundFunctionExpression>();
	if (variant_extract.Function().GetName() != "variant_extract") {
		return false;
	}
	if (variant_extract.GetChildren().empty()) {
		return false;
	}
	return true;
}

static bool IsVariantReference(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &variant_comparator_func = expr.Cast<BoundFunctionExpression>();
	if (variant_comparator_func.Function().GetName() != "variant_comparator") {
		return false;
	}
	if (variant_comparator_func.GetChildren().size() != 1) {
		return false;
	}

	reference<const Expression> current_expr(*variant_comparator_func.GetChildren()[0]);
	while (IsVariantExtract(current_expr)) {
		auto &func = current_expr.get().Cast<BoundFunctionExpression>();
		current_expr = *func.GetChildren()[0];
	}
	return IsDirectReference(current_expr);
}

static IcebergMetricsMatch InclusiveOnly(bool any_row_could_match) {
	return any_row_could_match ? IcebergMetricsMatch::ROWS_MIGHT_MATCH : IcebergMetricsMatch::ROWS_CANNOT_MATCH;
}

static IcebergMetricsMatch WithoutStrictMatch(IcebergMetricsMatch pushdown) {
	return pushdown == IcebergMetricsMatch::ROWS_MUST_MATCH ? IcebergMetricsMatch::ROWS_MIGHT_MATCH : pushdown;
}

static optional<LogicalType> FindFilteredColumnType(const Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
		auto &ref = expr.Cast<BoundReferenceExpression>();
		if (ref.Index() == 0) {
			return ref.GetReturnType();
		}
		return nullopt;
	}
	optional<LogicalType> result;
	ExpressionIterator::EnumerateChildren(expr, [&result](const Expression &child) {
		if (!result) {
			result = FindFilteredColumnType(child);
		}
	});
	return result;
}

static IcebergMetricsMatch MatchComparison(const Value &constant, ExpressionType comparison_type,
                                           const IcebergPredicateStats &stats, const IcebergTransform &transform,
                                           bool evaluate_strict) {
	if (!MatchBoundsConstant(constant, comparison_type, stats, transform)) {
		return IcebergMetricsMatch::ROWS_CANNOT_MATCH;
	}
	if (comparison_type == ExpressionType::COMPARE_NOTEQUAL) {
		//! Assumes equal bounds with no NULLs mean every row holds that value
		return StrictMatchBoundsConstant(constant, ExpressionType::COMPARE_EQUAL, stats, transform)
		           ? IcebergMetricsMatch::ROWS_CANNOT_MATCH
		           : IcebergMetricsMatch::ROWS_MIGHT_MATCH;
	}
	return evaluate_strict && StrictMatchBoundsConstant(constant, comparison_type, stats, transform)
	           ? IcebergMetricsMatch::ROWS_MUST_MATCH
	           : IcebergMetricsMatch::ROWS_MIGHT_MATCH;
}

static IcebergMetricsMatch MatchBoundsExpression(ClientContext &context, const unique_ptr<Expression> &expr_p,
                                                 const IcebergPredicateStats &stats, const IcebergTransform &transform,
                                                 bool evaluate_strict) {
	auto &expr = *expr_p;
	if (BoundComparisonExpression::IsComparison(expr)) {
		auto &compare_expr = expr.Cast<BoundFunctionExpression>();
		auto comparison_type = compare_expr.GetExpressionType();
		auto &left = BoundComparisonExpression::Left(compare_expr);
		auto &right = BoundComparisonExpression::Right(compare_expr);
		const bool right_is_const = right.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT;
		const bool left_is_const = left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT;

		const bool left_is_ref = IsDirectReference(left);
		const bool right_is_ref = IsDirectReference(right);

		const bool is_identity = transform.Type() == IcebergTransformType::IDENTITY;

		if (right_is_const && left_is_const) {
			return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
		} else if (right_is_const) {
			if (left_is_ref) {
				auto &constant = right.Cast<BoundConstantExpression>().GetValue();
				return MatchComparison(constant, comparison_type, stats, transform, evaluate_strict);
			} else if (is_identity && IsVariantReference(left)) {
				return InclusiveOnly(MatchVariantBounds(context, comparison_type, left, right, stats, transform));
			}
		} else if (left_is_const) {
			if (right_is_ref) {
				auto &constant = left.Cast<BoundConstantExpression>().GetValue();
				return MatchComparison(constant, FlipComparisonExpression(comparison_type), stats, transform,
				                       evaluate_strict);
			} else if (is_identity && IsVariantReference(right)) {
				return InclusiveOnly(MatchVariantBounds(context, FlipComparisonExpression(comparison_type), right, left,
				                                        stats, transform));
			}
		}
		return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
	}

	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_CONJUNCTION: {
		auto &conjunction = expr.Cast<BoundConjunctionExpression>();
		if (conjunction.GetExpressionType() == ExpressionType::CONJUNCTION_OR) {
			//! OR can't match when no child can, and must match when one child must
			auto result = IcebergMetricsMatch::ROWS_CANNOT_MATCH;
			for (auto &child : conjunction.GetChildren()) {
				auto child_result = MatchBoundsExpression(context, child, stats, transform, evaluate_strict);
				if (child_result == IcebergMetricsMatch::ROWS_MUST_MATCH) {
					return IcebergMetricsMatch::ROWS_MUST_MATCH;
				}
				if (child_result == IcebergMetricsMatch::ROWS_MIGHT_MATCH) {
					result = IcebergMetricsMatch::ROWS_MIGHT_MATCH;
				}
			}
			return result;
		}
		if (conjunction.GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
			return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
		}
		auto result = IcebergMetricsMatch::ROWS_MUST_MATCH;
		for (auto &child : conjunction.GetChildren()) {
			auto child_result = MatchBoundsExpression(context, child, stats, transform, evaluate_strict);
			if (child_result == IcebergMetricsMatch::ROWS_CANNOT_MATCH) {
				return IcebergMetricsMatch::ROWS_CANNOT_MATCH;
			}
			if (child_result == IcebergMetricsMatch::ROWS_MIGHT_MATCH) {
				result = IcebergMetricsMatch::ROWS_MIGHT_MATCH;
			}
		}
		return result;
	}
	case ExpressionClass::BOUND_OPERATOR: {
		auto &bound_operator_expr = expr.Cast<BoundOperatorExpression>();
		switch (expr.GetExpressionType()) {
		case ExpressionType::OPERATOR_IS_NULL:
		case ExpressionType::OPERATOR_IS_NOT_NULL: {
			//! Expressions can be arbitrarily complex, and we currently only support IS NULL/IS NOT NULL checks against
			//! the column itself, i.e. where the expression is a BOUND_OPERATOR with type OPERATOR_IS_NULL/_IS_NOT_NULL
			//! with a single child expression of type BOUND_REF.
			//!
			//! See duckdb/duckdb-iceberg#464
			if (bound_operator_expr.GetChildren().size() != 1 ||
			    !IsDirectReference(*bound_operator_expr.GetChildren()[0])) {
				//! We can't evaluate expressions that aren't direct column references
				return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
			}
			//! As Java's StrictEvalVisitor: IS NULL holds for every row when the column holds only NULLs, IS NOT NULL
			//! when it holds none. A live partition value or the file's null counts can prove either case.
			if (expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL) {
				if (!MatchBoundsIsNullFilter(stats)) {
					return IcebergMetricsMatch::ROWS_CANNOT_MATCH;
				}
				return stats.has_not_null || !evaluate_strict ? IcebergMetricsMatch::ROWS_MIGHT_MATCH
				                                              : IcebergMetricsMatch::ROWS_MUST_MATCH;
			}
			D_ASSERT(expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL);
			if (!MatchBoundsIsNotNullFilter(stats)) {
				return IcebergMetricsMatch::ROWS_CANNOT_MATCH;
			}
			return stats.has_null || !evaluate_strict ? IcebergMetricsMatch::ROWS_MIGHT_MATCH
			                                          : IcebergMetricsMatch::ROWS_MUST_MATCH;
		}
		case ExpressionType::COMPARE_IN: {
			if (bound_operator_expr.GetChildren().empty() ||
			    !IsDirectReference(*bound_operator_expr.GetChildren()[0])) {
				return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
			}
			for (idx_t i = 1; i < bound_operator_expr.GetChildren().size(); i++) {
				if (bound_operator_expr.GetChildren()[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
					return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
				}
				auto &value = bound_operator_expr.GetChildren()[i]->Cast<BoundConstantExpression>().GetValue();
				if (MatchBoundsConstant(value, ExpressionType::COMPARE_EQUAL, stats, transform)) {
					//! As Java's StrictEvalVisitor.in, only lower == upper == value proves every row; then no other
					//! value can match, so the first possible match decides.
					return evaluate_strict &&
					               StrictMatchBoundsConstant(value, ExpressionType::COMPARE_EQUAL, stats, transform)
					           ? IcebergMetricsMatch::ROWS_MUST_MATCH
					           : IcebergMetricsMatch::ROWS_MIGHT_MATCH;
				}
			}
			return IcebergMetricsMatch::ROWS_CANNOT_MATCH;
		}
		case ExpressionType::OPERATOR_NOT: {
			if (bound_operator_expr.GetChildren().size() != 1 ||
			    bound_operator_expr.GetChildren()[0]->GetExpressionType() != ExpressionType::COMPARE_IN) {
				return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
			}
			auto &in_children = bound_operator_expr.GetChildren()[0]->Cast<BoundOperatorExpression>().GetChildren();
			if (in_children.empty() || !IsDirectReference(*in_children[0])) {
				return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
			}
			for (idx_t i = 1; i < in_children.size(); i++) {
				if (in_children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
					return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
				}
				auto &value = in_children[i]->Cast<BoundConstantExpression>().GetValue();
				if (MatchComparison(value, ExpressionType::COMPARE_NOTEQUAL, stats, transform, false) ==
				    IcebergMetricsMatch::ROWS_CANNOT_MATCH) {
					return IcebergMetricsMatch::ROWS_CANNOT_MATCH;
				}
			}
			return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
		}
		default:
			return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
		}
	}
	case ExpressionClass::BOUND_FUNCTION: {
		if (stats.geometry_stats) {
			auto result = ExpressionFilter::CheckExpressionStatistics(expr, *stats.geometry_stats);
			return InclusiveOnly(result != FilterPropagateResult::FILTER_ALWAYS_FALSE);
		}

		auto &func = expr.Cast<BoundFunctionExpression>();
		if (func.Function().GetName() == OptionalFilterScalarFun::NAME && func.BindInfo()) {
			auto &data = func.BindInfo()->Cast<OptionalFilterFunctionData>();
			if (data.child_filter_expr) {
				return WithoutStrictMatch(
				    MatchBoundsExpression(context, data.child_filter_expr, stats, transform, evaluate_strict));
			}
			//! child filter wasn't populated (yet?) for some reason, just be conservative
			return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
		}
		if (func.Function().GetName() == SelectivityOptionalFilterScalarFun::NAME && func.BindInfo()) {
			auto &data = func.BindInfo()->Cast<SelectivityOptionalFilterFunctionData>();
			if (data.child_filter_expr) {
				return WithoutStrictMatch(
				    MatchBoundsExpression(context, data.child_filter_expr, stats, transform, evaluate_strict));
			}
			//! child filter wasn't populated (yet?) for some reason, just be conservative
			return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
		}
		if (transform.Type() != IcebergTransformType::IDENTITY) {
			return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
		}
		shared_ptr<BaseStatistics> column_stats;
		if (!stats.has_not_null || stats.BoundsAreNull()) {
			//! Counts or an explicit NULL identity partition prove every value NULL without usable bounds.
			auto column_type = FindFilteredColumnType(expr);
			if (!column_type) {
				return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
			}
			auto all_null_stats = BaseStatistics::CreateEmpty(*column_type);
			if (stats.has_null) {
				all_null_stats.SetHasNull();
			}
			column_stats = make_shared_ptr<BaseStatistics>(std::move(all_null_stats));
		} else {
			if (stats.HasMissingOrNullBounds()) {
				return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
			}
			auto column_type = FindFilteredColumnType(expr);
			if (!column_type) {
				return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
			}
			column_stats = stats.BuildColumnStats(*column_type);
		}
		if (!column_stats) {
			return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
		}
		auto result = ExpressionFilter::CheckExpressionStatistics(&context, expr, *column_stats);
		return InclusiveOnly(result != FilterPropagateResult::FILTER_ALWAYS_FALSE &&
		                     result != FilterPropagateResult::FILTER_FALSE_OR_NULL);
	}
	default:
		//! Conservative approach: we don't know what this is, just say it doesn't filter anything
		return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
	}
}

template <class T>
static void IncludeWrappedPartition(int32_t width, int64_t first_key, int64_t last_key, int64_t &lower,
                                    int64_t &upper) {
	D_ASSERT(!IsPowerOfTwo(width));
	const auto minimum = NumericLimits<T>::Minimum();
	auto wrapped = IcebergHash::TruncateInteger(minimum, width);
	if (wrapped < first_key || wrapped > last_key) {
		return;
	}
	lower = MinValue<int64_t>(lower, minimum);
	if (first_key == last_key) {
		// This key represents only the partial partition below the first representable multiple of width.
		upper = minimum - (minimum % width) - 1;
	}
}

static IcebergPredicateStats IntegerTruncateSourceBounds(const IcebergPredicateStats &stats, int32_t width) {
	auto first_key = stats.lower_bound->GetValue<int64_t>();
	auto last_key = stats.upper_bound->GetValue<int64_t>();
	IcebergPredicateStats result(stats);
	if (width > (1 << 30) && first_key <= NumericLimits<int32_t>::Maximum() &&
	    last_key >= NumericLimits<int32_t>::Minimum()) {
		// Older int writers could also overflow (value % width) + width for positive inputs at these widths.
		result.lower_bound.reset();
		result.upper_bound.reset();
		return result;
	}
	const bool is_bigint = stats.lower_bound->type().id() == LogicalTypeId::BIGINT ||
	                       stats.upper_bound->type().id() == LogicalTypeId::BIGINT;
	auto maximum = is_bigint ? NumericLimits<int64_t>::Maximum() : NumericLimits<int32_t>::Maximum();
	// An ordinary partition with key k contains values in [k, k + width - 1], clipped to the source type.
	auto lower = first_key;
	auto upper = MinValue<int64_t>(last_key, maximum - (width - 1)) + (width - 1);
	// A BIGINT partition tuple can still contain a wrapped INTEGER key after a column type promotion.
	IncludeWrappedPartition<int32_t>(width, first_key, last_key, lower, upper);
	if (is_bigint) {
		IncludeWrappedPartition<int64_t>(width, first_key, last_key, lower, upper);
	}
	auto type = is_bigint ? LogicalType::BIGINT : LogicalType::INTEGER;
	result.lower_bound = Value::Numeric(type, lower);
	result.upper_bound = Value::Numeric(type, upper);
	return result;
}

IcebergMetricsMatch IcebergPredicate::MatchBounds(ClientContext &context, const ExpressionFilter &filter,
                                                  const IcebergPredicateStats &stats, const IcebergTransform &transform,
                                                  bool evaluate_strict) {
	if (transform.Type() == IcebergTransformType::TRUNCATE && !IsPowerOfTwo(transform.GetTruncateWidth()) &&
	    !stats.HasMissingOrNullBounds()) {
		auto type = stats.lower_bound->type().id();
		if (type == LogicalTypeId::INTEGER || type == LogicalTypeId::BIGINT) {
			// A range comparison on partition keys can reverse the order at the signed minimum. Compare the
			// filter with the source values those keys can represent, for both inclusive and strict evaluation.
			auto bounds = IntegerTruncateSourceBounds(stats, NumericCast<int32_t>(transform.GetTruncateWidth()));
			return MatchBoundsExpression(context, filter.expr, bounds, IcebergTransform::Identity(), evaluate_strict);
		}
	}
	return MatchBoundsExpression(context, filter.expr, stats, transform, evaluate_strict);
}

} // namespace duckdb
