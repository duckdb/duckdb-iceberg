#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/copy_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "catalog/catalog_entry/table/iceberg_table.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "maintenance/maintenance_table_loader.hpp"
#include "function/iceberg_functions.hpp"
#include "maintenance/rewrite_data_files_operator.hpp"
#include "maintenance/rewrite_data_files_planner.hpp"
#include "execution/scan/iceberg_multi_file_reader.hpp"

#include <cmath>

namespace duckdb {

namespace {

constexpr int64_t MIN_TARGET_FILE_SIZE_BYTES = 100;

static int64_t ParseByteSizeNamedParameter(const Value &value, const char *parameter_name) {
	if (value.type().id() == LogicalTypeId::VARCHAR) {
		idx_t parsed_value;
		auto error = StringUtil::TryParseFormattedBytes(StringValue::Get(value), parsed_value);
		if (!error.empty()) {
			throw InvalidInputException("iceberg_rewrite_data_files: invalid '%s': %s", parameter_name, error);
		}
		if (parsed_value > static_cast<idx_t>(NumericLimits<int64_t>::Maximum())) {
			throw InvalidInputException("iceberg_rewrite_data_files: '%s' is too large", parameter_name);
		}
		return static_cast<int64_t>(parsed_value);
	}
	return value.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>();
}

//! A count bound as BIGINT would round a fractional argument (e.g. -0.4 becomes 0), so the original value is checked
//! for a finite whole number before it is narrowed.
static int64_t ParseWholeNumberNamedParameter(const Value &value, const char *parameter_name) {
	auto &type = value.type();
	bool is_whole = type.IsIntegral();
	if (type.id() == LogicalTypeId::DECIMAL) {
		// Converting to DOUBLE can discard fractional digits before we check them.
		auto scale_factor = Hugeint::POWERS_OF_TEN[DecimalType::GetScale(type)];
		is_whole = IntegralValue::Get(value) % scale_factor == 0;
	} else if (type.IsFloating()) {
		auto number = value.GetValue<double>();
		is_whole = std::isfinite(number) && std::floor(number) == number;
	}
	if (!is_whole) {
		throw InvalidInputException("iceberg_rewrite_data_files: '%s' must be a whole number, got %s", parameter_name,
		                            value.ToString());
	}
	return value.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>();
}

static RewriteDataFilesPlanInput ParseRewritePlanInput(ClientContext &context, TableFunctionBindInput &input) {
	RewriteDataFilesPlanInput result;
	result.table_name =
	    ResolveMaintenanceTableName(context, StringValue::Get(input.inputs[0]), "iceberg_rewrite_data_files");

	for (auto &kv : input.named_parameters) {
		auto opt = StringUtil::Lower(kv.first.GetIdentifierName());
		auto &val = kv.second;
		if (opt == "target_file_size_bytes") {
			auto target = ParseByteSizeNamedParameter(val, "target_file_size_bytes");
			if (target <= 0) {
				throw InvalidInputException(
				    "iceberg_rewrite_data_files: 'target_file_size_bytes' must be > 0 bytes, got %lld", target);
			}
			result.target_file_size_bytes = target;
		} else if (opt == "min_file_size_bytes") {
			auto min_size = ParseByteSizeNamedParameter(val, "min_file_size_bytes");
			if (min_size < 0) {
				throw InvalidInputException(
				    "iceberg_rewrite_data_files: 'min_file_size_bytes' must be >= 0 bytes, got %lld", min_size);
			}
			result.min_file_size_bytes = min_size;
		} else if (opt == "max_file_size_bytes") {
			auto max_size = ParseByteSizeNamedParameter(val, "max_file_size_bytes");
			if (max_size <= 0) {
				throw InvalidInputException(
				    "iceberg_rewrite_data_files: 'max_file_size_bytes' must be > 0 bytes, got %lld", max_size);
			}
			result.max_file_size_bytes = max_size;
		} else if (opt == "min_input_files") {
			auto value = val.GetValue<int64_t>();
			if (value < 1) {
				throw InvalidInputException("iceberg_rewrite_data_files: 'min_input_files' must be >= 1, got %lld",
				                            value);
			}
			result.min_input_files = value;
		} else if (opt == "max_files_to_rewrite") {
			if (val.IsNull()) {
				throw InvalidInputException("iceberg_rewrite_data_files: 'max_files_to_rewrite' cannot be NULL");
			}
			auto value = val.GetValue<int64_t>();
			if (value < 1) {
				throw InvalidInputException("iceberg_rewrite_data_files: 'max_files_to_rewrite' must be >= 1, got %lld",
				                            value);
			}
			result.max_files_to_rewrite = value;
		} else if (opt == "delete_file_threshold") {
			if (val.IsNull()) {
				throw InvalidInputException("iceberg_rewrite_data_files: 'delete_file_threshold' cannot be NULL");
			}
			auto value = ParseWholeNumberNamedParameter(val, "delete_file_threshold");
			if (value < 0) {
				throw InvalidInputException(
				    "iceberg_rewrite_data_files: 'delete_file_threshold' must be >= 0, got %lld", value);
			}
			result.delete_file_threshold = value;
		} else if (opt == "delete_ratio_threshold") {
			if (val.IsNull()) {
				throw InvalidInputException("iceberg_rewrite_data_files: 'delete_ratio_threshold' cannot be NULL");
			}
			auto value = val.GetValue<double>();
			//! Also rejects NaN.
			if (!(value > 0 && value <= 1)) {
				throw InvalidInputException(
				    "iceberg_rewrite_data_files: 'delete_ratio_threshold' must be > 0 and <= 1, got %s",
				    val.ToString());
			}
			result.delete_ratio_threshold = value;
		} else if (opt == "rewrite_all") {
			result.rewrite_all = BooleanValue::Get(val);
		} else if (opt == "output_spec_id") {
			if (val.IsNull()) {
				throw InvalidInputException("iceberg_rewrite_data_files: 'output_spec_id' cannot be NULL");
			}
			result.output_spec_id = val.GetValue<int32_t>();
		}
	}
	if (result.min_file_size_bytes && result.max_file_size_bytes &&
	    result.min_file_size_bytes.value() > result.max_file_size_bytes.value()) {
		throw InvalidInputException(
		    "iceberg_rewrite_data_files: 'min_file_size_bytes' (%lld) must be <= 'max_file_size_bytes' (%lld)",
		    result.min_file_size_bytes.value(), result.max_file_size_bytes.value());
	}
	//! When the caller sets the target, compare it with any explicit threshold. Defaults are 75% and 180%
	//! of the target, so an omitted threshold cannot violate the Spark ordering.
	if (result.target_file_size_bytes) {
		auto target = result.target_file_size_bytes.value();
		auto min_size = result.min_file_size_bytes ? result.min_file_size_bytes.value() : (target * 3) / 4;
		auto max_size = result.max_file_size_bytes ? result.max_file_size_bytes.value() : (target * 9) / 5;
		if (target <= min_size) {
			throw InvalidInputException("iceberg_rewrite_data_files: 'target_file_size_bytes' (%lld) must be > "
			                            "'min_file_size_bytes' (%lld)",
			                            target, min_size);
		}
		if (target >= max_size) {
			throw InvalidInputException("iceberg_rewrite_data_files: 'target_file_size_bytes' (%lld) must be < "
			                            "'max_file_size_bytes' (%lld)",
			                            target, max_size);
		}
	}
	return result;
}

static unique_ptr<LogicalOperator> RewriteDataFilesBindOperator(ClientContext &context, TableFunctionBindInput &input,
                                                                TableIndex bind_index,
                                                                vector<Identifier> &return_names) {
	if (!input.binder) {
		throw InternalException("iceberg_rewrite_data_files: bind_operator called without a binder");
	}
	auto plan_input = ParseRewritePlanInput(context, input);
	input.binder->SetAlwaysRequireRebind();
	auto plan = PlanRewrite(context, plan_input);

	auto result = make_uniq<LogicalRewriteDataFiles>(bind_index.index, std::move(plan));
	if (!result->plan.selected_candidates.empty()) {
		result->children.push_back(BindCandidateCopy(*input.binder, result->plan));
	}

	return_names = {"rewritten_data_files_count", "added_data_files_count", "rewritten_bytes_count",
	                "failed_data_files_count", "removed_delete_files_count"};
	return std::move(result);
}

} // namespace

TableFunctionSet IcebergFunctions::GetIcebergRewriteDataFilesFunction() {
	TableFunctionSet function_set("iceberg_rewrite_data_files");
	TableFunction function("iceberg_rewrite_data_files",
	                       FunctionSignature().AddPositionalOnly("table_name", LogicalType::VARCHAR), nullptr);
	function.bind_operator = RewriteDataFilesBindOperator;
	function.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("target_file_size_bytes", LogicalType::ANY)
		    .Add("min_file_size_bytes", LogicalType::ANY)
		    .Add("max_file_size_bytes", LogicalType::ANY)
		    .Add("min_input_files", LogicalType::BIGINT)
		    .Add("max_files_to_rewrite", LogicalType::BIGINT)
		    .Add("delete_file_threshold", LogicalType::ANY)
		    .Add("delete_ratio_threshold", LogicalType::DOUBLE)
		    .Add("rewrite_all", LogicalType::BOOLEAN)
		    .Add("output_spec_id", LogicalType::INTEGER);
	});
	function_set.AddFunction(function);
	return function_set;
}

} // namespace duckdb
