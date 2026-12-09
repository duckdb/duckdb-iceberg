#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/planner/binder.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "function/iceberg_functions.hpp"
#include "maintenance/maintenance_options.hpp"
#include "maintenance/maintenance_table_loader.hpp"
#include "maintenance/rewrite_position_delete_files_operator.hpp"
#include "maintenance/rewrite_position_delete_files_planner.hpp"

namespace duckdb {

namespace {

void ThrowIfNull(const Value &value, const char *parameter_name) {
	if (value.IsNull()) {
		throw InvalidInputException("%s: '%s' cannot be NULL", REWRITE_POSITION_DELETE_FILES_NAME, parameter_name);
	}
}

RewritePositionDeleteFilesPlanInput ParseRewritePositionDeletesInput(ClientContext &context,
                                                                     TableFunctionBindInput &input) {
	RewritePositionDeleteFilesPlanInput result;
	if (input.inputs[0].IsNull()) {
		throw InvalidInputException("%s: 'table_name' cannot be NULL", REWRITE_POSITION_DELETE_FILES_NAME);
	}
	result.table_name =
	    ResolveMaintenanceTableName(context, StringValue::Get(input.inputs[0]), REWRITE_POSITION_DELETE_FILES_NAME);

	for (auto &kv : input.named_parameters) {
		auto opt = StringUtil::Lower(kv.first.GetIdentifierName());
		auto &val = kv.second;
		if (opt == "target_file_size_bytes") {
			ThrowIfNull(val, "target_file_size_bytes");
			auto target =
			    ParseByteSizeNamedParameter(val, REWRITE_POSITION_DELETE_FILES_NAME, "target_file_size_bytes");
			if (target <= 0) {
				throw InvalidInputException("%s: 'target_file_size_bytes' must be > 0 bytes, got %lld",
				                            REWRITE_POSITION_DELETE_FILES_NAME, target);
			}
			result.target_file_size_bytes = target;
		} else if (opt == "min_file_size_bytes") {
			ThrowIfNull(val, "min_file_size_bytes");
			auto min_size = ParseByteSizeNamedParameter(val, REWRITE_POSITION_DELETE_FILES_NAME, "min_file_size_bytes");
			if (min_size < 0) {
				throw InvalidInputException("%s: 'min_file_size_bytes' must be >= 0 bytes, got %lld",
				                            REWRITE_POSITION_DELETE_FILES_NAME, min_size);
			}
			result.min_file_size_bytes = min_size;
		} else if (opt == "max_file_size_bytes") {
			ThrowIfNull(val, "max_file_size_bytes");
			auto max_size = ParseByteSizeNamedParameter(val, REWRITE_POSITION_DELETE_FILES_NAME, "max_file_size_bytes");
			if (max_size <= 0) {
				throw InvalidInputException("%s: 'max_file_size_bytes' must be > 0 bytes, got %lld",
				                            REWRITE_POSITION_DELETE_FILES_NAME, max_size);
			}
			result.max_file_size_bytes = max_size;
		} else if (opt == "min_input_files") {
			ThrowIfNull(val, "min_input_files");
			auto value = val.GetValue<int64_t>();
			if (value < 1) {
				throw InvalidInputException("%s: 'min_input_files' must be >= 1, got %lld",
				                            REWRITE_POSITION_DELETE_FILES_NAME, value);
			}
			result.min_input_files = value;
		} else if (opt == "rewrite_all") {
			ThrowIfNull(val, "rewrite_all");
			result.rewrite_all = BooleanValue::Get(val);
		} else if (opt == "max_file_group_size_bytes") {
			ThrowIfNull(val, "max_file_group_size_bytes");
			auto value =
			    ParseByteSizeNamedParameter(val, REWRITE_POSITION_DELETE_FILES_NAME, "max_file_group_size_bytes");
			if (value <= 0) {
				throw InvalidInputException("%s: 'max_file_group_size_bytes' must be > 0 bytes, got %lld",
				                            REWRITE_POSITION_DELETE_FILES_NAME, value);
			}
			result.max_file_group_size_bytes = value;
		}
	}
	if (result.min_file_size_bytes && result.max_file_size_bytes &&
	    result.min_file_size_bytes.value() > result.max_file_size_bytes.value()) {
		throw InvalidInputException("%s: 'min_file_size_bytes' (%lld) must be <= 'max_file_size_bytes' (%lld)",
		                            REWRITE_POSITION_DELETE_FILES_NAME, result.min_file_size_bytes.value(),
		                            result.max_file_size_bytes.value());
	}
	//! When the caller sets the target, compare it with any explicit threshold. Defaults are 75% and 180%
	//! of the target, so an omitted threshold cannot violate the Spark ordering.
	if (result.target_file_size_bytes) {
		auto target = result.target_file_size_bytes.value();
		auto bounds = RewriteFileSizeBounds::Resolve(target, result.min_file_size_bytes, result.max_file_size_bytes);
		if (target <= bounds.min) {
			throw InvalidInputException("%s: 'target_file_size_bytes' (%lld) must be > 'min_file_size_bytes' (%lld)",
			                            REWRITE_POSITION_DELETE_FILES_NAME, target, bounds.min);
		}
		if (target >= bounds.max) {
			throw InvalidInputException("%s: 'target_file_size_bytes' (%lld) must be < 'max_file_size_bytes' (%lld)",
			                            REWRITE_POSITION_DELETE_FILES_NAME, target, bounds.max);
		}
	}
	return result;
}

unique_ptr<LogicalOperator> RewritePositionDeleteFilesBindOperator(ClientContext &context,
                                                                   TableFunctionBindInput &input, TableIndex bind_index,
                                                                   vector<Identifier> &return_names) {
	if (!input.binder) {
		throw InternalException("%s: bind_operator called without a binder", REWRITE_POSITION_DELETE_FILES_NAME);
	}
	if (input.ref.with_ordinality == OrdinalityType::WITH_ORDINALITY) {
		throw NotImplementedException("%s does not support WITH ORDINALITY", REWRITE_POSITION_DELETE_FILES_NAME);
	}
	auto plan_input = ParseRewritePositionDeletesInput(context, input);
	input.binder->SetAlwaysRequireRebind();
	auto plan = PlanRewritePositionDeleteFiles(context, plan_input);
	input.binder->GetStatementProperties().RegisterDBModify(plan.table_info->catalog, context,
	                                                        DatabaseModificationType::ALTER_TABLE);
	return_names = {"rewritten_delete_files_count", "added_delete_files_count", "rewritten_bytes_count",
	                "added_bytes_count"};
	for (idx_t i = 0; i < input.ref.column_name_alias.size() && i < return_names.size(); i++) {
		return_names[i] = input.ref.column_name_alias[i];
	}
	return make_uniq<LogicalRewritePositionDeleteFiles>(bind_index.index, std::move(plan));
}

} // namespace

TableFunctionSet IcebergFunctions::GetIcebergRewritePositionDeleteFilesFunction() {
	TableFunctionSet function_set(REWRITE_POSITION_DELETE_FILES_NAME);
	TableFunction function(REWRITE_POSITION_DELETE_FILES_NAME,
	                       FunctionSignature().AddPositionalOnly("table_name", LogicalType::VARCHAR), nullptr);
	function.bind_operator = RewritePositionDeleteFilesBindOperator;
	function.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("target_file_size_bytes", LogicalType::ANY)
		    .Add("min_file_size_bytes", LogicalType::ANY)
		    .Add("max_file_size_bytes", LogicalType::ANY)
		    .Add("min_input_files", LogicalType::BIGINT)
		    .Add("rewrite_all", LogicalType::BOOLEAN)
		    .Add("max_file_group_size_bytes", LogicalType::ANY);
	});
	function_set.AddFunction(function);
	return function_set;
}

} // namespace duckdb
