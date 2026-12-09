#include "maintenance/maintenance_options.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/hugeint.hpp"

namespace duckdb {

RewriteFileSizeBounds RewriteFileSizeBounds::Resolve(int64_t target, optional<int64_t> min, optional<int64_t> max) {
	// Spark defaults to 75% and 180% of the target. Iceberg file sizes are signed longs.
	const auto wide_target = hugeint_t(target);
	return {min ? *min : static_cast<int64_t>(wide_target * 3 / 4),
	        max ? *max
	            : static_cast<int64_t>(MinValue<hugeint_t>(wide_target * 9 / 5, NumericLimits<int64_t>::Maximum()))};
}

int64_t ParseByteSizeNamedParameter(const Value &value, const char *function_name, const char *parameter_name) {
	if (value.type().id() == LogicalTypeId::VARCHAR) {
		idx_t parsed_value;
		auto error = StringUtil::TryParseFormattedBytes(StringValue::Get(value), parsed_value);
		if (!error.empty()) {
			throw InvalidInputException("%s: invalid '%s': %s", function_name, parameter_name, error);
		}
		if (parsed_value > static_cast<idx_t>(NumericLimits<int64_t>::Maximum())) {
			throw InvalidInputException("%s: '%s' is too large", function_name, parameter_name);
		}
		return static_cast<int64_t>(parsed_value);
	}
	return value.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>();
}

} // namespace duckdb
