#include "maintenance/maintenance_options.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/hugeint.hpp"

#include <cmath>

namespace duckdb {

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

int64_t ParseWholeNumberNamedParameter(const Value &value, const char *function_name, const char *parameter_name) {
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
		throw InvalidInputException("%s: '%s' must be a whole number, got %s", function_name, parameter_name,
		                            value.ToString());
	}
	return value.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>();
}

} // namespace duckdb
