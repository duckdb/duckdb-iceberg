#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/types/value.hpp"

namespace duckdb {

//! The smallest target file size a rewrite accepts.
constexpr int64_t MIN_TARGET_FILE_SIZE_BYTES = 100;

//! A byte size given as a number or as a formatted string such as '64MB'.
int64_t ParseByteSizeNamedParameter(const Value &value, const char *function_name, const char *parameter_name);

struct RewriteFileSizeBounds {
	int64_t min;
	int64_t max;

	static RewriteFileSizeBounds Resolve(int64_t target, optional<int64_t> min, optional<int64_t> max);
	//! Checks the Spark order of the sizes: min <= max and min < target < max. At bind only the arguments are known:
	//! min and max are compared when both are set, and a target that is set is compared with the defaults of the
	//! bounds that are not. 'resolved' marks sizes that include table properties and defaults, for the message.
	static void Validate(const char *function_name, optional<int64_t> target, optional<int64_t> min,
	                     optional<int64_t> max, bool resolved);
};

} // namespace duckdb
