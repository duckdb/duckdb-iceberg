#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/types/value.hpp"

namespace duckdb {

//! A byte size given as a number or as a formatted string such as '64MB'.
int64_t ParseByteSizeNamedParameter(const Value &value, const char *function_name, const char *parameter_name);

struct RewriteFileSizeBounds {
	int64_t min;
	int64_t max;

	static RewriteFileSizeBounds Resolve(int64_t target, optional<int64_t> min, optional<int64_t> max);
};

} // namespace duckdb
