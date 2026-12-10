#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types/value.hpp"

namespace duckdb {

//! A byte size given as a number or as a formatted string such as '64MB'.
int64_t ParseByteSizeNamedParameter(const Value &value, const char *function_name, const char *parameter_name);

//! A count bound as BIGINT would round a fractional argument (e.g. -0.4 becomes 0), so the original value is checked
//! for a finite whole number before it is narrowed.
int64_t ParseWholeNumberNamedParameter(const Value &value, const char *function_name, const char *parameter_name);

} // namespace duckdb
