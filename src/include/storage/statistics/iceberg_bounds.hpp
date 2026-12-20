#pragma once

#include "common/iceberg_value.hpp"
#include "storage/statistics/iceberg_metrics.hpp"

namespace duckdb {

class BaseStatistics;
enum class SerializeBound : uint8_t {
	LOWER_BOUND = 0,
	UPPER_BOUND = 1,
};

struct SerializeResult {
public:
	SerializeResult(const LogicalType &column_type, Value serialized_value)
	    : original_type(column_type), value(serialized_value) {
	}

	SerializeResult() : original_type(LogicalType::INVALID), value(Value()) {
	}

	explicit SerializeResult(const string &error) : error(error) {
	}

public:
	bool HasError() const {
		return !error.empty();
	}
	string GetError() const {
		D_ASSERT(HasError());
		return error;
	}
	const Value &GetValue() const {
		D_ASSERT(!HasError());
		D_ASSERT(value.type() == LogicalType::BLOB);
		return value;
	}
	// some returned stats are known to be incorrect. For that we do not serialize them
	bool HasValue() const {
		return !value.IsNull();
	}

public:
	string error;
	LogicalType original_type;
	Value value;
};

struct IcebergDecodedBounds {
	optional<Value> lower_bound;
	optional<Value> upper_bound;
	shared_ptr<BaseStatistics> geometry_stats;
};

struct IcebergBounds {
	static constexpr idx_t MAX_STRING_UPPERBOUND_LENGTH = DEFAULT_METRICS_TRUNCATE_LENGTH;
	static IcebergDecodedBounds DeserializeBounds(ClientContext &context, const Value &lower_bound,
	                                              const Value &upper_bound, const string &name,
	                                              const LogicalType &type);
	static SerializeResult SerializeValue(Value input_value, const LogicalType &column_type, SerializeBound bound_type,
	                                      const IcebergMetricsConfig &metrics_config = IcebergMetricsConfig());
	//! File metrics computed using SQL comparisons may have lost the sign of a zero extremum.
	static SerializeResult SerializeFileBound(Value value, const LogicalType &type, SerializeBound bound,
	                                          const IcebergMetricsConfig &metrics = IcebergMetricsConfig());
	static string TruncateString(const string &input, idx_t max_length = MAX_STRING_UPPERBOUND_LENGTH);
	// Computes a truncated, incremented upper bound for a string. Returns false
	// (and leaves `result` untouched) when no valid bound can be produced, so the
	// caller can omit the optional upper bound instead of failing.
	static bool TruncateAndIncrementString(const string &input, string &result,
	                                       idx_t max_length = MAX_STRING_UPPERBOUND_LENGTH);
};

} // namespace duckdb
