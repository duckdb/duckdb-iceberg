#pragma once

#include "duckdb/common/optional.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types.hpp"

#include "storage/statistics/iceberg_metrics.hpp"
#include "storage/statistics/iceberg_statistics.hpp"

namespace duckdb {

enum class SerializeBound : uint8_t {
	LOWER_BOUND = 0,
	UPPER_BOUND = 1,
};

struct DeserializeResult {
public:
	DeserializeResult(Value &&val) : value(std::move(val)) {
	}
	DeserializeResult(const string &error) : error(error) {
	}

public:
	bool HasError() const {
		return !error.empty();
	}
	const string GetError() const {
		D_ASSERT(HasError());
		return error;
	}
	const Value &GetValue() const {
		D_ASSERT(!HasError());
		return value;
	}

public:
	Value value;
	string error;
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

struct IcebergValue {
public:
	static constexpr idx_t MAX_STRING_UPPERBOUND_LENGTH = DEFAULT_METRICS_TRUNCATE_LENGTH;
	IcebergValue() = delete;

public:
	//! Returns the converted value (including typed NULL) only if it round-trips exactly.
	static optional<Value> TryCastExact(ClientContext &context, const Value &value, const LogicalType &type);
	static bool TryCastExact(ClientContext &context, Vector &source, Vector &result, idx_t count);
	//! Convert a decoded manifest partition value to its source column type.
	static Value TransformPartitionValue(ClientContext &context, const Value &value, const LogicalType &type);
	//! All NaN encodings identify the same Iceberg partition.
	static Value NormalizePartitionNaN(Value value);
	//! Pass 'bound' when deserializing a lower/upper bound: invalid UTF-8 string bounds are then repaired
	//! where possible.
	static DeserializeResult DeserializeValue(const string_t &blob, const LogicalType &target,
	                                          optional<SerializeBound> bound = nullopt);
	static SerializeResult SerializeValue(IcebergColumnStats &stats, const LogicalType &column_type,
	                                      SerializeBound bound_type);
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
