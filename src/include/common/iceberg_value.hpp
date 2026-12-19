#pragma once

#include "duckdb/common/optional.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types.hpp"

namespace duckdb {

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

struct IcebergValue {
public:
	IcebergValue() = delete;

public:
	//! Returns the converted value (including typed NULL) only if it round-trips exactly.
	static optional<Value> TryCastExact(ClientContext &context, const Value &value, const LogicalType &type);
	static bool TryCastExact(ClientContext &context, Vector &source, Vector &result, idx_t count);
	//! Convert a decoded manifest partition value to its source column type.
	static Value TransformPartitionValue(ClientContext &context, const Value &value, const LogicalType &type);
	//! All NaN encodings identify the same Iceberg partition.
	static Value NormalizePartitionNaN(Value value);
	static DeserializeResult DeserializeValue(const string_t &blob, const LogicalType &target);
};

} // namespace duckdb
