#pragma once

#include "storage/statistics/iceberg_bounds.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/optional.hpp"

namespace duckdb {

class BaseStatistics;
class ClientContext;

struct IcebergPredicateStats : public IcebergDecodedBounds {
public:
	IcebergPredicateStats() {
	}
	explicit IcebergPredicateStats(IcebergDecodedBounds decoded) : IcebergDecodedBounds(std::move(decoded)) {
	}
	IcebergPredicateStats(const IcebergPredicateStats &other) = default;

public:
	static IcebergPredicateStats DeserializeBoundsForPruning(ClientContext &context, const Value &lower_bound,
	                                                         const Value &upper_bound, const string &name,
	                                                         const LogicalType &type);
	void SetLowerBound(const Value &new_lower_bound);
	void SetUpperBound(const Value &new_upper_bound);
	bool BoundsAreNull() const;
	bool HasMissingOrNullBounds() const;
	shared_ptr<BaseStatistics> BuildColumnStats(const LogicalType &type) const;

public:
	bool has_null = true;
	bool has_not_null = true;
	//! Unset means NaN presence is unknown.
	optional<bool> has_nan;
};

} // namespace duckdb
