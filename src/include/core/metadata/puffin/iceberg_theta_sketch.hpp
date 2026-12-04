#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/vector.hpp"

namespace duckdb {

//! The distinct-value sketch of one column, the content of a Puffin blob of type 'apache-datasketches-theta-v1':
//! an Apache DataSketches theta sketch with the default seed, fed with every non-NULL value in Iceberg's
//! single-value serialization. A string or binary of length zero is not counted.
class IcebergThetaSketch {
public:
	static constexpr const char *BLOB_TYPE = "apache-datasketches-theta-v1";
	//! Blob property holding the estimated number of distinct values
	static constexpr const char *NDV_PROPERTY = "ndv";

public:
	IcebergThetaSketch();
	~IcebergThetaSketch();
	IcebergThetaSketch(IcebergThetaSketch &&other) noexcept;

	//! Whether values of this type can be fed to a sketch
	static bool SupportsType(const LogicalType &type);
	//! The most memory the hashes of one sketch take at rest, however many values it is fed. While a sketch rebuilds
	//! its table of hashes, or is compacted for a merge, it takes as much again. The sketch library allocates this
	//! memory, not the buffer manager.
	static idx_t MaxMemoryUsage();

	//! Add the values of 'input'
	void Update(const Vector &input);
	//! Add the values 'other' has seen
	void Merge(const IcebergThetaSketch &other);
	//! The serialized compact form of the sketch
	vector<data_t> Serialize() const;
	//! The estimated number of distinct values, truncated to an integer
	int64_t GetDistinctCount() const;

private:
	struct State;
	unique_ptr<State> state;
};

} // namespace duckdb
