#pragma once

#include "duckdb/common/pair.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

class ClientContext;
class IcebergManifestFileScanInfo;

//! Report physical I/O when a full or path-only read leaves scope, including on error.
struct AvroManifestReadMetrics {
	~AvroManifestReadMetrics();

	ClientContext &context;
	const IcebergManifestFileScanInfo &info;
	idx_t cache_hits = 0;
	idx_t cache_misses = 0;
};

//! One load of immutable Avro contents. Lookups revalidate each descriptor. Publication is all-or-nothing
//! with respect to a failed read or validation, including when a planner loads several files in parallel.
class AvroManifestCache {
public:
	AvroManifestCache(ClientContext &context, IcebergManifestFileScanInfo &info, bool streaming);

	bool TryGet(idx_t index);
	bool HasMisses() const {
		return !misses.empty();
	}
	//! Call only after all cursors reach EOF.
	void Publish();

private:
	ClientContext &context;
	IcebergManifestFileScanInfo &info;
	const bool enabled;
	const bool streaming;
	vector<pair<idx_t, string>> misses;
	AvroManifestReadMetrics metrics;
};

} // namespace duckdb
