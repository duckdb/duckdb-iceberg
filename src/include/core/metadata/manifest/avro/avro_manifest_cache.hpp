#pragma once

#include "duckdb/common/pair.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

class ClientContext;
class IcebergManifestFileScanInfo;

//! One load of immutable Avro contents. Lookups revalidate each descriptor. Publication is all-or-nothing
//! with respect to a failed read or validation, including when a planner loads several files in parallel.
class AvroManifestCache {
public:
	AvroManifestCache(ClientContext &context, IcebergManifestFileScanInfo &info, bool streaming);
	~AvroManifestCache();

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
	idx_t hits = 0;
};

} // namespace duckdb
