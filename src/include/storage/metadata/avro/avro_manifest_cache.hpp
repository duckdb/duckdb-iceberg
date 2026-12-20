#pragma once

#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "core/metadata/manifest/iceberg_avro_manifest.hpp"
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

//! Cache entry for a decoded Avro manifest. The raw header is retained to revalidate each referencing descriptor.
class IcebergParsedManifest : public ObjectCacheEntry {
public:
	IcebergParsedManifest(IcebergManifestListEntry &source, const IcebergTableMetadata &metadata, idx_t key_size);

	static string ObjectType() {
		return "iceberg_parsed_manifest";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return estimated_memory;
	}
	const vector<IcebergManifestEntry> &Entries() const {
		return *SharedEntries();
	}
	const shared_ptr<const vector<IcebergManifestEntry>> &SharedEntries() const {
		return std::visit(
		    [](const auto &avro) -> const auto & { return avro->entries; }, contents);
	}
	const shared_ptr<const IcebergAvroDataManifest> &DataManifest() const {
		return std::get<shared_ptr<const IcebergAvroDataManifest>>(contents);
	}
	const shared_ptr<const IcebergAvroDeleteManifest> &DeleteManifest() const {
		return std::get<shared_ptr<const IcebergAvroDeleteManifest>>(contents);
	}
	IcebergManifestMetadata Validate(const IcebergManifestFileScanInfo &scan, const IcebergManifestListEntry &manifest,
	                                 bool streaming) const;

private:
	std::variant<shared_ptr<const IcebergAvroDataManifest>, shared_ptr<const IcebergAvroDeleteManifest>> contents;
	const InsertionOrderPreservingMap<Value> header;
	idx_t estimated_memory;
};

//! Owned allocations in entries, including unused vector capacity.
idx_t EstimateManifestEntries(const vector<IcebergManifestEntry> &entries);
//! Length-delimited identity includes the resolved path and actual decoding contract.
string ManifestCacheKey(const IcebergManifestFileScanInfo &scan, idx_t manifest_idx);

} // namespace duckdb
