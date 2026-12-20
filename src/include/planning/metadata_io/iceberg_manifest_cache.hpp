#pragma once

#include "storage/metadata/iceberg_manifest_cache_utils.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "core/metadata/manifest/iceberg_avro_manifest.hpp"
#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "planning/deletes/iceberg_delete_candidate_index.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "duckdb/common/stl_allocator.hpp"

namespace duckdb {

class IcebergManifestFileScanInfo;
struct IcebergScanPlanContext;

//! Raw Parquet entries retain physical positions and unbound tracking. Data file projections are shared by scans
//! with the same path, schema and partition specs. A different root may make a previously masked file visible.
class IcebergParsedParquetManifest : public ObjectCacheEntry {
public:
	explicit IcebergParsedParquetManifest(ClientContext &context)
	    : projection_memory(context), data_files(BufferAllocator::Get(context)) {
	}

	const IcebergDataFile &DataFile(const IcebergScanPlanContext &context, idx_t position,
	                                const IcebergTrackedDataFile &entry,
	                                IcebergMetadataReservation *transient = nullptr) const;
	optional_idx GetEstimatedCacheMemory() const override {
		return estimated_memory;
	}

protected:
	idx_t estimated_memory = 0;

private:
	mutable mutex lock;
	mutable IcebergMetadataReservation projection_memory;
	mutable vector<unique_ptr<const IcebergDataFile>, true, stl_allocator<unique_ptr<const IcebergDataFile>>>
	    data_files;
};

class IcebergParsedRootManifest : public IcebergParsedParquetManifest {
public:
	using IcebergParsedParquetManifest::IcebergParsedParquetManifest;

	static string ObjectType() {
		return "iceberg_parsed_root_manifest";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	void EstimateMemory(idx_t key_size);
	IcebergRootManifest manifest;
};

class IcebergParsedLeafManifest : public IcebergParsedParquetManifest {
public:
	using IcebergParsedParquetManifest::IcebergParsedParquetManifest;

	static string ObjectType() {
		return "iceberg_parsed_leaf_manifest";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	void EstimateMemory(idx_t key_size);
	IcebergLeafManifest manifest;
};

//! Shared by all Parquet manifests in a scan. Captures what BindDataFile uses to project paths, metrics and partitions.
string ParquetManifestBindingKey(const IcebergScanPlanContext &context);
string ParquetManifestCacheKey(const IcebergScanPlanContext &context, const string &binding_key, const string &path,
                               optional<int64_t> size);

} // namespace duckdb
