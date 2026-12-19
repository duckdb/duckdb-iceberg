#pragma once

#include "core/metadata/manifest/iceberg_avro_manifest.hpp"
#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "planning/deletes/iceberg_delete_candidate_index.hpp"
#include "duckdb/storage/object_cache.hpp"

namespace duckdb {

class IcebergManifestFileScanInfo;
struct IcebergScanPlanContext;

bool ManifestCacheEnabled(ClientContext &context);

//! Raw Parquet entries retain physical positions and unbound tracking. Data file projections are shared by scans
//! with the same path, schema and partition specs. A different root may make a previously masked file visible.
class IcebergParsedParquetManifest : public ObjectCacheEntry {
public:
	const IcebergDataFile &DataFile(const IcebergScanPlanContext &context, idx_t position,
	                                const IcebergTrackedDataFile &entry) const;
	optional_idx GetEstimatedCacheMemory() const override {
		return estimated_memory;
	}

protected:
	idx_t estimated_memory = 0;

private:
	mutable mutex lock;
	mutable vector<unique_ptr<const IcebergDataFile>> data_files;
};

class IcebergParsedRootManifest : public IcebergParsedParquetManifest {
public:
	static string ObjectType() {
		return "iceberg_parsed_root_manifest";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	void EstimateMemory(idx_t key_size, idx_t table_path_size);
	IcebergRootManifest manifest;
};

class IcebergParsedLeafManifest : public IcebergParsedParquetManifest {
public:
	static string ObjectType() {
		return "iceberg_parsed_leaf_manifest";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	void EstimateMemory(idx_t key_size, idx_t table_path_size);
	IcebergLeafManifest manifest;
};

//! Shared by all Parquet manifests in a scan. Captures what BindDataFile uses to project paths, metrics and partitions.
string ParquetManifestBindingKey(const IcebergScanPlanContext &context);
string ParquetManifestCacheKey(const IcebergScanPlanContext &context, const string &binding_key, const string &path,
                               optional<int64_t> size);

//! Cache entry for a decoded Avro manifest. The raw header is retained to revalidate each referencing descriptor.
class IcebergParsedManifest : public ObjectCacheEntry {
public:
	IcebergParsedManifest(ClientContext &context, IcebergManifestListEntry &source,
	                      const IcebergTableMetadata &metadata, idx_t key_size);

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
	shared_ptr<const IcebergDeleteCandidateIndex> DeleteIndex() const {
		auto deletes = std::get_if<shared_ptr<const IcebergAvroDeleteManifest>>(&contents);
		return deletes ? (*deletes)->delete_index : nullptr;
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
