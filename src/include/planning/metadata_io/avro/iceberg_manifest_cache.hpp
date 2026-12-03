#pragma once

#include "core/metadata/manifest/iceberg_avro_manifest.hpp"
#include "planning/deletes/iceberg_delete_candidate_index.hpp"
#include "duckdb/storage/object_cache.hpp"

namespace duckdb {

class IcebergManifestFileScanInfo;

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
	IcebergManifestMetadata Validate(const IcebergManifestFileScanInfo &scan,
	                                 const IcebergManifestListEntry &manifest) const;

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
