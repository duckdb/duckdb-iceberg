#pragma once

#include "core/metadata/manifest/iceberg_manifest_list.hpp"

namespace duckdb {

//! Content retained by a transaction until a commit attempt assigns a manifest path and identity.
class IcebergPendingManifest {
public:
	IcebergPendingManifest(IcebergManifestMetadata metadata, IcebergManifestEntries entries)
	    : metadata(std::move(metadata)), entries(make_shared_ptr<IcebergManifestEntries>(std::move(entries))) {
	}

	const IcebergManifestMetadata &GetMetadata() const {
		return metadata;
	}
	const vector<IcebergManifestEntry> &GetEntries() const {
		return entries->entries;
	}
	const shared_ptr<IcebergManifestEntries> &SharedEntries() const {
		return entries;
	}

	//! Adapt to the scanner's manifest representation without allocating a file path.
	//! Sequence numbers order deletes within the scan. Row IDs are assigned only at commit.
	IcebergManifestListEntry CreateScanEntry(ClientContext &context, const IcebergTableMetadata &table_metadata,
	                                         sequence_number_t sequence_number) const;

private:
	IcebergManifestMetadata metadata;
	shared_ptr<IcebergManifestEntries> entries;
};

} // namespace duckdb
