#pragma once

#include "core/metadata/manifest/iceberg_manifest_list.hpp"

namespace duckdb {

//! Content retained by a transaction until a commit attempt assigns a manifest path and identity.
class IcebergPendingManifest {
public:
	IcebergPendingManifest(IcebergManifestMetadata metadata, vector<IcebergManifestEntry> entries)
	    : metadata(std::move(metadata)), entries(std::move(entries)) {
	}

	const IcebergManifestMetadata &GetMetadata() const {
		return metadata;
	}
	const vector<IcebergManifestEntry> &GetEntries() const {
		return entries;
	}

private:
	IcebergManifestMetadata metadata;
	vector<IcebergManifestEntry> entries;
};

} // namespace duckdb
