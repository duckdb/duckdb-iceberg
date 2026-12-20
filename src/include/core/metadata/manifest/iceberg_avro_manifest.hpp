#pragma once

#include "core/metadata/manifest/iceberg_manifest_list.hpp"

namespace duckdb {

//! Decoded Avro file contents shared by the manifest cache and carried-forward references.
template <IcebergManifestContentType CONTENT>
struct IcebergAvroManifest {
	//! manifest_info.format_version on the parent. The Avro header retains the actual writer version.
	static constexpr int32_t MANIFEST_INFO_FORMAT_VERSION = 0;

	IcebergAvroManifest(IcebergManifestMetadata metadata_p, shared_ptr<const vector<IcebergManifestEntry>> entries_p)
	    : metadata(std::move(metadata_p)), entries(std::move(entries_p)) {
		if (metadata.content != CONTENT) {
			throw InternalException("Cannot use an Avro %s manifest as a %s manifest",
			                        IcebergManifestContentTypeToString(metadata.content),
			                        IcebergManifestContentTypeToString(CONTENT));
		}
		if (!entries) {
			throw InternalException("A loaded Avro manifest requires an entry vector");
		}
	}

	IcebergManifestMetadata metadata;
	//! Original file order, including deleted entries. Candidate lookups return positions in this vector.
	const shared_ptr<const vector<IcebergManifestEntry>> entries;
};

using IcebergAvroDataManifest = IcebergAvroManifest<IcebergManifestContentType::DATA>;

using IcebergAvroDeleteManifest = IcebergAvroManifest<IcebergManifestContentType::DELETE>;

} // namespace duckdb
