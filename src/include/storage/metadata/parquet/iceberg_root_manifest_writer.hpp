#pragma once

#include "duckdb/function/copy_function.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "core/metadata/snapshot/iceberg_snapshot.hpp"
#include "core/metadata/iceberg_file_identity.hpp"
#include "duckdb/common/unordered_set.hpp"

namespace duckdb {

struct IcebergRowDelta {
	void AddDeletionVectors(const string &table_location, const vector<IcebergManifestEntry> &entries);

	//! Keyed by the resolved data-file path. Every new vector must be attached exactly once.
	unordered_map<string, IcebergDeletionVectorRef> deletion_vectors;
	unordered_set<IcebergFileIdentity, IcebergFileIdentityHash> superseded_files;
	//! Null when the scan's leaf locations no longer describe the parent of this snapshot.
	optional_ptr<const unordered_set<string>> updated_leaves;
};

//! Write the snapshot's root and leaves, tracking the metadata files created by this attempt.
int64_t WriteIcebergRootManifest(ClientContext &context, CopyFunction &copy, const string &path,
                                 const IcebergTableMetadata &metadata, IcebergSnapshot &snapshot,
                                 optional_ptr<const IcebergSnapshot> parent,
                                 const vector<IcebergManifestListEntry> &manifests,
                                 const vector<IcebergTrackedDataFile> &files, IcebergRowDelta &delta,
                                 vector<string> &created_metadata_files);

} // namespace duckdb
