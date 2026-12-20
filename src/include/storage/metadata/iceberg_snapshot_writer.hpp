#pragma once

#include "duckdb/function/copy_function.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "storage/metadata/iceberg_pending_manifest.hpp"
#include "storage/metadata/parquet/iceberg_root_manifest_writer.hpp"
#include "core/metadata/snapshot/iceberg_snapshot.hpp"
#include "storage/metadata/iceberg_row_id_allocator.hpp"

namespace duckdb {

//! Metadata files have been written, but publication is still the caller's responsibility.
struct IcebergWrittenSnapshot {
	IcebergSnapshot snapshot;
	vector<IcebergManifestListEntry> manifests;
};

//! Assembles one snapshot in one commit attempt. Pending content remains reusable for retries.
class IcebergSnapshotWriter {
public:
	IcebergSnapshotWriter(ClientContext &context, const IcebergTableMetadata &table_metadata, int32_t schema_id,
	                      IcebergSnapshotOperationType operation, sequence_number_t sequence_number,
	                      IcebergRowIdAllocator &row_ids, vector<string> &created_metadata_files,
	                      optional_ptr<const IcebergSnapshot> parent = nullptr);
	IcebergSnapshotWriter(IcebergSnapshotWriter &&) = default;
	IcebergSnapshotWriter(const IcebergSnapshotWriter &) = delete;
	IcebergSnapshotWriter &operator=(const IcebergSnapshotWriter &) = delete;

	//! Carry forward a written manifest without changing its identity or counting its rows again.
	void AddExistingManifest(IcebergManifestListEntry manifest);
	void WriteManifest(const IcebergPendingManifest &manifest);
	//! Rewrites preserve row lineage and do not count as newly added data.
	IcebergManifestListEntry WriteReplacementManifest(const IcebergManifestMetadata &metadata,
	                                                  vector<IcebergManifestEntry> entries,
	                                                  optional<int64_t> first_row_id);
	void RemoveManifestEntry(const IcebergManifestEntry &entry);
	void SetTotalFilesSize(int64_t total_files_size);
	//! Write the snapshot's root manifest or manifest list and hand the result to the caller for publication.
	IcebergWrittenSnapshot Finish() &&;

	IcebergRowDelta row_delta;

private:
	//! Preserve the content's schema and spec, but serialize new manifests in the target table's format.
	IcebergManifestMetadata GetWriteMetadata(const IcebergManifestMetadata &source) const;
	IcebergManifestListEntry WriteManifestFile(const IcebergManifestMetadata &source_metadata,
	                                           vector<IcebergManifestEntry> entries, optional<int64_t> first_row_id);

	ClientContext &context;
	const IcebergTableMetadata &table_metadata;
	DatabaseInstance &db;
	CopyFunction &metadata_copy;
	//! Register paths before writing; the caller decides cleanup based on the publication outcome.
	vector<string> &created_metadata_files;
	IcebergSnapshot snapshot;
	IcebergLoadedManifestList manifest_list;
	optional_ptr<const IcebergSnapshot> parent_snapshot;
	vector<IcebergTrackedDataFile> direct_files;
	IcebergRowIdAllocator &row_ids;
};

} // namespace duckdb
