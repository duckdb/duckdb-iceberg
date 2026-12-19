#pragma once

#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "duckdb/common/array_ptr.hpp"
#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/function/copy_function.hpp"
#include "duckdb/parallel/thread_context.hpp"

namespace duckdb {

class IcebergSnapshot;
struct IcebergRowDelta;

//! Convert an added data entry for root or leaf placement. The snapshot writer assigns its row ID range.
IcebergTrackedDataFile TrackAddedDataFile(const string &table_location, const IcebergPartitionSpec &spec,
                                          const IcebergManifestEntry &entry, const IcebergSnapshot &snapshot);

enum class ParquetManifestKind : uint8_t { ROOT, LEAF };

struct ParquetManifestWriteOptions {
	bool has_legacy_manifests = false;
	bool write_deletion_vectors = false;
	bool write_manifest_masks = false;
	optional_ptr<const IcebergPartitionSpec> legacy_data_spec;
};

//! One physical schema for the root and its leaves, including optional fields from the parent root.
class ParquetManifestWriteSchema {
public:
	ParquetManifestWriteSchema(ClientContext &context, const IcebergTableMetadata &metadata, int32_t schema_id,
	                           const vector<MultiFileColumnDefinition> &parent, ParquetManifestWriteOptions options);
	const int32_t schema_id;

	//! Append fills in tracking once the root or leaf placement is known.
	vector<Value> FileRow(tracked_file::TrackedFileContent content, const IcebergTrackedFileFields &file) const;
	vector<Value> FileRow(tracked_file::TrackedFileContent content, const IcebergTrackedDataFile &file) const;
	void SetDeletionVector(vector<Value> &row, const IcebergDeletionVectorRef &dv) const;
	void SetManifestInfo(vector<Value> &row, const IcebergManifestInfo &info, int32_t format_version) const;
	void ClearTightStats(vector<Value> &row) const;
	//! Encode counts for a new child reference. Carried references copy their original manifest_info below.
	vector<Value> NewManifestRow(tracked_file::TrackedFileContent content, const IcebergManifestRef &ref,
	                             int32_t format_version, const Value &key_metadata = Value()) const;
	void CopyParentFields(vector<Value> &row, DataChunk &chunk, idx_t i) const;
	array_ptr<const MultiFileColumnDefinition> Columns(ParquetManifestKind kind) const;

private:
	vector<MultiFileColumnDefinition> columns;
	optional_idx partition_index, key_index, parent_info, deletion_vector_index, tight_stats_index;
	optional_idx legacy_split_offsets_index;
	unordered_map<idx_t, idx_t> partition_fields;
	vector<pair<idx_t, idx_t>> copied_columns;
	vector<idx_t> parent_info_indexes;
	//! Only set when copied content_stats must be reshaped. Unchanged stats use the ordinary column copy.
	optional_idx stats_index;
	vector<idx_t> stats_children;
};

struct ParquetManifestWriteContext {
	ClientContext &context;
	CopyFunction &copy;
	const IcebergTableMetadata &metadata;
	IcebergSnapshot &snapshot;
	const ParquetManifestWriteSchema &schema;
	//! Register each path before opening it so a failed attempt can clean up both roots and leaves.
	vector<string> &created_files;
	IcebergRowDelta &delta;
	//! Consume this file's new vector and account for the one it supersedes.
	optional<IcebergDeletionVectorRef> TakeDeletionVector(const IcebergTrackedDataFile &file) const;
	void ModifyDataFile(IcebergTracking &tracking, vector<Value> &row, const IcebergDeletionVectorRef &dv) const;
};

//! Streams a single V4 Parquet manifest with Iceberg field IDs and snapshot metadata.
class ParquetManifestWriter {
public:
	ParquetManifestWriter(const ParquetManifestWriteContext &write, const string &path, ParquetManifestKind kind);
	void Append(vector<Value> row, const IcebergTracking &tracking,
	            optional_ptr<const IcebergManifestTracking> changes = nullptr);
	int64_t Finish();

private:
	void Flush();

	const ParquetManifestWriteContext &write;
	ThreadContext thread;
	ExecutionContext execution;
	CopyFunctionFileStatistics stats;
	unique_ptr<FunctionData> bind;
	unique_ptr<GlobalFunctionData> global;
	unique_ptr<LocalFunctionData> local;
	DataChunk output;
};

} // namespace duckdb
