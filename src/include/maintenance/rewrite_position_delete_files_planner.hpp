#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/qualified_name.hpp"

#include "core/metadata/manifest/iceberg_manifest.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"

namespace duckdb {

struct IcebergTable;
struct IcebergManifestList;

constexpr const char *REWRITE_POSITION_DELETE_FILES_NAME = "iceberg_rewrite_position_delete_files";

struct RewritePositionDeleteFilesPlanInput {
	QualifiedName table_name;
	//! Defaults to the table property write.delete.target-file-size-bytes, else 64 MB.
	optional<int64_t> target_file_size_bytes;
	//! Optional override; defaults to 75% of the resolved target file size.
	optional<int64_t> min_file_size_bytes;
	//! Optional override; defaults to 180% of the resolved target file size.
	optional<int64_t> max_file_size_bytes;
	int64_t min_input_files = 5;
	bool rewrite_all = false;
	//! The Iceberg Java default for max-file-group-size-bytes: 100 GB.
	int64_t max_file_group_size_bytes = 100LL * 1024 * 1024 * 1024;
};

//! A live position delete file of the planning snapshot that a group rewrites.
struct PositionDeleteRewriteFile {
	//! Point into RewritePositionDeleteFilesPlan::manifest_list
	const IcebergManifest *manifest = nullptr;
	const IcebergManifestEntry *entry = nullptr;
	sequence_number_t data_sequence_number = 0;
};

//! Delete files of one partition spec and partition, read and written together.
struct PositionDeleteRewriteGroup {
	int32_t spec_id = 0;
	vector<IcebergPartitionInfo> partition_info;
	vector<PositionDeleteRewriteFile> files;
	int64_t total_bytes = 0;
	int64_t total_records = 0;
	//! The output files keep the newest data sequence number of the inputs, like Iceberg Java
	sequence_number_t max_data_sequence_number = 0;
};

struct RewritePositionDeleteFilesPlan {
	QualifiedName table_name;
	//! -1 when the table has no snapshot
	int64_t starting_snapshot_id = -1;
	int64_t target_file_size_bytes = 0;
	bool rewrite_all = false;
	IcebergDeleteGranularity granularity = IcebergDeleteGranularity::FILE;
	//! v3: the position delete files are converted to deletion vectors, a whole partition at a time
	bool deletion_vectors = false;
	//! v3: data files that already have a live deletion vector. Readers ignore their position deletes.
	unordered_set<string> data_files_with_deletion_vector;
	//! Keep the loaded metadata and manifests alive until the rewrite is staged.
	shared_ptr<IcebergTable> table_info;
	shared_ptr<IcebergManifestList> manifest_list;
	vector<PositionDeleteRewriteGroup> groups;
};

RewritePositionDeleteFilesPlan PlanRewritePositionDeleteFiles(ClientContext &context,
                                                              const RewritePositionDeleteFilesPlanInput &input);

//! Refuse what this function can't rewrite: v1 tables have no delete files, and v4 places deletion vectors with their
//! data files.
void VerifyRewritePositionDeletesVersion(const IcebergTableMetadata &metadata);

} // namespace duckdb
