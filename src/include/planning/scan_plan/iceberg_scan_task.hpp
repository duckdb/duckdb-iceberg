#pragma once

#include "core/deletes/iceberg_delete_file.hpp"
#include "core/metadata/iceberg_file_identity.hpp"
#include "planning/iceberg_row_lineage.hpp"

namespace duckdb {

//! Resolved file metadata, sufficient to enumerate and open a data file.
struct IcebergDataFileDescriptor {
	//! Path used to open the file, possibly relocated by allow_moved_paths.
	string file_path;
	//! Original Iceberg path used to match positional deletes.
	string original_file_path;
	string file_format;
	int64_t file_size_in_bytes = 0;
	int64_t record_count = 0;
	optional<int64_t> sequence_number;
	optional<int64_t> first_row_id;
	IcebergRowLineageMode row_lineage_mode = IcebergRowLineageMode::COMMITTED;
	int32_t partition_spec_id = 0;
};

//! Complete materialized scan input, with no references to planner-owned manifests.
struct IcebergFileScanTask : public IcebergDataFileDescriptor {
	IcebergFileScanTask() = default;
	explicit IcebergFileScanTask(IcebergDataFileDescriptor file) : IcebergDataFileDescriptor(std::move(file)) {
	}

	unordered_map<int32_t, Value> partition_constants;
	//! The data file's partition tuple as the planner read it: one value per field of the file's own partition spec,
	//! by partition field id, under every transform. A file written in the planning transaction holds the textual
	//! values its writer reported until it is committed.
	vector<IcebergPartitionInfo> partition_values;
	vector<IcebergDeleteFile> delete_files;
};

//! A data file whose every live row a copy-on-write DELETE matches, as its metadata proves: it is removed unread.
struct IcebergFullyMatchedFile {
	//! The path the scan opens the file under
	string file_path;
	//! The data file, and the deletion vector that applies to it if any: removed together
	vector<IcebergFileIdentity> removed_files;
	//! The record count minus the rows the deletion vector deletes
	idx_t live_rows = 0;
};

} // namespace duckdb
