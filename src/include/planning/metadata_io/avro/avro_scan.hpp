#pragma once

#include "iceberg_options.hpp"
#include "storage/iceberg_file_secret.hpp"
#include "storage/metadata/iceberg_snapshot_selection.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "storage/metadata/avro/iceberg_avro_multi_file_list.hpp"
#include "storage/metadata/avro/avro_manifest_cache.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/function/table_function_input.hpp"
#include "planning/iceberg_manifest_read_state.hpp"

namespace duckdb {

class AvroFileScan;
namespace manifest_file {
class ManifestReader;
}

//! Plan a group of manifest reads. Only complete, validated payloads can enter the shared cache.
class AvroScan {
	friend class manifest_file::ManifestReader;

public:
	AvroScan(ClientContext &context, shared_ptr<IcebergManifestFileScanInfo> scan_info,
	         optional_ptr<ManifestEntryReadState> read_state);
	~AvroScan();

	static unique_ptr<AvroScan> ScanManifest(const IcebergSnapshotScanInfo &snapshot_info,
	                                         vector<IcebergManifestListEntry> &manifest_files,
	                                         const IcebergOptions &options, FileSystem &fs, const string &iceberg_path,
	                                         const IcebergTableMetadata &metadata, ClientContext &context,
	                                         optional_ptr<ManifestEntryReadState> read_state = nullptr,
	                                         vector<idx_t> manifest_indexes = {}, IcebergFileSecret file_secret = {});

	//! Call only after every reader/task completed successfully. Destruction never publishes.
	void Complete();

	ClientContext &context;
	shared_ptr<IcebergManifestFileScanInfo> scan_info;

private:
	void FindCachedManifests();
	//! Publish in Avro block order so files without a first_row_id inherit in physical order.
	void AddEntries(idx_t batch_index, idx_t manifest_index, vector<IcebergManifestEntry> entries);
	void FinishBatch(idx_t batch_index);
	void FlushBatches();
	void PublishEntries(idx_t manifest_index, vector<IcebergManifestEntry> &entries);

	optional_ptr<ManifestEntryReadState> read_state;
	unique_ptr<AvroFileScan> files;
	AvroManifestCache cache;
	bool completed = false;
	//! A reader that exits early or throws never contributes to readers_finished.
	atomic<idx_t> readers_started {0};
	atomic<idx_t> readers_finished {0};

	struct PendingBatch {
		idx_t manifest_index = 0;
		vector<IcebergManifestEntry> entries;
	};
	mutex batch_lock;
	idx_t next_batch_index = 0;
	map<idx_t, PendingBatch> pending_batches;
	set<idx_t> finished_batches;
};

} // namespace duckdb
