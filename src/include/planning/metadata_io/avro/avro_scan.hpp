#pragma once

#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/column_index.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"

#include "planning/metadata_io/avro/iceberg_avro_multi_file_list.hpp"
#include "planning/iceberg_manifest_read_state.hpp"

namespace duckdb {

class BaseManifestReader;

class AvroScan {
	friend class BaseManifestReader;

public:
	AvroScan(const string &path, ClientContext &context, shared_ptr<IcebergAvroScanInfo> avro_scan_info);
	~AvroScan();

public:
	static unique_ptr<AvroScan> ScanManifestList(const IcebergSnapshotScanInfo &snapshot_info,
	                                             const IcebergTableMetadata &metadata, ClientContext &context,
	                                             const string &path, vector<IcebergManifestListEntry> &result,
	                                             IcebergFileSecret file_secret = {},
	                                             optional_ptr<IcebergMetadataReservation> descriptor_memory = nullptr);
	static unique_ptr<AvroScan> ScanManifest(const IcebergSnapshotScanInfo &snapshot_info,
	                                         vector<IcebergManifestListEntry> &manifest_files,
	                                         const IcebergOptions &options, FileSystem &fs, const string &iceberg_path,
	                                         const IcebergTableMetadata &metadata, ClientContext &context,
	                                         optional_ptr<ManifestEntryReadState> read_state = nullptr,
	                                         vector<idx_t> manifest_indexes = {}, IcebergFileSecret file_secret = {});

public:
	void InitializeChunk(DataChunk &chunk) const;
	bool Finished() const;
	const vector<column_t> &GetColumnIds() const;
	const idx_t IcebergVersion() const;
	//! Call only after every reader/task completed successfully. Destruction never publishes.
	void Complete();

public:
	string path;
	optional_ptr<const TableFunction> avro_scan;
	ClientContext &context;
	unique_ptr<FunctionData> bind_data;
	unique_ptr<GlobalTableFunctionState> global_state;
	vector<LogicalType> return_types;
	vector<Identifier> return_names;
	vector<column_t> column_ids;

	shared_ptr<IcebergAvroScanInfo> scan_info;
	bool finished = false;

private:
	void FindCachedManifests();
	vector<pair<idx_t, string>> cache_misses;
	idx_t cache_hits = 0;
	bool completed = false;
	//! A reader that exits early or throws never contributes to readers_finished.
	mutable atomic<idx_t> readers_started {0};
	mutable atomic<idx_t> readers_finished {0};
};

} // namespace duckdb
