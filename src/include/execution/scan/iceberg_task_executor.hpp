#pragma once

#include "duckdb/function/table_function.hpp"
#include "iceberg_options.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "planning/deletes/iceberg_delete_file_scanner.hpp"
#include "planning/scan_plan/iceberg_scan_task.hpp"

namespace duckdb {

//! Query-owned metadata and delete caches shared by all tasks and workers.
//! Schema references remain valid for the lifetime of this immovable context.
struct IcebergTaskExecutionContext {
	IcebergTaskExecutionContext(IcebergTableMetadata metadata, int32_t schema_id,
	                            IcebergOptions options = IcebergOptions(),
	                            IcebergFileSecret file_secret = IcebergFileSecret());
	IcebergTaskExecutionContext(const IcebergTaskExecutionContext &) = delete;
	IcebergTaskExecutionContext &operator=(const IcebergTaskExecutionContext &) = delete;

	const IcebergTableMetadata metadata;
	const IcebergTableSchema &schema;
	const IcebergOptions options;
	const IcebergFileSecret file_secret;
	IcebergDeleteExecutionState deletes;
};

//! Executes already-decoded file tasks through either their Parquet files or validated identity-partition metadata.
//! Workers share an executor and each own separate local execution state.
class IcebergTaskExecutor {
public:
	virtual ~IcebergTaskExecutor() = default;

	static shared_ptr<IcebergTaskExecutor>
	CreateParquet(ClientContext &context, shared_ptr<IcebergTaskExecutionContext> execution,
	              vector<IcebergFileScanTask> tasks, vector<ColumnIndex> column_indexes,
	              const TableFilterSet &table_filters, unique_ptr<Expression> row_filter,
	              vector<idx_t> projection_ids = {}, const char *log_source = "scan tasks");

	//! Metadata-only execution is all-or-nothing for one invocation. Returns null when any task needs the ordinary
	//! reader; scan-task descriptors name whole files, so a manifest record count covers the complete data file. The
	//! direct caller vouches that each descriptor's constants and count describe its file.
	static shared_ptr<IcebergTaskExecutor>
	TryCreateMetadataOnly(ClientContext &context, shared_ptr<IcebergTaskExecutionContext> execution,
	                      vector<IcebergFileScanTask> tasks, vector<ColumnIndex> column_indexes,
	                      const TableFilterSet &table_filters, vector<unique_ptr<Expression>> row_filters,
	                      const char *log_source = "scan tasks", vector<idx_t> projection_ids = {});

	//! Creates private state for one worker.
	virtual unique_ptr<LocalTableFunctionState> InitializeLocal(ExecutionContext &context) = 0;
	//! Produces one chunk, or false when this worker has exhausted the shared executor.
	virtual bool Read(ClientContext &context, LocalTableFunctionState &local, DataChunk &output) = 0;
	//! Partition metadata for the chunk most recently produced by this worker.
	virtual OperatorPartitionData GetPartitionData(ClientContext &context, LocalTableFunctionState &local,
	                                               const OperatorPartitionInfo &partition_info) const = 0;
};

} // namespace duckdb
