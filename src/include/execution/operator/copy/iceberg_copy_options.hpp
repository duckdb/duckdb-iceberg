#pragma once

#include "duckdb/common/enums/copy_overwrite_mode.hpp"
#include "duckdb/common/filename_pattern.hpp"
#include "duckdb/function/copy_function.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckdb/planner/bound_result_modifier.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"

namespace duckdb {

struct IcebergPartitionSpec;
struct IcebergTableMetadata;
class IcebergTableSchema;

enum class IcebergCopyVirtualColumns { NONE, WRITE_ROW_ID, WRITE_SEQUENCE_NUMBER, WRITE_ROW_ID_AND_SEQUENCE_NUMBER };

struct IcebergCopyInput {
	//! CTAS binds provisional metadata during planning and uses the catalog response before opening any file.
	explicit IcebergCopyInput(ClientContext &context, const IcebergTableMetadata &table_metadata,
	                          const IcebergTableSchema &schema, unique_ptr<BoundCreateTableInfo> ctas_info = nullptr);

public:
	idx_t ChildColumnCount() const;

	const IcebergTableMetadata &table_metadata;
	const IcebergTableSchema &schema;
	string data_path;
	//! Set of (key, value) options
	identifier_map_t<vector<Value>> options;
	//! Partition specification for the table (if partitioned)
	optional_ptr<const IcebergPartitionSpec> partition_spec;
	IcebergCopyVirtualColumns virtual_columns = IcebergCopyVirtualColumns::NONE;
	//! For CREATE TABLE AS: what to create, and (via its `schema`) where.
	unique_ptr<BoundCreateTableInfo> ctas_info;
};

struct IcebergCopyOptions {
public:
	IcebergCopyOptions(unique_ptr<CopyInfo> info, CopyFunction copy_function);

public:
	static IcebergCopyOptions Bind(ClientContext &context, const IcebergCopyInput &copy_input);
	//! Direct identity keys use the written column names in both the COPY layout and its returned partition map.
	static bool CanWriteIdentityPartitionsDirectly(const IcebergPartitionSpec &spec, const IcebergTableSchema &schema);

	unique_ptr<CopyInfo> info;
	CopyFunction copy_function;
	unique_ptr<FunctionData> bind_data;

	string file_path;
	FilenamePattern filename_pattern;
	string file_extension;
	CopyOverwriteMode overwrite_mode;
	bool per_thread_output;
	//! default target file size: 512MB, per the Iceberg spec default for write.target-file-size-bytes
	idx_t file_size_bytes = 512ULL * 1024 * 1024;
	//! Row group sizing. DuckDB's parquet copy function ignores the row_group_size(_bytes) copy options;
	//! they are resolved by the COPY binder into these fields on the LogicalCopyToFile instead.
	//! Row groups are flushed when either threshold is hit. Iceberg only defines a byte default
	//! (write.parquet.row-group-size-bytes = 128MB), so we leave batch_size unset unless the table
	//! sets write.parquet.row-group-size - otherwise DuckDB's 122880 row default would always win.
	optional_idx batch_size;
	optional_idx batch_size_bytes = 128ULL * 1024 * 1024;
	CopyFunctionReturnType return_type;

	//! Partitioning
	bool partition_output = false;
	bool write_partition_columns = true;
	bool write_empty_file = true;
	vector<idx_t> partition_columns;
	vector<BoundOrderByNode> order_columns;
	vector<Identifier> names;
	vector<LogicalType> expected_types;
	bool partitioned_paths = true;
	//! Directories of a partition's files relative to file_path; the default hive layout when null
	unique_ptr<Expression> partition_path_expression;

	//! Projection from the child columns to the COPY input layout, when needed.
	vector<unique_ptr<Expression>> projection_list;
};

} // namespace duckdb
