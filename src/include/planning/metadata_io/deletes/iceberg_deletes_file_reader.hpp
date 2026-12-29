//===----------------------------------------------------------------------===//
//                         DuckDB
//
// planning/metadata_io/deletes/iceberg_deletes_file_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/multi_file/multi_file_reader.hpp"

namespace duckdb {

struct IcebergFieldMapping;

// Pass the already resolved open-file information to the delete scan.
struct IcebergDeleteScanInfo : public TableFunctionInfo {
public:
	IcebergDeleteScanInfo(vector<OpenFileInfo> file_infos, vector<MultiFileColumnDefinition> schema,
	                      const vector<IcebergFieldMapping> &mappings)
	    : file_infos(std::move(file_infos)), schema(std::move(schema)), mappings(mappings) {
	}

public:
	vector<OpenFileInfo> file_infos;
	//! Global schema shared by every Parquet file in this positional or equality delete batch.
	vector<MultiFileColumnDefinition> schema;
	//! The table metadata owns the mapping for the duration of the delete scan.
	const vector<IcebergFieldMapping> &mappings;
};

struct IcebergDeleteFileReader : public MultiFileReader {
	IcebergDeleteFileReader(shared_ptr<TableFunctionInfo> function_info);

	shared_ptr<MultiFileList> CreateFileList(ClientContext &context, const vector<string> &paths,
	                                         const FileGlobInput &glob_input) override;
	bool Bind(MultiFileOptions &options, MultiFileList &files, vector<LogicalType> &return_types,
	          vector<Identifier> &names, MultiFileReaderBindData &bind_data) override;
	ReaderInitializeType InitializeReader(MultiFileReaderData &reader_data, const MultiFileBindData &bind_data,
	                                      const vector<MultiFileColumnDefinition> &global_columns,
	                                      const vector<ColumnIndex> &global_column_ids,
	                                      optional_ptr<TableFilterSet> table_filters, ClientContext &context,
	                                      MultiFileGlobalState &gstate) override;

	static unique_ptr<MultiFileReader> CreateInstance(const BoundTableFunction &table);

public:
	shared_ptr<TableFunctionInfo> function_info;
};

} // namespace duckdb
