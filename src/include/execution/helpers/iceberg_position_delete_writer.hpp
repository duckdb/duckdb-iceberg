#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/function/copy_function.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"

#include <roaring/roaring64.h>

namespace duckdb {

class ClientContext;
class CopyFunctionCatalogEntry;
class FileSystem;
struct IcebergTableMetadata;

//! Writes one v2 position delete file: columns `file_path` and `pos`, with the field ids Iceberg reserves for them.
//! The deletes of each data file are added with one call, in data file path order, so that the rows come out sorted
//! by `file_path` then `pos`, as the spec requires.
class IcebergPositionDeleteWriter {
public:
	IcebergPositionDeleteWriter(ClientContext &context, const IcebergTableMetadata &metadata, string output_path);
	IcebergPositionDeleteWriter(const IcebergPositionDeleteWriter &) = delete;
	IcebergPositionDeleteWriter &operator=(const IcebergPositionDeleteWriter &) = delete;

	void AddDeletes(const string &data_file_path, const set<idx_t> &positions);
	void AddDeletes(const string &data_file_path, const roaring::api::roaring64_bitmap_t &positions);
	//! Finish the file and return the statistics of what was written.
	const CopyFunctionFileStatistics &Finalize();

	const string &GetOutputPath() const {
		return output_path;
	}

	//! A new file name in the directory of the data file it holds deletes for.
	static string DeleteFilePath(FileSystem &fs, const string &data_file_path, const string &format);

private:
	void StartDataFile(const string &data_file_path);
	void Sink(idx_t row_count);

private:
	ClientContext &context;
	string output_path;
	CopyInfo info;
	optional_ptr<CopyFunctionCatalogEntry> copy_function;
	unique_ptr<FunctionData> bind_data;
	unique_ptr<GlobalFunctionData> global_state;
	ThreadContext thread_context;
	ExecutionContext execution_context;
	unique_ptr<LocalFunctionData> local_state;
	CopyFunctionFileStatistics stats;
	DataChunk chunk;
	//! Keeps the constant `file_path` value of the current chunk alive
	Value file_path_value;
	string last_data_file_path;
	bool finalized = false;
};

} // namespace duckdb
