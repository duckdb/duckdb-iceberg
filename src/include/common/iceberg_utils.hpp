//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/iceberg_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/planner/expression.hpp"

namespace duckdb {

class IcebergUtils {
public:
	static idx_t CountOccurrences(const string &input, const string &to_find);
	static CopyFunctionCatalogEntry &GetCopyFunction(ClientContext &context, const Identifier &name);
	static idx_t ParseByteSizeOptionallyFormatted(const string &input);
	static int64_t AddFileSizeChecked(int64_t total, int64_t file_size_in_bytes);
	static timestamp_ms_t GetTransactionStartTimeMS(ClientContext &context);
	static bool IsIcebergCatalog(Catalog &catalog);
	//! Extract the nested field at 'child_indexes' (0-based, one per struct level) from 'column' with struct_extract_at
	static unique_ptr<Expression> ExtractStructField(ClientContext &context, unique_ptr<Expression> column,
	                                                 const vector<idx_t> &child_indexes);
};

} // namespace duckdb
