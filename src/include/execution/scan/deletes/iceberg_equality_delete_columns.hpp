//===----------------------------------------------------------------------===//
//                         DuckDB
//
// execution/scan/deletes/iceberg_equality_delete_columns.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"

#include <functional>

namespace duckdb {

//! The indexes from a top-level column down to a nested field: the column, then each field below it
using IcebergColumnPath = vector<idx_t>;
//! The fields from a top-level column down to a nested field
using IcebergFieldPath = vector<reference<const IcebergColumnDefinition>>;

//! Finds the fields equality deletes compare, in the delete files and in the data files
struct IcebergEqualityDeleteColumns {
	//! Calls 'callback' with the field id and path of every column and nested field that has a field id
	static void ForEachFieldId(const vector<MultiFileColumnDefinition> &columns,
	                           const std::function<void(int32_t field_id, const IcebergColumnPath &path)> &callback);
	//! Find the struct field path of 'field' in the schema it comes from. False if a list or a map holds it
	static bool TryGetStructFieldPath(const IcebergTableMetadataSchemas &schemas, const IcebergColumnDefinition &field,
	                                  IcebergFieldPath &path);
	//! Add the field at the end of 'path' to 'columns', inside the structs that hold it
	static void AddField(vector<MultiFileColumnDefinition> &columns, const IcebergFieldPath &path);
	//! Make each struct hold only the fields added to it, and read a field the file doesn't have as NULL
	static void FinalizeColumn(MultiFileColumnDefinition &column);
};

} // namespace duckdb
