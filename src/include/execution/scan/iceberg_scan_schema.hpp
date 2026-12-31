#pragma once

#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/common/column_index.hpp"

namespace duckdb {

struct IcebergColumnDefinition;
MultiFileColumnDefinition GetMultiFileColumnDefinition(const IcebergColumnDefinition &field);
//! Refuse a scan that selects a field DuckDB can't read (IcebergColumnDefinition::unsupported). Fields of a struct that
//! the scan doesn't select are skipped, so the struct's other fields stay readable.
void ThrowIfScanReadsUnsupported(const vector<unique_ptr<IcebergColumnDefinition>> &columns,
                                 const vector<ColumnIndex> &column_ids);

} // namespace duckdb
