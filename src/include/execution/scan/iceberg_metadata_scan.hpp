#pragma once

#include "duckdb/common/column_index.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "planning/scan_plan/iceberg_scan_task.hpp"

namespace duckdb {

struct IcebergTableMetadata;
struct IcebergTableSchema;

//! Shared eligibility helpers for scans that can produce rows entirely from an Iceberg file task's identity
//! partition constants and manifest record count.
struct IcebergMetadataScan {
	static bool IsEmptyColumn(const ColumnIndex &column);
	static const Value *TryGetConstant(const IcebergTableMetadata &metadata, const IcebergTableSchema &schema,
	                                   const IcebergFileScanTask &task, const ColumnIndex &column);
	static bool ColumnsMayUseMetadata(const IcebergTableMetadata &metadata, const IcebergTableSchema &schema,
	                                  const vector<ColumnIndex> &columns);
	static bool FiltersEligible(const TableFilterSet &filters, const vector<ColumnIndex> &columns);
	static bool ColumnsEligible(const IcebergTableMetadata &metadata, const IcebergTableSchema &schema,
	                            const IcebergFileScanTask &task, const vector<ColumnIndex> &columns);
};

} // namespace duckdb
