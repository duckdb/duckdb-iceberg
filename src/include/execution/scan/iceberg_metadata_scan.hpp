#pragma once

#include "duckdb/common/column_index.hpp"
#include "duckdb/common/multi_file/base_file_reader.hpp"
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

//! A data-file reader that emits only cardinality. Iceberg's multi-file mapping fills every requested identity
//! partition column from its task constant, so this reader never opens the task's Parquet file.
class IcebergMetadataFileReader final : public BaseFileReader {
public:
	explicit IcebergMetadataFileReader(OpenFileInfo file);

	void SetRecordCount(int64_t record_count);
	bool TryInitializeScan(ClientContext &context, GlobalTableFunctionState &global_state,
	                       LocalTableFunctionState &local_state) override;
	AsyncResult Scan(ClientContext &context, GlobalTableFunctionState &global_state,
	                 LocalTableFunctionState &local_state, DataChunk &output) override;
	double GetProgressInFile(ClientContext &context) override;

	string GetReaderType() const override {
		return "IcebergMetadata";
	}

private:
	bool configured = false;
	bool claimed = false;
	idx_t row_count = 0;
	idx_t emitted = 0;
};

} // namespace duckdb
