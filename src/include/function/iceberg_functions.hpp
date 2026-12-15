//===----------------------------------------------------------------------===//
//                         DuckDB
//
// iceberg_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parser/parsed_data/create_copy_function_info.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"

namespace duckdb {
class ExtensionLoader;

class IcebergFunctions {
public:
	static vector<TableFunctionSet> GetTableFunctions(ExtensionLoader &loader);
	static vector<ScalarFunctionSet> GetScalarFunctions();
	static TableFunctionSet GetIcebergDeletesScanFunction(ClientContext &context);
	static CopyFunction GetMumblingCopyFunction();

private:
	static TableFunctionSet GetReadMumblingFunction();
	static ScalarFunctionSet GetIcebergBucketFunction();
	static ScalarFunctionSet GetIcebergTruncateFunction();

	static TableFunctionSet GetIcebergScanPlanFunction();
	static TableFunctionSet GetIcebergScanTasksFunction();
	static TableFunctionSet GetIcebergSnapshotsFunction();
	static TableFunctionSet GetIcebergHistoryFunction();
	static TableFunctionSet GetIcebergRefsFunction();
	static TableFunctionSet GetIcebergPartitionSpecsFunction();
	static TableFunctionSet GetIcebergSchemasFunction();
	static TableFunctionSet GetIcebergPartitionsFunction();
	static TableFunctionSet GetIcebergScanFunction(ExtensionLoader &loader);
	static TableFunctionSet GetIcebergMetadataFunction();
	static TableFunctionSet GetIcebergLoadTableResponseFunction();
	static TableFunctionSet GetIcebergViewMetadataFunction();
	static TableFunctionSet GetIcebergColumnStatsFunction();
	static TableFunctionSet GetIcebergPartitionStatsFunction();
	static TableFunctionSet GetIcebergTableStatsFunction();
	static TableFunctionSet GetIcebergPartitionStatisticsFunction();
	static TableFunctionSet GetIcebergManifestsFunction();
	static TableFunctionSet GetIcebergFilesFunction();
	static TableFunctionSet GetIcebergToDuckLakeFunction();
	static TableFunctionSet GetIcebergTablePropertiesFunctions();
	static TableFunctionSet SetIcebergTablePropertiesFunctions();
	static TableFunctionSet RemoveIcebergTablePropertiesFunctions();
	static TableFunctionSet GetIcebergSchemaPropertiesFunctions();
	static TableFunctionSet SetIcebergSchemaPropertiesFunctions();
	static TableFunctionSet RemoveIcebergSchemaPropertiesFunctions();
	static TableFunctionSet GetIcebergExpireSnapshotsFunction();
	static TableFunctionSet GetIcebergRemoveOrphanFilesFunction();
	static TableFunctionSet GetIcebergRewriteDataFilesFunction();
	static TableFunctionSet GetIcebergRollbackToSnapshotFunction();
	//! iceberg_create_branch, iceberg_drop_tag, iceberg_fast_forward, ...
	static vector<TableFunctionSet> GetIcebergRefManagementFunctions();
	static TableFunctionSet GetIcebergMoveColumnFunction();
};

} // namespace duckdb
