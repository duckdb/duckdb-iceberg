#include "function/iceberg_functions.hpp"

#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/cast/default_casts.hpp"
#include "duckdb/parser/expression/function_expression.hpp"

class ExtensionLoader;

namespace duckdb {
vector<TableFunctionSet> IcebergFunctions::GetTableFunctions(ExtensionLoader &loader) {
	vector<TableFunctionSet> functions;

	functions.push_back(GetIcebergSnapshotsFunction());
	functions.push_back(GetIcebergHistoryFunction());
	functions.push_back(GetIcebergRefsFunction());
	functions.push_back(GetIcebergPartitionSpecsFunction());
	functions.push_back(GetIcebergSchemasFunction());
	functions.push_back(GetIcebergPartitionsFunction());
	functions.push_back(GetIcebergScanFunction(loader));
	functions.push_back(GetIcebergScanPlanFunction());
	functions.push_back(GetIcebergScanTasksFunction());
	functions.push_back(GetIcebergMetadataFunction());
	functions.push_back(GetIcebergColumnStatsFunction());
	functions.push_back(GetIcebergTableStatsFunction());
	functions.push_back(GetIcebergPartitionStatisticsFunction());
	functions.push_back(GetIcebergPartitionStatsFunction());
	functions.push_back(GetIcebergManifestsFunction());
	functions.push_back(GetIcebergFilesFunction());
	functions.push_back(GetIcebergTablePropertiesFunctions());
	functions.push_back(SetIcebergTablePropertiesFunctions());
	functions.push_back(RemoveIcebergTablePropertiesFunctions());
	functions.push_back(GetIcebergSchemaPropertiesFunctions());
	functions.push_back(SetIcebergSchemaPropertiesFunctions());
	functions.push_back(RemoveIcebergSchemaPropertiesFunctions());
	functions.push_back(GetIcebergToDuckLakeFunction());
	functions.push_back(GetIcebergLoadTableResponseFunction());
	functions.push_back(GetIcebergExpireSnapshotsFunction());
	functions.push_back(GetIcebergRemoveOrphanFilesFunction());
	functions.push_back(GetIcebergRewriteDataFilesFunction());
	functions.push_back(GetIcebergRewritePositionDeleteFilesFunction());
	functions.push_back(GetIcebergRollbackToSnapshotFunction());
	for (auto &function_set : GetIcebergBranchTagFunctions()) {
		functions.push_back(std::move(function_set));
	}
	functions.push_back(GetIcebergMoveColumnFunction());
	functions.push_back(GetIcebergViewMetadataFunction());

	return functions;
}

vector<ScalarFunctionSet> IcebergFunctions::GetScalarFunctions() {
	vector<ScalarFunctionSet> functions;

	functions.push_back(GetIcebergBucketFunction());
	functions.push_back(GetIcebergTruncateFunction());

	return functions;
}

} // namespace duckdb
