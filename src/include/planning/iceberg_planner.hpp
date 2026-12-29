//===----------------------------------------------------------------------===//
//                         DuckDB
//
// planning/iceberg_planner.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/planner_extension.hpp"
#include "duckdb/common/table_index.hpp"

namespace duckdb {

class IcebergPlannerRoutine {
public:
	void VisitOperator(ClientContext &context, LogicalOperator &op, TableIndex delete_target = TableIndex());

private:
	void VisitScan(LogicalOperator &op, TableIndex delete_target);
};

class IcebergPlanner {
public:
	static PlannerExtension Create();
	static void PreBind(PlannerExtensionInput &input, SQLStatement &statement);
	static void PostBind(PlannerExtensionInput &input, BoundStatement &statement);
};

} // namespace duckdb
