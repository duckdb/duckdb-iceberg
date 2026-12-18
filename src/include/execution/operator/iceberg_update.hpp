//===----------------------------------------------------------------------===//
//                         DuckDB
//
// execution/operator/iceberg_update.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "execution/operator/iceberg_delete_state.hpp"

namespace duckdb {

class IcebergInsertGlobalState;
class LogicalUpdate;
class PhysicalPlanGenerator;

class IcebergUpdate : public PhysicalOperator {
public:
	IcebergUpdate(PhysicalPlan &physical_plan, PhysicalOperator &child, IcebergDeleteAction deletes,
	              vector<unique_ptr<Expression>> expressions, vector<unique_ptr<Expression>> bound_defaults);

	IcebergDeleteAction deletes;
	vector<unique_ptr<Expression>> expressions;

public:
	static IcebergUpdate &PlanUpdateOperator(ClientContext &context, PhysicalPlanGenerator &planner,
	                                         IcebergTableSchemaVersion &table, LogicalUpdate &op,
	                                         PhysicalOperator &child_plan);

public:
	// Operator interface
	unique_ptr<GlobalOperatorState> GetGlobalOperatorState(ClientContext &context) const override;
	unique_ptr<OperatorState> GetOperatorState(ExecutionContext &context) const override;
	OperatorResultType Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
	                           GlobalOperatorState &gstate, OperatorState &state) const override;
	OperatorFinalizeResultType FinalExecute(ExecutionContext &context, DataChunk &chunk, GlobalOperatorState &gstate,
	                                        OperatorState &state) const override;

	void Finish(Pipeline &pipeline, Event &event, IcebergInsertGlobalState &replacements, bool merge_action) const;

	bool ParallelOperator() const override {
		return true;
	}

	bool RequiresFinalExecute() const override {
		return true;
	}

	string GetName() const override;
	InsertionOrderPreservingMap<string> ParamsToString() const override;
};

} // namespace duckdb
