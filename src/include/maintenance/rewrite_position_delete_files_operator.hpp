#pragma once

#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"

#include "maintenance/rewrite_position_delete_files_planner.hpp"

namespace duckdb {

struct LogicalRewritePositionDeleteFiles : public LogicalExtensionOperator {
public:
	LogicalRewritePositionDeleteFiles(idx_t bind_index, RewritePositionDeleteFilesPlan plan);

	idx_t bind_index;
	RewritePositionDeleteFilesPlan plan;

	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override;
	vector<ColumnBinding> GetColumnBindings() override;
	vector<TableIndex> GetTableIndex() const override;
	string GetName() const override;
	bool SupportSerialization() const override {
		return false;
	}

protected:
	void ResolveTypes() override;
};

//! Reads the delete files of each planned group, drops the records the read path no longer applies, writes the rest
//! and stages one REPLACE snapshot, all in its source.
class PhysicalRewritePositionDeleteFiles : public PhysicalOperator {
public:
	PhysicalRewritePositionDeleteFiles(PhysicalPlan &physical_plan, RewritePositionDeleteFilesPlan plan,
	                                   idx_t estimated_cardinality);

	RewritePositionDeleteFilesPlan plan;

	bool IsSource() const override {
		return true;
	}

	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override;
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	string GetName() const override;
	InsertionOrderPreservingMap<string> ParamsToString() const override;
};

} // namespace duckdb
