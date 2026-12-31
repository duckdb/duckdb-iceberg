#pragma once

#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"

namespace duckdb {

struct IcebergTable;

//! A column whose distinct values are counted
struct ComputeTableStatsColumn {
	string name;
	int32_t field_id;
};

//! What iceberg_compute_table_stats resolved at bind. The operator reads nothing else of the table: several calls of
//! one statement finish on different threads, and only what they stage for the transaction is synchronized.
struct ComputeTableStatsPlan {
	explicit ComputeTableStatsPlan(IcebergTable &table) : table(table) {
	}

	//! The table as the transaction saw it at bind, which is the state a scan of the table binds to. It names the
	//! table that the statistics are staged for.
	reference<IcebergTable> table;
	QualifiedName table_name;
	//! The snapshot the statistics are computed over and registered for. Unused when the table has no snapshot: the
	//! operator then has no child
	int64_t snapshot_id = 0;
	int64_t sequence_number = 0;
	//! The directory of the table's metadata files, which the statistics file is written to
	string metadata_path;
	vector<ComputeTableStatsColumn> columns;
};

struct LogicalComputeTableStats : public LogicalExtensionOperator {
public:
	//! 'columns' refer to the columns of the child, one for each column of the plan
	LogicalComputeTableStats(idx_t bind_index, ComputeTableStatsPlan plan, vector<unique_ptr<Expression>> columns);

	idx_t bind_index;
	ComputeTableStatsPlan plan;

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

//! Reads the columns of one snapshot into a theta sketch per column, writes the sketches to a Puffin statistics
//! file and stages its registration
class PhysicalComputeTableStats : public PhysicalOperator {
public:
	PhysicalComputeTableStats(PhysicalPlan &physical_plan, ComputeTableStatsPlan plan, vector<idx_t> column_indexes,
	                          idx_t estimated_cardinality);

	ComputeTableStatsPlan plan;
	//! Where each column of the plan is in the child's chunks
	vector<idx_t> column_indexes;

	bool IsSink() const override {
		return !children.empty();
	}
	bool ParallelSink() const override {
		return true;
	}
	bool IsSource() const override {
		return true;
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;

	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override;
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	string GetName() const override;
	InsertionOrderPreservingMap<string> ParamsToString() const override;
};

} // namespace duckdb
