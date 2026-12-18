//===----------------------------------------------------------------------===//
//                         DuckDB
//
// execution/operator/iceberg_insert.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/index_vector.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "execution/operator/iceberg_insert_overwrite.hpp"

namespace duckdb {

class IcebergCopyToFile;

class IcebergInsert : public PhysicalOperator {
public:
	//! INSERT INTO
	IcebergInsert(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table,
	              physical_index_vector_t<idx_t> column_index_map);
	IcebergInsert(PhysicalPlan &physical_plan, const vector<LogicalType> &types, TableCatalogEntry &table);

	//! CREATE TABLE AS. The table itself is created by the IcebergCopyToFile below this insert,
	//! which owns the BoundCreateTableInfo; see `ctas_copy_op`.
	IcebergInsert(PhysicalPlan &physical_plan, LogicalOperator &op);

	//! The table to insert into
	optional_ptr<TableCatalogEntry> table;
	//! column_index_map
	physical_index_vector_t<idx_t> column_index_map;
	//! When set, this insert is part of an UPDATE: points to the delete operator so Finalize
	//! can call AddUpdateSnapshot instead of AddSnapshot.
	optional_ptr<PhysicalOperator> update_delete_op;
	//! Contribute this action's files to the active MERGE's snapshot.
	bool merge_action = false;
	//! Set for INSERT OVERWRITE: the written files replace data files of the table
	optional<IcebergOverwriteSpec> overwrite;
	//! When set, this insert is a CTAS whose table is created lazily by this copy operator (its child).
	//! Sink/Finalize resolve the TableCatalogEntry through it instead of through `table`.
	optional_ptr<IcebergCopyToFile> ctas_copy_op;

public:
	// Source interface
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}

public:
	// Sink interface
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;

	//! Resolve provisional CTAS metadata and freeze table-property expressions in info without creating the table.
	//! Before writing, rebuild copy options from the catalog's create response, including its field IDs and location.
	static unique_ptr<IcebergTableMetadata> PlanCreateTableMetadata(ClientContext &context, BoundCreateTableInfo &info);

	static PhysicalOperator &PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner,
	                                    IcebergTableSchemaVersion &table);
	//! Stage the replacement rows together with the materialized deletes and transfer file ownership to the
	//! transaction.
	void StageUpdate(ClientContext &context) const;

	//! Resolve the catalog entry this insert is targeting. For INSERT INTO this
	//! is just `this->table`; for CTAS the table is created lazily by the
	//! IcebergCopyToFile below it, so we read it from `ctas_copy_op`.
	const IcebergTableSchemaVersion &GetEffectiveTable() const;

	bool IsSink() const override {
		return true;
	}

	bool ParallelSink() const override {
		return false;
	}

	string GetName() const override;
	InsertionOrderPreservingMap<string> ParamsToString() const override;
};

} // namespace duckdb
