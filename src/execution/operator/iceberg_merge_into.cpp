#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/execution/operator/persistent/physical_merge_into.hpp"
#include "duckdb/planner/operator/logical_merge_into.hpp"
#include "execution/operator/copy_on_write/iceberg_copy_on_write.hpp"
#include "execution/operator/iceberg_delete.hpp"
#include "execution/operator/iceberg_insert.hpp"

namespace duckdb {

idx_t IcebergCatalog::CountUpdateDeleteActions(const LogicalMergeInto &op) {
	idx_t count = 0;
	for (auto &entry : op.actions) {
		for (auto &action : entry.second) {
			if (action->action_type == MergeActionType::MERGE_UPDATE ||
			    action->action_type == MergeActionType::MERGE_DELETE) {
				count++;
			}
		}
	}
	return count;
}

//! A MERGE's actions are planned as DuckDB plans them, by the Iceberg DELETE, UPDATE and INSERT planners. Its UPDATE
//! and DELETE actions each end in an IcebergDelete. In merge-on-read, those share an IcebergMergeDeleteCollector, and
//! the last one to finish writes the delete files of all of them. In copy-on-write, IcebergCopyOnWrite::PlanMerge has
//! them collect their rows instead, and adds the rewrite of the matched data files.
PhysicalOperator &IcebergCatalog::PlanMergeInto(ClientContext &context, PhysicalPlanGenerator &planner,
                                                LogicalMergeInto &op, PhysicalOperator &plan) {
	auto &table_entry = op.table.Cast<IcebergTableSchemaVersion>();
	table_entry.table_info.VerifyWriteSupported(MAX_ICEBERG_MERGE_VERSION);
	const auto update_delete_count = CountUpdateDeleteActions(op);
	auto &irc_transaction = IcebergTransaction::Get(context, *this);
	//! An insert-only MERGE is an append, whatever the write mode
	optional_ptr<IcebergTableSchemaVersion> copy_on_write_table;
	if (update_delete_count > 0) {
		auto &updated_table = irc_transaction.GetOrCreateAlter().GetOrInitializeTable(context, table_entry.table_info,
		                                                                              MAX_ICEBERG_MERGE_VERSION);
		auto &table_metadata = updated_table.GetMetadata();
		//! On V3 the update action writes each updated row's _row_id, as a merge-on-read MERGE does, and the
		//! rewrite carries the lineage of the rows it keeps (see IcebergCopyOnWrite)
		if (table_metadata.iceberg_version >= 2 && table_metadata.UsesCopyOnWrite(WRITE_MERGE_MODE)) {
			if (table_metadata.iceberg_version == 4) {
				throw NotImplementedException("Copy-on-write MERGE INTO is not supported for Iceberg format-version 4");
			}
			copy_on_write_table = updated_table.schema_versions[table_metadata.GetLatestSchema().schema_id].get();
		} else {
			VerifyMergeOnRead(table_metadata, table_entry.name.GetIdentifierName(), WRITE_MERGE_MODE);
		}
	}

	//! The Iceberg DELETE and UPDATE planners check this flag to plan an action rather than a statement
	irc_transaction.planning_merge_into = true;
	optional_ptr<PhysicalOperator> merge;
	try {
		merge = Catalog::PlanMergeInto(context, planner, op, plan);
		irc_transaction.planning_merge_into = false;
	} catch (...) {
		irc_transaction.planning_merge_into = false;
		throw;
	}

	//! Retain MERGE membership on the sinks: the planning flag is no longer set when they finalize
	vector<reference<IcebergDelete>> delete_actions;
	for (auto &action : merge->Cast<PhysicalMergeInto>().actions) {
		switch (action->action_type) {
		case MergeActionType::MERGE_INSERT:
			action->op->Cast<IcebergInsert>().merge_action = true;
			break;
		case MergeActionType::MERGE_UPDATE: {
			//! An UPDATE action writes the new rows itself, and removes the old ones with its IcebergDelete
			auto &insert = action->op->Cast<IcebergInsert>();
			insert.merge_action = true;
			delete_actions.push_back(insert.update_delete_op->Cast<IcebergDelete>());
			break;
		}
		case MergeActionType::MERGE_DELETE:
			delete_actions.push_back(action->op->Cast<IcebergDelete>());
			break;
		default:
			break;
		}
	}
	D_ASSERT(delete_actions.size() == update_delete_count);

	if (copy_on_write_table) {
		return IcebergCopyOnWrite::PlanMerge(context, planner, op, plan, *merge, delete_actions, *copy_on_write_table);
	}
	//! Every delete-producing action takes part in the shared collector, including actions that select no rows
	for (idx_t i = 0; i < delete_actions.size(); i++) {
		auto &delete_op = delete_actions[i].get();
		delete_op.merge_action = true;
		delete_op.merge_delete_action_index = i;
		delete_op.merge_delete_action_count = update_delete_count;
	}
	return *merge;
}

} // namespace duckdb
