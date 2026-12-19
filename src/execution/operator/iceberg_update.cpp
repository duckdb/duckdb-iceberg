#include "execution/operator/iceberg_update.hpp"

#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

#include "execution/operator/copy_on_write/iceberg_copy_on_write.hpp"
#include "execution/operator/copy/iceberg_copy_to_file.hpp"
#include "execution/operator/copy/iceberg_copy_result.hpp"
#include "execution/operator/iceberg_written_files.hpp"
#include "execution/operator/iceberg_insert.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/transaction/iceberg_transaction_update.hpp"
#include "planning/iceberg_multi_file_list.hpp"

namespace duckdb {

IcebergUpdate::IcebergUpdate(PhysicalPlan &physical_plan, PhysicalOperator &child, IcebergDeleteAction deletes_p,
                             vector<unique_ptr<Expression>> expressions_p,
                             vector<unique_ptr<Expression>> bound_defaults)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, {}, 1), deletes(std::move(deletes_p)),
      expressions(std::move(expressions_p)) {
	children.push_back(child);

	if (!bound_defaults.empty()) {
		//! Replace the DEFAULT expression with the bound version
		D_ASSERT(bound_defaults.size() == expressions.size());
		for (idx_t i = 0; i < expressions.size(); i++) {
			auto &expr = expressions[i];
			if (expr->GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
				expr = bound_defaults[i]->Copy();
			}
		}
	}
}

IcebergUpdate &IcebergUpdate::PlanUpdateOperator(ClientContext &context, PhysicalPlanGenerator &planner,
                                                 IcebergTableSchemaVersion &table, LogicalUpdate &op,
                                                 PhysicalOperator &child_plan) {
	auto &table_metadata = table.table_info.GetMetadata();
	if (table_metadata.iceberg_version < 2) {
		throw NotImplementedException("Update Iceberg V%d tables", table_metadata.iceberg_version);
	}

	// build update expressions (physical columns only, no partition cols, no casts)
	vector<unique_ptr<Expression>> expressions;
	unordered_map<idx_t, idx_t> expression_map;
	for (idx_t i = 0; i < op.columns.size(); i++) {
		expression_map[op.columns[i].index] = i;
	}
	for (idx_t i = 0; i < op.columns.size(); i++) {
		expressions.push_back(op.expressions[expression_map[i]]->Copy());
	}

	// Create the IcebergUpdate intermediate operator
	auto &update_op = planner
	                      .Make<IcebergUpdate>(child_plan, IcebergDeleteAction(context, table, child_plan),
	                                           std::move(expressions), std::move(op.bound_defaults))
	                      .Cast<IcebergUpdate>();

	// V3 and later preserve the target row ID after the physical columns.
	vector<LogicalType> update_output_types;
	for (auto &expr : update_op.expressions) {
		update_output_types.push_back(expr->GetReturnType());
	}
	if (table_metadata.iceberg_version >= 3) {
		update_output_types.push_back(LogicalType::BIGINT); // _row_id
	}
	update_op.types = std::move(update_output_types);
	return update_op;
}

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
struct IcebergUpdateGlobalState : public GlobalOperatorState {
	IcebergUpdateGlobalState(ClientContext &context, const IcebergDeleteAction &action) : deletes(context, action) {
	}
	IcebergDeleteState deletes;
};

class IcebergUpdateLocalState : public OperatorState {
public:
	IcebergDeleteLocalState deletes;
	unique_ptr<ExpressionExecutor> expression_executor;
	//! Chunk where the updated expressions are executed.
	DataChunk update_expression_chunk;
	DataChunk insert_chunk;
};

unique_ptr<GlobalOperatorState> IcebergUpdate::GetGlobalOperatorState(ClientContext &context) const {
	return make_uniq<IcebergUpdateGlobalState>(context, deletes);
}

unique_ptr<OperatorState> IcebergUpdate::GetOperatorState(ExecutionContext &context) const {
	auto result = make_uniq<IcebergUpdateLocalState>();

	vector<LogicalType> expression_types;
	result->expression_executor = make_uniq<ExpressionExecutor>(context.client, expressions);
	for (auto &expr : result->expression_executor->expressions) {
		expression_types.push_back(expr->GetReturnType());
	}

	result->update_expression_chunk.Initialize(context.client, expression_types);
	result->insert_chunk.Initialize(context.client, types);

	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Execute
//===--------------------------------------------------------------------===//
OperatorResultType IcebergUpdate::Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
                                          GlobalOperatorState &gstate_p, OperatorState &state_p) const {
	auto &lstate = state_p.Cast<IcebergUpdateLocalState>();

	// evaluate update expressions
	auto &update_expression_chunk = lstate.update_expression_chunk;
	auto &insert_chunk = lstate.insert_chunk;

	update_expression_chunk.Reset();
	insert_chunk.Reset();
	lstate.expression_executor->Execute(input, update_expression_chunk);

	// build output, physical columns + row_id
	const idx_t physical_column_count = expressions.size();
	const bool has_row_id = types.size() > physical_column_count;
	for (idx_t i = 0; i < physical_column_count; i++) {
		insert_chunk.data[i].Reference(update_expression_chunk.data[i]);
	}
	if (has_row_id) {
		auto index = input.ColumnCount() - 1;
		insert_chunk.data[physical_column_count].Reference(input.data[index]);
	}

	chunk.Reference(insert_chunk);

	// Physical delete identity precedes the optional lineage column.
	idx_t delete_idx_start = input.ColumnCount() - (has_row_id ? 3 : 2);
	if (deletes.equality_predicates.empty()) {
		gstate_p.Cast<IcebergUpdateGlobalState>().deletes.Append(context.client, lstate.deletes, input,
		                                                         delete_idx_start, delete_idx_start + 1);
	}

	return OperatorResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// FinalExecute
//===--------------------------------------------------------------------===//
OperatorFinalizeResultType IcebergUpdate::FinalExecute(ExecutionContext &context, DataChunk &chunk,
                                                       GlobalOperatorState &gstate_p, OperatorState &state_p) const {
	auto &lstate = state_p.Cast<IcebergUpdateLocalState>();

	gstate_p.Cast<IcebergUpdateGlobalState>().deletes.Combine(lstate.deletes);
	return OperatorFinalizeResultType::FINISHED;
}

static void StageUpdate(ClientContext &context, IcebergTableSchemaVersion &table, IcebergCopyResultState &replacements,
                        IcebergDeleteWriteResult deletes, bool merge_action) {
	auto written_files = replacements.TakeEntries();
	if (written_files.empty()) {
		return;
	}
	auto files = IcebergWrittenFiles::Collect(written_files);
	auto &table_info = table.table_info;
	auto &transaction = IcebergTransaction::Get(context, table_info.catalog);
	ApplyTableUpdate(
	    context, table_info, transaction,
	    [&](IcebergTable &tbl) {
		    auto &data = tbl.GetOrCreateTransactionData(transaction);
		    data.AddUpdateSnapshot(context, std::move(deletes.entries), std::move(written_files),
		                           std::move(deletes.altered_manifests), merge_action,
		                           std::move(deletes.updated_leaves));
	    },
	    MAX_ICEBERG_UPDATE_VERSION);
	replacements.MarkStaged();
	IcebergWrittenFiles::Record(
	    context, table_info, merge_action ? IcebergWriteOperation::MERGE_UPDATE : IcebergWriteOperation::UPDATE, files);
}

class IcebergStageUpdateEvent : public IcebergDeleteCompletionEvent {
public:
	IcebergStageUpdateEvent(Pipeline &pipeline, IcebergTableSchemaVersion &table, IcebergCopyResultState &replacements)
	    : IcebergDeleteCompletionEvent(pipeline), table(table), replacements(replacements) {
	}
	void Schedule() override {
		StageUpdate(GetClientContext(), table, replacements, std::move(result), false);
	}

private:
	IcebergTableSchemaVersion &table;
	IcebergCopyResultState &replacements;
};

void IcebergUpdate::Finish(Pipeline &pipeline, Event &event, IcebergCopyResultState &replacements,
                           bool merge_action) const {
	auto &state = op_state->Cast<IcebergUpdateGlobalState>().deletes;
	if (merge_action) {
		// Each MERGE action stages its replacements and contributes positions, including when it matched no rows.
		StageUpdate(event.GetClientContext(), deletes.table, replacements, {}, true);
		state.FinishDelete(pipeline, event);
	} else if (replacements.RowCount() != 0) {
		// COPY has returned every path. Its state owns cleanup until the combined overwrite is staged.
		state.Materialize(pipeline, event,
		                  make_shared_ptr<IcebergStageUpdateEvent>(pipeline, deletes.table, replacements));
	}
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
string IcebergUpdate::GetName() const {
	return "ICEBERG_UPDATE";
}

InsertionOrderPreservingMap<string> IcebergUpdate::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Table Name"] = deletes.table.name.GetIdentifierName();
	return result;
}

PhysicalOperator &IcebergCatalog::PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner,
                                             LogicalUpdate &op) {
	auto &irc_transaction = IcebergTransaction::Get(context, *this);
	//! A MERGE plans its update action below, which applies write.merge.mode instead
	if (!op.return_chunk && !irc_transaction.planning_merge_into) {
		auto &table_entry = op.table.Cast<IcebergTableSchemaVersion>();
		auto &alter = irc_transaction.GetOrCreateAlter();
		auto &updated_table = alter.GetOrInitializeTable(context, table_entry.table_info, MAX_ICEBERG_UPDATE_VERSION);
		auto &table_metadata = updated_table.GetMetadata();
		//! V2/V3 can rewrite whole files for a merge-on-read UPDATE without a predicate.
		if (table_metadata.iceberg_version >= 2 &&
		    (table_metadata.UsesCopyOnWrite(WRITE_UPDATE_MODE) ||
		     (table_metadata.iceberg_version < 4 && table_metadata.AllowsMergeOnRead(WRITE_UPDATE_MODE) &&
		      IcebergCopyOnWrite::RewritesWholeFiles(*op.children[0])))) {
			if (table_metadata.iceberg_version == 4) {
				throw NotImplementedException("Copy-on-write UPDATE is not supported for Iceberg format-version 4");
			}
			table_entry.table_info.VerifyWriteSupported();
			table_entry.PrepareIcebergScanFromEntry(context);
			auto &updated_table_entry = *updated_table.schema_versions[table_metadata.GetLatestSchema().schema_id];
			return IcebergCopyOnWrite::PlanUpdate(context, planner, op, updated_table_entry);
		}
	}
	return Catalog::PlanUpdate(context, planner, op);
}

PhysicalOperator &IcebergCatalog::PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
                                             PhysicalOperator &child_plan) {
	auto &table_entry = op.table.Cast<IcebergTableSchemaVersion>();
	if (op.return_chunk) {
		if (table_entry.table_info.GetMetadata().iceberg_version == 4) {
			throw NotImplementedException("UPDATE RETURNING is not supported for Iceberg format-version 4");
		}
		throw BinderException("RETURNING clause not yet supported for updates of a Iceberg table");
	}

	table_entry.table_info.VerifyWriteSupported(MAX_ICEBERG_UPDATE_VERSION);
	table_entry.PrepareIcebergScanFromEntry(context);

	auto &irc_transaction = IcebergTransaction::Get(context, *this);
	auto &alter = irc_transaction.GetOrCreateAlter();
	auto &updated_table = alter.GetOrInitializeTable(context, table_entry.table_info, MAX_ICEBERG_UPDATE_VERSION);
	auto &table_metadata = updated_table.GetMetadata();
	auto &schema = table_metadata.GetLatestSchema();
	auto &updated_table_entry = *updated_table.schema_versions[schema.schema_id];
	if (!irc_transaction.planning_merge_into) {
		VerifyMergeOnRead(table_metadata, updated_table_entry.name.GetIdentifierName(), WRITE_UPDATE_MODE);
	}

	// Plan the copy operator with update_op as child.
	// IcebergCopyToFile::Plan adds a partition projection on top if needed.
	IcebergCopyInput copy_input(context, table_metadata, schema);
	if (table_metadata.iceberg_version >= 3) {
		copy_input.virtual_columns = IcebergCopyVirtualColumns::WRITE_ROW_ID;
	}
	auto &update_op = IcebergUpdate::PlanUpdateOperator(context, planner, updated_table_entry, op, child_plan);

	optional_ptr<PhysicalOperator> plan = &update_op;
	auto &copy_op = IcebergCopyToFile::Plan(context, planner, copy_input, plan);

	// Plan the insert sink and wire it up
	auto &insert_op = IcebergInsert::PlanInsert(context, planner, updated_table_entry).Cast<IcebergInsert>();
	insert_op.update = update_op;
	insert_op.children.push_back(copy_op);
	return insert_op;
}

void IcebergTableSchemaVersion::BindUpdateConstraints(Binder &binder, LogicalGet &get, LogicalProjection &proj,
                                                      LogicalUpdate &update, ClientContext &context) {
	// all updates in DuckDB-Iceberg are deletes + inserts
	update.update_is_del_and_insert = true;

	auto &update_metadata = table_info.GetMetadata();
	if (update_metadata.iceberg_version >= 4 ||
	    (update_metadata.iceberg_version >= 3 && update_metadata.AllowsMergeOnRead(WRITE_UPDATE_MODE))) {
		// A merge-on-read UPDATE replaces the deletion vector of each file it touches. The replacement vector must
		// include prior deletes outside the UPDATE predicate. Only mark the target GET.
		auto &bind_data = get.bind_data->Cast<MultiFileBindData>();
		bind_data.file_list->Cast<IcebergMultiFileList>().GetScanPlanner().RequireCompleteDeleteFiles();
	}

	// FIXME: this is almost a copy of LogicalUpdate::BindExtraColumns aside from the duplicate elimination
	// add that to main DuckDB
	auto &column_ids = get.GetColumnIds();
	for (auto &column : columns.Physical()) {
		auto physical_index = column.Physical();
		bool found = false;
		for (auto &col : update.columns) {
			if (col == physical_index) {
				found = true;
				break;
			}
		}
		if (found) {
			// already updated
			continue;
		}
		// check if the column is already projected
		optional_idx column_id_index;
		for (idx_t i = 0; i < column_ids.size(); i++) {
			if (column_ids[i].GetPrimaryIndex() == physical_index.index) {
				column_id_index = i;
				break;
			}
		}
		if (!column_id_index.IsValid()) {
			// not yet projected - add to projection list
			column_id_index = column_ids.size();
			get.AddColumnId(physical_index.index);
		}
		// column is not projected yet: project it by adding the clause "i=i" to the set of updated columns
		update.expressions.push_back(make_uniq<BoundColumnRefExpression>(
		    column.Type(), ColumnBinding(proj.table_index, ProjectionIndex(proj.expressions.size()))));
		proj.expressions.push_back(make_uniq<BoundColumnRefExpression>(
		    column.Type(), ColumnBinding(get.table_index, ProjectionIndex(column_id_index.GetIndex()))));
		update.columns.push_back(physical_index);
	}
}

} // namespace duckdb
