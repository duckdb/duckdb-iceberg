#include "execution/operator/iceberg_delete.hpp"

#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "duckdb/execution/operator/persistent/physical_merge_into.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "execution/operator/copy_on_write/iceberg_copy_on_write.hpp"
#include "planning/iceberg_multi_file_list.hpp"
#include "planning/iceberg_multi_file_reader.hpp"

namespace duckdb {

static bool IsScanCreatedByDelete(const PhysicalTableScan &scan, bool require_marked_target) {
	if (scan.function.get_multi_file_reader != IcebergMultiFileReader::CreateInstance || !scan.bind_data) {
		return false;
	}
	if (require_marked_target) {
		// An UPDATE FROM source can project the same physical row identifiers as the target.
		const auto &data = scan.bind_data->Cast<MultiFileBindData>();
		return data.file_list &&
		       data.file_list->Cast<IcebergMultiFileList>().GetScanPlanner().Configuration().complete_delete_files;
	}
	if (scan.column_ids.size() < 2) {
		return false;
	}

	bool has_file_name = false;
	bool has_file_row_number = false;
	for (auto &column : scan.column_ids) {
		if (!column.HasPrimaryIndex()) {
			continue;
		}
		auto index = column.GetPrimaryIndex();
		if (index == MultiFileReader::COLUMN_IDENTIFIER_FILENAME) {
			has_file_name = true;
		} else if (index == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
			has_file_row_number = true;
		}
		if (has_file_name && has_file_row_number) {
			return true;
		}
	}
	return false;
}

static optional_ptr<PhysicalTableScan> FindIcebergScan(PhysicalOperator &plan, bool require_marked_target) {
	if (plan.type == PhysicalOperatorType::MERGE_ACTION_SOURCE) {
		// the rows of a merge action are pushed into the source by the merge into - look for the scan in the plan
		// that the merge into reads from
		auto &merge_input = plan.Cast<PhysicalMergeActionSource>().merge_input;
		return merge_input ? FindIcebergScan(*merge_input, require_marked_target) : nullptr;
	}
	if (plan.type == PhysicalOperatorType::TABLE_SCAN) {
		// does this emit the virtual columns?
		auto &scan = plan.Cast<PhysicalTableScan>();

		if (IsScanCreatedByDelete(scan, require_marked_target)) {
			return scan;
		}
		return nullptr;
	}

	for (auto &children : plan.children) {
		auto result = FindIcebergScan(children.get(), require_marked_target);
		if (result) {
			return result;
		}
	}
	return nullptr;
}

IcebergDeleteAction::IcebergDeleteAction(ClientContext &context, IcebergTableSchemaVersion &table,
                                         PhysicalOperator &child)
    : table(table) {
	auto &metadata = table.table_info.GetMetadata();
	metadata.VerifyDeleteFileFormat();
	auto scan = FindIcebergScan(child, metadata.iceberg_version >= 4);
	if (!scan) {
		DUCKDB_LOG_DEBUG(context, "Could not find IcebergDelete source. Iceberg Multi File list is empty");
		return;
	}
	auto &bind_data = scan->bind_data->Cast<MultiFileBindData>();
	multi_file_list = bind_data.file_list->Cast<IcebergMultiFileList>();
	// A MERGE action selects its own rows, independently of the target scan predicate.
	if (!IcebergTransaction::Get(context, table.catalog).planning_merge_into) {
		equality_predicates = GetEqualityDeletePredicates(context, table, child, *scan);
	}
}

IcebergDelete::IcebergDelete(PhysicalPlan &physical_plan, IcebergDeleteAction action, PhysicalOperator &child,
                             vector<idx_t> row_id_indexes)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, {LogicalType::BIGINT}, 1),
      deletes(std::move(action)), row_id_indexes(std::move(row_id_indexes)) {
	children.push_back(child);
}

struct IcebergDeleteGlobalState : public GlobalSinkState {
	IcebergDeleteGlobalState(ClientContext &context, const IcebergDeleteAction &action) : deletes(context, action) {
	}
	IcebergDeleteState deletes;
	atomic<idx_t> total_deleted_count {0};
};

unique_ptr<GlobalSinkState> IcebergDelete::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<IcebergDeleteGlobalState>(context, deletes);
}

unique_ptr<LocalSinkState> IcebergDelete::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<IcebergDeleteLocalState>();
}

SinkResultType IcebergDelete::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	if (!deletes.equality_predicates.empty()) {
		// Finalize writes the planning-time predicate exactly once, even if the scan is empty.
		return SinkResultType::FINISHED;
	}
	auto &state = input.global_state.Cast<IcebergDeleteGlobalState>().deletes;
	state.Append(context.client, input.local_state.Cast<IcebergDeleteLocalState>(), chunk, row_id_indexes[0],
	             row_id_indexes[1]);
	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType IcebergDelete::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	input.global_state.Cast<IcebergDeleteGlobalState>().deletes.Combine(
	    input.local_state.Cast<IcebergDeleteLocalState>());
	return SinkCombineResultType::FINISHED;
}

SinkFinalizeType IcebergDelete::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                         OperatorSinkFinalizeInput &input) const {
	auto &state = input.global_state.Cast<IcebergDeleteGlobalState>();
	state.deletes.FinishDelete(pipeline, event,
	                           deletes.merge_delete_action_index.IsValid() ? nullptr : &state.total_deleted_count);
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType IcebergDelete::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                OperatorSourceInput &input) const {
	auto &global_state = sink_state->Cast<IcebergDeleteGlobalState>();
	auto value = Value::BIGINT(NumericCast<int64_t>(global_state.total_deleted_count.load()));
	chunk.data[0].Append(value);
	chunk.SetChildCardinality(1);
	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
string IcebergDelete::GetName() const {
	return "ICEBERG_DELETE";
}

InsertionOrderPreservingMap<string> IcebergDelete::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Table Name"] = deletes.table.name.GetIdentifierName();
	return result;
}

PhysicalOperator &IcebergCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner,
                                             LogicalDelete &op) {
	auto &irc_transaction = IcebergTransaction::Get(context, *this);
	//! A MERGE plans its delete action through PlanDeleteOperation, which applies write.merge.mode instead
	if (!op.return_chunk && !irc_transaction.planning_merge_into) {
		auto &table_entry = op.table.Cast<IcebergTableSchemaVersion>();
		auto &alter = irc_transaction.GetOrCreateAlter();
		auto &updated_table = alter.GetOrInitializeTable(context, table_entry.table_info, MAX_ICEBERG_DELETE_VERSION);
		auto &table_metadata = updated_table.GetMetadata();
		//! V1 tables continue below, where a DELETE is refused. For v2/v3, merge-on-read can drop whole files.
		if (table_metadata.iceberg_version >= 2 &&
		    (table_metadata.UsesCopyOnWrite(WRITE_DELETE_MODE) ||
		     (table_metadata.iceberg_version < 4 && table_metadata.AllowsMergeOnRead(WRITE_DELETE_MODE) &&
		      IcebergCopyOnWrite::RewritesWholeFiles(*op.children[0])))) {
			if (table_metadata.iceberg_version == 4) {
				throw NotImplementedException("Copy-on-write DELETE is not supported for Iceberg format-version 4");
			}
			table_entry.table_info.VerifyWriteSupported();
			table_entry.PrepareIcebergScanFromEntry(context);
			auto &updated_table_entry = *updated_table.schema_versions[table_metadata.GetLatestSchema().schema_id];
			return IcebergCopyOnWrite::PlanDelete(context, planner, op, updated_table_entry);
		}
	}
	return Catalog::PlanDelete(context, planner, op);
}

PhysicalOperator &IcebergCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
                                             PhysicalOperator &plan) {
	return PlanDeleteOperation(context, planner, op, plan);
}

PhysicalOperator &IcebergCatalog::PlanDeleteOperation(ClientContext &context, PhysicalPlanGenerator &planner,
                                                      LogicalDelete &op, PhysicalOperator &plan) {
	if (op.return_chunk) {
		throw BinderException("RETURNING clause not yet supported for deletion from Iceberg table");
	}
	auto &table_entry = op.table.Cast<IcebergTableSchemaVersion>();
	table_entry.table_info.VerifyWriteSupported(MAX_ICEBERG_DELETE_VERSION);
	table_entry.PrepareIcebergScanFromEntry(context);

	auto &irc_transaction = IcebergTransaction::Get(context, *this);
	auto &alter = irc_transaction.GetOrCreateAlter();
	auto &updated_table = alter.GetOrInitializeTable(context, table_entry.table_info, MAX_ICEBERG_DELETE_VERSION);
	auto &table_metadata = updated_table.GetMetadata();
	auto &schema = table_metadata.GetLatestSchema();
	auto &updated_table_entry = *updated_table.schema_versions[schema.schema_id];

	auto &metadata = updated_table_entry.table_info.GetMetadata();
	auto iceberg_version = metadata.iceberg_version;
	if (iceberg_version < 2) {
		throw NotImplementedException("Delete from Iceberg V%d tables", metadata.iceberg_version);
	}

	vector<idx_t> row_id_indexes;
	//! Positional deletes use filename and file row number, followed by unused lineage in V3.
	for (idx_t i = 0; i < 2; i++) {
		auto &bound_ref = op.expressions[i]->Cast<BoundReferenceExpression>();
		row_id_indexes.push_back(bound_ref.Index());
	}

	if (!irc_transaction.planning_merge_into) {
		VerifyMergeOnRead(metadata, updated_table_entry.name.GetIdentifierName(), WRITE_DELETE_MODE);
	}

	return planner.Make<IcebergDelete>(IcebergDeleteAction(context, updated_table_entry, plan), plan,
	                                   std::move(row_id_indexes));
}

} // namespace duckdb
