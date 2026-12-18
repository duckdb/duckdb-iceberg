#include "execution/operator/iceberg_insert.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/planner/expression_binder/table_function_binder.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"

#include "catalog/rest/api/iceberg_create_table_request.hpp"
#include "catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/iceberg_table_set.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/transaction/iceberg_transaction_update.hpp"
#include "common/iceberg_constants.hpp"
#include "execution/operator/copy/iceberg_copy_result.hpp"
#include "execution/operator/copy/iceberg_copy_to_file.hpp"
#include "execution/operator/iceberg_delete.hpp"
#include "execution/operator/iceberg_written_files.hpp"
#include "iceberg_options.hpp"

namespace duckdb {

IcebergInsert::IcebergInsert(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table,
                             physical_index_vector_t<idx_t> column_index_map_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(&table),
      column_index_map(std::move(column_index_map_p)) {
}

IcebergInsert::IcebergInsert(PhysicalPlan &physical_plan, LogicalOperator &op)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(nullptr) {
}

IcebergInsert::IcebergInsert(PhysicalPlan &physical_plan, const vector<LogicalType> &types, TableCatalogEntry &table)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, types, 1), table(&table) {
}

class IcebergInsertGlobalState : public IcebergCopyResultState {
public:
	using IcebergCopyResultState::IcebergCopyResultState;

	//! UPDATE and INSERT OVERWRITE decode COPY statistics after registering every chunk's paths for cleanup.
	unique_ptr<ColumnDataCollection> returned_files;
};

unique_ptr<GlobalSinkState> IcebergInsert::GetGlobalSinkState(ClientContext &context) const {
	bool cleanup_enabled = false;
	if (overwrite || update_delete_op) {
		auto &table_info = table->Cast<IcebergTableSchemaVersion>().table_info;
		cleanup_enabled = table_info.catalog.GetBackend().Capabilities().delete_written_files;
	}
	return make_uniq<IcebergInsertGlobalState>(context, cleanup_enabled);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//

const IcebergTableSchemaVersion &IcebergInsert::GetEffectiveTable() const {
	if (table) {
		return table->Cast<IcebergTableSchemaVersion>();
	}
	if (ctas_copy_op) {
		auto created_table = ctas_copy_op->GetCreatedTable();
		if (created_table) {
			return *created_table;
		}
	}
	throw InternalException("Table to insert into does not exist.");
}

SinkResultType IcebergInsert::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &global_state = input.global_state.Cast<IcebergInsertGlobalState>();

	if (overwrite || update_delete_op) {
		//! Record all produced paths before interpreting statistics, which can itself fail. The copy returns its
		//! files in chunks, so Finalize interprets them, once the paths of every chunk are recorded
		global_state.RecordProducedPaths(chunk);
		if (!global_state.returned_files) {
			global_state.returned_files = make_uniq<ColumnDataCollection>(context.client, chunk.GetTypes());
		}
		global_state.returned_files->Append(chunk);
		return SinkResultType::NEED_MORE_INPUT;
	}
	auto &table_entry = GetEffectiveTable();
	global_state.AddFiles(chunk, table_entry.name.GetIdentifierName(), table_entry.table_info.GetMetadata());

	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType IcebergInsert::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                OperatorSourceInput &input) const {
	auto &global_state = sink_state->Cast<IcebergInsertGlobalState>();
	chunk.data[0].Append(Value::BIGINT(global_state.RowCount()));
	chunk.SetChildCardinality(1);
	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
void IcebergInsert::StageUpdate(ClientContext &context) const {
	auto &state = sink_state->Cast<IcebergInsertGlobalState>();
	auto written_files = state.TakeEntries();
	if (written_files.empty()) {
		return;
	}
	auto files = IcebergWrittenFiles::Collect(written_files);
	auto &table_info = table->Cast<IcebergTableSchemaVersion>().table_info;
	auto &transaction = IcebergTransaction::Get(context, table_info.catalog);
	auto &delete_state = update_delete_op->sink_state->Cast<IcebergDeleteGlobalState>();
	auto delete_entries = IcebergDelete::GenerateDeleteManifestEntries(delete_state);
	ApplyTableUpdate(
	    context, table_info, transaction,
	    [&](IcebergTable &tbl) {
		    auto &data = tbl.GetOrCreateTransactionData(transaction);
		    auto &deletes = delete_state.write_result;
		    data.AddUpdateSnapshot(context, std::move(delete_entries), std::move(written_files),
		                           std::move(deletes.altered_manifests), merge_action,
		                           std::move(deletes.updated_leaves));
	    },
	    MAX_ICEBERG_UPDATE_VERSION);
	state.MarkStaged();
	IcebergWrittenFiles::Record(
	    context, table_info, merge_action ? IcebergWriteOperation::MERGE_UPDATE : IcebergWriteOperation::UPDATE, files);
}

SinkFinalizeType IcebergInsert::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                         OperatorSinkFinalizeInput &input) const {
	auto &global_state = input.global_state.Cast<IcebergInsertGlobalState>();

	auto &table_entry = GetEffectiveTable();
	auto &table_info = table_entry.table_info;
	if (global_state.returned_files) {
		for (auto &returned_chunk : global_state.returned_files->Chunks()) {
			global_state.AddFiles(returned_chunk, table_entry.name.GetIdentifierName(), table_info.GetMetadata());
		}
	}
	if (update_delete_op) {
		auto &delete_op = update_delete_op->Cast<IcebergDelete>();
		auto &delete_state = delete_op.sink_state->Cast<IcebergDeleteGlobalState>();
		if (merge_action) {
			// Both MERGE modes stage replacement rows here. Merge-on-read also collects deletes across actions.
			StageUpdate(context);
			delete_op.ScheduleDeletes(pipeline, event, delete_state);
		} else {
			// COPY has returned its paths. A failed delete write can now clean up the unstaged replacement rows.
			delete_op.ScheduleDeletes(pipeline, event, delete_state, this);
		}
		return SinkFinalizeType::READY;
	}

	auto &iceberg_transaction = IcebergTransaction::Get(context, table_info.catalog);
	auto written_files = global_state.TakeEntries();
	auto files = IcebergWrittenFiles::Collect(written_files);
	if (overwrite) {
		//! INSERT OVERWRITE: one snapshot that removes the replaced files and adds the written ones
		ApplyTableUpdate(context, table_info, iceberg_transaction, [&](IcebergTable &tbl) {
			auto &transaction_data = tbl.GetOrCreateTransactionData(iceberg_transaction);
			IcebergInsertOverwrite::Stage(context, tbl, transaction_data, *overwrite, std::move(written_files));
		});
		global_state.MarkStaged();
	} else {
		// Stage an INSERT statement or a MERGE insert action; the latter may join an overwrite snapshot.
		// A replacement CTAS publishes an append even for zero rows; later empty INSERTs remain no-ops.
		if (!written_files.empty() ||
		    (ctas_copy_op && table_info.transaction_data && table_info.transaction_data->replaces_table)) {
			ApplyTableUpdate(
			    context, table_info, iceberg_transaction,
			    [&](IcebergTable &tbl) {
				    auto &transaction_data = tbl.GetOrCreateTransactionData(iceberg_transaction);
				    IcebergManifestDeletes empty_deletes;
				    transaction_data.AddSnapshot(context, IcebergSnapshotOperationType::APPEND,
				                                 std::move(written_files), std::move(empty_deletes), merge_action);
			    },
			    MAX_ICEBERG_APPEND_VERSION);
		}
	}
	auto operation = IcebergWriteOperation::INSERT;
	if (merge_action) {
		operation = IcebergWriteOperation::MERGE_INSERT;
	} else if (ctas_copy_op) {
		operation = IcebergWriteOperation::CTAS;
	} else if (overwrite) {
		operation = IcebergWriteOperation::INSERT_OVERWRITE;
	}
	IcebergWrittenFiles::Record(context, table_info, operation, files);
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
string IcebergInsert::GetName() const {
	return overwrite ? "ICEBERG_INSERT_OVERWRITE" : "ICEBERG_INSERT";
}

InsertionOrderPreservingMap<string> IcebergInsert::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	if (table) {
		result["Table Name"] = table->name.GetIdentifierName();
	} else if (ctas_copy_op) {
		auto created_table = ctas_copy_op->GetCreatedTable();
		if (created_table) {
			result["Table Name"] = created_table->name.GetIdentifierName();
		}
	}
	return result;
}

PhysicalOperator &IcebergInsert::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner,
                                            IcebergTableSchemaVersion &table) {
	optional_idx partition_id;
	vector<LogicalType> return_types;
	// the one return value is how many rows we are inserting
	return_types.emplace_back(LogicalType::BIGINT);
	return planner.Make<IcebergInsert>(return_types, table);
}

PhysicalOperator &IcebergCatalog::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
                                             optional_ptr<PhysicalOperator> plan) {
	if (op.return_chunk) {
		throw BinderException("RETURNING clause not yet supported for insertion into Iceberg table");
	}

	if (op.on_conflict_info.action_type != OnConflictAction::THROW) {
		throw BinderException("ON CONFLICT clause not yet supported for insertion into Iceberg table");
	}

	if (!op.column_index_map.empty()) {
		plan = planner.ResolveDefaultsProjection(op, *plan);
	}
	auto &table_entry = op.table.Cast<IcebergTableSchemaVersion>();
	table_entry.table_info.VerifyWriteSupported(MAX_ICEBERG_APPEND_VERSION);
	table_entry.PrepareIcebergScanFromEntry(context);

	auto &irc_transaction = IcebergTransaction::Get(context, *this);

	auto &alter = irc_transaction.GetOrCreateAlter();
	auto &updated_table = alter.GetOrInitializeTable(context, table_entry.table_info, MAX_ICEBERG_APPEND_VERSION);
	auto &table_metadata = updated_table.GetMetadata();
	if (table_metadata.iceberg_version < 2) {
		throw NotImplementedException("Insert into Iceberg V%d tables", table_metadata.iceberg_version);
	}
	auto &schema = table_metadata.GetLatestSchema();
	auto &updated_table_entry = *updated_table.schema_versions[schema.schema_id];

	// Create Copy Info
	IcebergCopyInput copy_input(context, table_metadata, schema);
	auto &insert = planner.Make<IcebergInsert>(op, updated_table_entry, op.column_index_map);
	auto &physical_copy = IcebergCopyToFile::Plan(context, planner, copy_input, plan);
	insert.children.push_back(physical_copy);

	return insert;
}

unique_ptr<IcebergTableMetadata> IcebergInsert::PlanCreateTableMetadata(ClientContext &context,
                                                                        BoundCreateTableInfo &info) {
	auto metadata = make_uniq<IcebergTableMetadata>(IcebergTableMetadataSchemas {});
	metadata->iceberg_version = DEFAULT_ICEBERG_FORMAT_VERSION;
	metadata->default_spec_id = 0;
	metadata->SetCurrentSchemaId(0);

	Value default_version;
	if (context.TryGetCurrentSetting(DEFAULT_FORMAT_VERSION_CONFIG_VARIABLE, default_version)) {
		metadata->iceberg_version = default_version.GetValue<uint64_t>();
	}
	auto &create_info = info.Base().Cast<CreateTableInfo>();
	shared_ptr<const IcebergTableMetadata> replacement_metadata;
	if (create_info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		auto &schema_entry = info.schema.Cast<IcebergSchemaEntry>();
		auto &catalog = schema_entry.catalog.Cast<IcebergCatalog>();
		auto transaction = catalog.GetCatalogTransaction(context);
		auto name = catalog.FoldName(create_info.GetQualifiedName());
		auto entry = schema_entry.GetEntry(transaction, CatalogType::TABLE_ENTRY, name.Name());
		if (entry && entry->type == CatalogType::TABLE_ENTRY) {
			replacement_metadata = entry->Cast<IcebergTableSchemaVersion>().table_info.GetMetadataOwner();
			metadata->iceberg_version = replacement_metadata->iceberg_version;
			metadata->table_properties = replacement_metadata->table_properties;
		}
	}
	auto binder = Binder::CreateBinder(context);
	TableFunctionBinder property_binder(*binder, context, "format-version");
	for (auto &option : create_info.options) {
		const auto is_version = StringUtil::CIEquals(option.first, "format-version");
		auto val = IcebergTableSet::ParseTableProperty(property_binder, context, *option.second, option.first,
		                                               is_version ? LogicalType::INTEGER : LogicalType::VARCHAR);
		// The copy operator creates the table later. Use the same value for planning and for the catalog commit.
		option.second = ConstantExpression::FromValue(val);
		if (is_version) {
			auto version = val.GetValue<int32_t>();
			if (version < 1) {
				throw InvalidInputException("The lowest supported iceberg version is 1!");
			}
			if (version > MAX_ICEBERG_APPEND_VERSION) {
				throw InvalidInputException("The highest supported iceberg version is %d!", MAX_ICEBERG_APPEND_VERSION);
			}
			metadata->iceberg_version = version;
		} else if (!StringUtil::CIEquals(option.first, "location")) {
			metadata->table_properties[option.first] = val.GetValue<string>();
		}
	}
	if (!replacement_metadata) {
		// Only newly created tables get DuckDB's default for variant shredding.
		metadata->table_properties.emplace("write.parquet.shred-variants", "true");
	}

	// Resolve nested field IDs and storage types exactly as table creation does.
	int32_t last_column_id;
	auto schema = IcebergCreateTableRequest::CreateIcebergSchema(context, *metadata, create_info.columns,
	                                                             &create_info.constraints, last_column_id);
	if (replacement_metadata) {
		last_column_id = IcebergCreateTableRequest::AssignReplacementFieldIds(*schema, *replacement_metadata);
	}
	metadata->last_column_id = last_column_id;
	metadata->GetSchemasMutable().AddSchemaOrGetExisting(schema);

	// Build a placeholder partition spec from the parsed PARTITIONED BY clause so that
	// IcebergCopyToFile::Plan appends the partition projection at plan time. The real spec is
	// applied when IcebergCopyToFile creates the table, but the projection
	// indices are derived from the same partition_keys/schema and so remain consistent.
	auto placeholder_spec = IcebergTable::BuildPartitionSpec(create_info.partition_keys, *schema, 0, 1000);
	metadata->partition_specs.emplace(0, std::move(placeholder_spec));

	// Same for the SORTED BY clause: the ordering has to be part of the plan, so the placeholder metadata
	// carries the sort order that the created table will end up with.
	auto placeholder_sort_order_id = create_info.sort_keys.empty() ? UNSORTED_SORT_ORDER_ID : INITIAL_SORT_ORDER_ID;
	auto placeholder_sort_order =
	    IcebergTable::BuildSortOrder(context, create_info.sort_keys, *schema, placeholder_sort_order_id);
	metadata->sort_specs.emplace(placeholder_sort_order_id, std::move(placeholder_sort_order));
	metadata->default_sort_order_id = placeholder_sort_order_id;
	return metadata;
}

PhysicalOperator &IcebergCatalog::PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
                                                    LogicalCreateTable &op, PhysicalOperator &plan_p) {
	// create a fake local iceberg table with desired columns
	auto placeholder_metadata = IcebergInsert::PlanCreateTableMetadata(context, *op.info);
	if (placeholder_metadata->iceberg_version < 2) {
		throw NotImplementedException("Insert into Iceberg V%d tables", placeholder_metadata->iceberg_version);
	}
	auto &placeholder_schema = placeholder_metadata->GetLatestSchema();
	IcebergCopyInput copy_input(context, *placeholder_metadata, placeholder_schema, std::move(op.info));
	auto &physical_copy = IcebergCopyToFile::Plan(context, planner, copy_input, plan_p);

	auto &insert = planner.Make<IcebergInsert>(op).Cast<IcebergInsert>();
	// the copy creates the table; the insert reads the resulting entry back out of it
	insert.ctas_copy_op = physical_copy;
	insert.children.push_back(physical_copy);
	return insert;
}

} // namespace duckdb
