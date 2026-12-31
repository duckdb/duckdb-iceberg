#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "common/iceberg_geography_type.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/puffin/iceberg_theta_sketch.hpp"
#include "function/iceberg_functions.hpp"
#include "maintenance/compute_table_stats_operator.hpp"
#include "maintenance/maintenance_table_loader.hpp"

namespace duckdb {

namespace {

constexpr const char *COMPUTE_TABLE_STATS_NAME = "iceberg_compute_table_stats";
//! The name of the table in the scan the function builds
constexpr const char *SCAN_ALIAS = "statistics_source";

//! Whether the distinct values of a column of this type can be counted
bool CanComputeStats(const LogicalType &type) {
	//! A geography column is a BLOB under an alias, and its values cannot be read
	return IcebergThetaSketch::SupportsType(type) && !IcebergGeographyType::IsGeography(type);
}

//! Without a column list, the columns are the top-level primitive columns of the snapshot's schema
void SelectColumns(const IcebergTableSchema &schema, ComputeTableStatsPlan &plan) {
	for (auto &column : schema.columns) {
		if (CanComputeStats(column->type)) {
			plan.columns.push_back({column->name, column->id});
		}
	}
	if (plan.columns.empty()) {
		throw InvalidInputException("%s: No columns found to compute stats", COMPUTE_TABLE_STATS_NAME);
	}
}

//! The named columns of the snapshot's schema, in the order given. Only top-level columns can be named.
void SelectColumns(const IcebergTableSchema &schema, const vector<string> &names, ComputeTableStatsPlan &plan) {
	for (auto &name : names) {
		auto column = schema.GetFromPath({Identifier(name)}, nullptr);
		if (!column) {
			throw InvalidInputException("%s: Can't find column %s among the top-level columns of the snapshot's schema",
			                            COMPUTE_TABLE_STATS_NAME, name);
		}
		if (CanComputeStats(column->type)) {
			plan.columns.push_back({column->name, column->id});
			continue;
		}
		switch (column->type.id()) {
		case LogicalTypeId::STRUCT:
		case LogicalTypeId::LIST:
		case LogicalTypeId::MAP:
		case LogicalTypeId::VARIANT:
			throw InvalidInputException("%s: Can't compute stats on non-primitive type column: %s (%s)",
			                            COMPUTE_TABLE_STATS_NAME, column->name, column->type.ToString());
		default:
			throw InvalidInputException("%s: Can't compute stats on column %s: values of type %s cannot be counted",
			                            COMPUTE_TABLE_STATS_NAME, column->name, column->type.ToString());
		}
	}
}

//! The table as the current transaction sees it. A scan of the table binds to this state, and staged changes are
//! applied to it; the catalog can be ahead of it when another writer has committed since the transaction read the
//! table.
IcebergTable &GetTransactionTable(ClientContext &context, const QualifiedName &table_name) {
	auto &entry = Catalog::GetEntry(context, EntryLookupInfo(CatalogType::TABLE_ENTRY, table_name));
	if (entry.type != CatalogType::TABLE_ENTRY) {
		throw InvalidInputException("%s: '%s' is not a table", COMPUTE_TABLE_STATS_NAME, table_name.ToString());
	}
	return entry.Cast<IcebergTableSchemaVersion>().table_info;
}

//! The statistics are computed from a snapshot the catalog has. A change this transaction has not committed is not in
//! one, so the call is refused rather than leaving the caller with statistics that miss it. Statistics files staged
//! by earlier calls are no such change.
//! This is a check for the caller, made once at bind, and nothing depends on it later: the scan reads the snapshot
//! alone, whatever else the transaction, or another function of the same statement, stages for the table.
void ThrowIfTableHasPendingChanges(const IcebergTransactionData &transaction_data, const IcebergTable &table_info) {
	for (auto &update : transaction_data.updates) {
		if (update->type == IcebergTableUpdateType::SET_STATISTICS) {
			continue;
		}
		throw NotImplementedException("%s: table '%s' has uncommitted changes in this transaction; compute the "
		                              "statistics before the table is changed, or in another transaction",
		                              COMPUTE_TABLE_STATS_NAME, table_info.name);
	}
}

//! Read the columns through the attached table at the snapshot, so that the scan applies the snapshot's schema and
//! its deletes; 'read_as_latest' reads the table as a scan without a version does. 'columns' receives a reference to
//! each column of the scan, in the order of the plan's columns.
unique_ptr<LogicalOperator> BindSnapshotScan(Binder &binder, const ComputeTableStatsPlan &plan, bool read_as_latest,
                                             vector<unique_ptr<Expression>> &columns) {
	auto select = make_uniq<SelectNode>();
	for (auto &column : plan.columns) {
		//! Named with their table: a name on its own could also be a parameter of a macro the call stands in
		select->select_list.push_back(make_uniq<ColumnRefExpression>(Identifier(column.name), Identifier(SCAN_ALIAS)));
	}
	auto table = make_uniq<BaseTableRef>();
	table->SetQualifiedName(plan.table_name);
	table->alias = SCAN_ALIAS;
	if (!read_as_latest) {
		table->at_clause = make_uniq<AtClause>(Identifier("version"),
		                                       make_uniq<ConstantExpression>(Literal::Integer(plan.snapshot_id)));
	}
	select->from_table = std::move(table);

	auto scan_binder = Binder::CreateBinder(binder.context, &binder);
	auto scan = scan_binder->Bind(*select);

	auto bindings = scan.plan->GetColumnBindings();
	if (bindings.size() != plan.columns.size()) {
		throw InternalException("%s: the scan returns %llu columns for %llu analysed columns", COMPUTE_TABLE_STATS_NAME,
		                        static_cast<uint64_t>(bindings.size()), static_cast<uint64_t>(plan.columns.size()));
	}
	for (idx_t i = 0; i < bindings.size(); i++) {
		columns.push_back(make_uniq<BoundColumnRefExpression>(scan.types[i], bindings[i]));
	}
	return std::move(scan.plan);
}

unique_ptr<LogicalOperator> ComputeTableStatsBindOperator(ClientContext &context, TableFunctionBindInput &input,
                                                          TableIndex bind_index, vector<Identifier> &return_names) {
	if (!input.binder) {
		throw InternalException("%s: bind_operator called without a binder", COMPUTE_TABLE_STATS_NAME);
	}
	if (input.inputs[0].IsNull()) {
		throw InvalidInputException("%s: the table name cannot be NULL", COMPUTE_TABLE_STATS_NAME);
	}
	auto table_name =
	    ResolveMaintenanceTableName(context, input.inputs[0].GetValue<string>(), COMPUTE_TABLE_STATS_NAME);
	//! Prepared maintenance statements must resolve the catalog again before execution.
	input.binder->SetAlwaysRequireRebind();
	auto &catalog = GetMaintenanceIcebergCatalog(context, table_name, COMPUTE_TABLE_STATS_NAME);
	table_name = catalog.FoldName(table_name);
	DatabaseModificationType modification;
	modification |= DatabaseModificationType::ALTER_TABLE;
	input.binder->GetStatementProperties().RegisterDBModify(catalog, context, modification);

	optional<int64_t> snapshot_id;
	optional<vector<string>> column_names;
	for (auto &entry : input.named_parameters) {
		auto option = StringUtil::Lower(entry.first.GetIdentifierName());
		auto &value = entry.second;
		if (value.IsNull()) {
			//! Not the default: a variable that does not exist would silently become the current snapshot
			throw InvalidInputException("%s: '%s' cannot be NULL", COMPUTE_TABLE_STATS_NAME, option);
		}
		if (option == "snapshot_id") {
			snapshot_id = value.GetValue<int64_t>();
		} else if (option == "columns") {
			//! Each column once, in the order of its first mention
			column_names = vector<string>();
			case_insensitive_set_t seen;
			for (auto &child : ListValue::GetChildren(value)) {
				if (child.IsNull()) {
					column_names->clear();
					break;
				}
				auto name = child.GetValue<string>();
				if (seen.insert(name).second) {
					column_names->push_back(std::move(name));
				}
			}
			if (column_names->empty()) {
				throw InvalidInputException("%s: Columns cannot be null/empty", COMPUTE_TABLE_STATS_NAME);
			}
		}
	}

	return_names = {"statistics_file"};
	auto &table_info = GetTransactionTable(context, table_name);
	//! The statistics file is written to the table's storage
	table_info.VerifyWriteEncryptionSupported();
	ComputeTableStatsPlan plan(table_info);
	plan.table_name = std::move(table_name);
	if (table_info.transaction_data) {
		//! A write or an earlier call of this transaction targeted the table; it may have staged nothing
		ThrowIfTableHasPendingChanges(*table_info.transaction_data, table_info);
	}
	auto &metadata = table_info.GetMetadata();
	auto latest_snapshot = metadata.GetLatestSnapshot();
	auto snapshot = latest_snapshot;
	if (snapshot_id) {
		snapshot = metadata.FindSnapshotByIdInternal(*snapshot_id);
		if (!snapshot) {
			throw InvalidInputException("%s: Snapshot not found: %lld", COMPUTE_TABLE_STATS_NAME, *snapshot_id);
		}
	}
	vector<unique_ptr<Expression>> columns;
	if (!snapshot) {
		//! Nothing to analyse: no file is written and no row is returned
		return make_uniq<LogicalComputeTableStats>(bind_index.index, std::move(plan), std::move(columns));
	}
	if (!snapshot->sequence_number) {
		//! Parsing the table metadata gives every snapshot one: 0 for the snapshots of a V1 table
		throw InternalException("%s: snapshot %lld has no sequence number", COMPUTE_TABLE_STATS_NAME,
		                        snapshot->snapshot_id);
	}
	plan.snapshot_id = snapshot->snapshot_id;
	plan.sequence_number = *snapshot->sequence_number;
	plan.metadata_path = metadata.GetMetadataPath(FileSystem::GetFileSystem(context));
	//! A snapshot does not have to record its schema. The current snapshot is then read with the table's current
	//! schema, as a scan of the table reads it. The schema of an earlier snapshot is unknown, and asking for it throws.
	const bool read_as_latest =
	    !snapshot->HasSchemaId() && latest_snapshot && latest_snapshot->snapshot_id == snapshot->snapshot_id;
	if (read_as_latest && table_info.transaction_data) {
		//! A scan without a version is given the table's transaction data, which a write or an earlier call created,
		//! and then also reads what is staged for the table by the time it runs: no scan of the snapshot any more.
		//! Without transaction data at bind it reads the snapshot.
		throw NotImplementedException("%s: table '%s' was already analysed or targeted by a write in this "
		                              "transaction, and its current snapshot records no 'schema-id': such a snapshot "
		                              "can be analysed once in a transaction, before any write to the table",
		                              COMPUTE_TABLE_STATS_NAME, table_info.name);
	}
	auto &schema = read_as_latest ? metadata.GetLatestSchema() : metadata.GetSchemaFromId(snapshot->GetSchemaId());
	if (column_names) {
		SelectColumns(schema, *column_names, plan);
	} else {
		SelectColumns(schema, plan);
	}

	auto scan = BindSnapshotScan(*input.binder, plan, read_as_latest, columns);
	auto result = make_uniq<LogicalComputeTableStats>(bind_index.index, std::move(plan), std::move(columns));
	result->children.push_back(std::move(scan));
	return std::move(result);
}

} // namespace

TableFunctionSet IcebergFunctions::GetIcebergComputeTableStatsFunction() {
	TableFunctionSet function_set(COMPUTE_TABLE_STATS_NAME);
	TableFunction function(COMPUTE_TABLE_STATS_NAME,
	                       FunctionSignature().AddPositionalOnly("table_name", LogicalType::VARCHAR), nullptr);
	function.bind_operator = ComputeTableStatsBindOperator;
	function.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("snapshot_id", LogicalType::BIGINT).Add("columns", LogicalType::LIST(LogicalType::VARCHAR));
	});
	function_set.AddFunction(function);
	return function_set;
}

} // namespace duckdb
