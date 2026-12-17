#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"

#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/storage/table_storage_info.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "duckdb/common/named_parameter_map.hpp"

#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "catalog/rest/api/catalog_api.hpp"
#include "planning/iceberg_multi_file_reader.hpp"
#include "planning/iceberg_multi_file_reader.hpp"
#include "catalog/rest/storage/authorization/sigv4.hpp"
#include "rest_catalog/objects/list.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "common/iceberg_default.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/iceberg_file_credentials.hpp"
#include "common/iceberg_constants.hpp"

namespace duckdb {
class OAuth2Authorization;
constexpr column_t IcebergMultiFileReader::COLUMN_IDENTIFIER_LAST_SEQUENCE_NUMBER;

IcebergTableSchemaVersion::IcebergTableSchemaVersion(IcebergTable &table_info, Catalog &catalog,
                                                     SchemaCatalogEntry &schema, CreateTableInfo &info,
                                                     optional_idx schema_id)
    : TableCatalogEntry(catalog, schema, info), columns(std::move(info.columns)), table_info(table_info),
      schema_id(schema_id) {
	this->internal = false;
}

const ColumnList &IcebergTableSchemaVersion::GetColumns() const {
	return columns;
}

unique_ptr<BaseStatistics> IcebergTableSchemaVersion::GetStatistics(ClientContext &context, column_t column_id) {
	return nullptr;
}

void IcebergTableSchemaVersion::PrepareIcebergScanFromEntry(ClientContext &context) const {
	table_info.LoadCredentials(context);
}

TableFunction IcebergTableSchemaVersion::GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data,
                                                         const EntryLookupInfo &lookup) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto &system_catalog = Catalog::GetSystemCatalog(db);
	auto data = CatalogTransaction::GetSystemTransaction(db);
	auto &catalog_schema = system_catalog.GetSchema(data, Identifier::DefaultSchema());
	auto catalog_entry = catalog_schema.GetEntry(data, CatalogType::TABLE_FUNCTION_ENTRY, "iceberg_scan");
	if (!catalog_entry) {
		throw InvalidInputException("Function with name \"iceberg_scan\" not found!");
	}
	auto &iceberg_scan_function_set = catalog_entry->Cast<TableFunctionCatalogEntry>();
	auto iceberg_scan_function =
	    *iceberg_scan_function_set.functions.GetFunctionByArguments(context, {LogicalType::VARCHAR});
	PrepareIcebergScanFromEntry(context);

	if (!schema_id.IsValid()) {
		throw InternalException(
		    "GetScanFunction was called with a dummy IcebergTableSchemaVersion, this should never happen");
	}
	const auto schema_id = this->schema_id.GetIndex();
	const auto &metadata = table_info.GetMetadata();
	const auto &iceberg_schema = metadata.GetSchemaFromId(schema_id);

	// The pinned metadata object's current snapshot is the transaction-visible head. Only an explicit AT clause
	// selects a different snapshot.
	auto snapshot_lookup = GetSnapshotLookup(lookup.GetAtClause());

	IcebergSnapshotScanInfo snapshot_info;
	snapshot_info = metadata.GetSnapshot(snapshot_lookup);
	//! Override whatever schema id the lookup resulted in
	//! The schema is preset by the IcebergCatalogEntry and we can not deviate from that
	snapshot_info.schema_id = schema_id;

	auto &fs = FileSystem::GetFileSystem(context);
	auto scan_info = make_shared_ptr<IcebergScanInfo>(
	    metadata.GetMetadataPath(fs), table_info.GetMetadataOwner(), snapshot_info, iceberg_schema,
	    IcebergFileSecret(IcebergFileCredentialsCallback::Get(context, table_info),
	                      std::to_string(table_info.catalog.GetOid())));
	auto &transaction = IcebergTransaction::Get(context, catalog);
	scan_info->serialization_transaction_id = transaction.scan_serialization_id;
	scan_info->serialization_query_id = context.transaction.GetActiveQuery();
	if (table_info.transaction_data && snapshot_lookup.IsLatest()) {
		scan_info->transaction_data = table_info.transaction_data.get();
	}

	iceberg_scan_function.function_info = scan_info;
	named_argument_map_t param_map;
	vector<LogicalType> return_types;
	vector<Identifier> names;
	TableFunctionRef empty_ref;

	// Set the S3 path as input to table function
	const auto &storage_location = metadata.location;
	vector<Value> inputs = {storage_location};
	BoundTableFunction bound_table_function(iceberg_scan_function);
	TableFunctionBindInput bind_input(inputs, param_map, return_types, names, nullptr, nullptr, bound_table_function,
	                                  empty_ref);
	auto result = iceberg_scan_function.bind(context, bind_input, return_types, names);
	bind_data = std::move(result);
	auto &file_bind_data = bind_data->Cast<MultiFileBindData>();
	file_bind_data.virtual_columns = GetVirtualColumns();
	D_ASSERT(file_bind_data.file_list);
	auto &ic_file_list = file_bind_data.file_list->Cast<IcebergMultiFileList>();
	ic_file_list.SetTable(*this);
	return iceberg_scan_function;
}

IcebergSnapshotLookup IcebergTableSchemaVersion::GetSnapshotLookup(optional_ptr<BoundAtClause> at) const {
	//! The branch the data changes of this transaction go to, which its table metadata points at instead of main
	auto &transaction_data = table_info.transaction_data;
	auto write_branch = transaction_data ? transaction_data->write_branch : string(IcebergConstants::MainBranch);
	if (!ref_lookup) {
		auto lookup = IcebergSnapshotLookup::FromAtClause(at);
		if (lookup.IsLatest() && write_branch != IcebergConstants::MainBranch) {
			throw InvalidInputException(
			    "Cannot read the main branch of table \"%s\" after writing to branch %s in the same transaction",
			    table_info.name, write_branch);
		}
		return lookup;
	}
	if (at) {
		//! Spark's errors for a selector combined with time travel
		if (selector->IsBranch()) {
			throw InvalidInputException("Can't time travel in branch");
		}
		throw InvalidInputException("Can't time travel using selector and AT clause at the same time");
	}
	//! The branch, with the changes of this transaction
	if (selector->IsBranch() && transaction_data && selector->value == write_branch) {
		return IcebergSnapshotLookup::FromLatest();
	}
	return *ref_lookup;
}

QualifiedName IcebergTableSchemaVersion::GetLookupName() const {
	auto qualified_name = ParentSchema().GetQualifiedName(name);
	if (!ref_lookup) {
		return qualified_name;
	}
	auto path = qualified_name.Path();
	path.emplace_back(selector->ToString());
	return QualifiedName::FromPath(std::move(path));
}

void IcebergTableSchemaVersion::VerifyWriteTarget() const {
	if (!ref_lookup) {
		return;
	}
	if (selector->IsBranch() || selector->type == IcebergTableSelectorType::TAG) {
		auto ref = table_info.GetMetadata().FindRef(selector->value);
		if (ref && ref->type == IcebergConstants::RefTypeTag) {
			throw InvalidInputException("%s is a tag, not a branch. Tags cannot be targets for producing snapshots",
			                            selector->value);
		}
	}
	if (!selector->IsBranch()) {
		throw InvalidInputException("Cannot write to \"%s.%s\": only a branch can be written", name,
		                            selector->ToString());
	}
}

TableFunction IcebergTableSchemaVersion::GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) {
	throw InternalException("IcebergTableSchemaVersion::GetScanFunction called without entry lookup info");
}

virtual_column_map_t IcebergTableSchemaVersion::GetVirtualColumns() const {
	return VirtualColumns(table_info.GetMetadata().iceberg_version);
}

virtual_column_map_t IcebergTableSchemaVersion::VirtualColumns(int32_t iceberg_version) {
	virtual_column_map_t result;
	result.emplace(MultiFileReader::COLUMN_IDENTIFIER_FILENAME, TableColumn("filename", LogicalType::VARCHAR));
	result.emplace(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER,
	               TableColumn("file_row_number", LogicalType::BIGINT));
	//! Bound by a scan that needs no column, so that it reads none
	result.emplace(COLUMN_IDENTIFIER_EMPTY, TableColumn("", LogicalType::BOOLEAN));
	//! Row lineage columns only exist for format version >= 3
	if (iceberg_version >= 3) {
		result.emplace(COLUMN_IDENTIFIER_ROW_ID, TableColumn("_row_id", LogicalType::BIGINT));
		result.emplace(IcebergMultiFileReader::COLUMN_IDENTIFIER_LAST_SEQUENCE_NUMBER,
		               TableColumn("_last_updated_sequence_number", LogicalType::BIGINT));
	}
	return result;
}

//! NOTE: IcebergDelete::FindIcebergScan needs to change in tandem with this method
vector<column_t> IcebergTableSchemaVersion::GetRowIdColumns() const {
	vector<column_t> result;
	//! MERGE interprets a NULL first row-ID column as an absent target, so physical identity comes first.
	result.push_back(MultiFileReader::COLUMN_IDENTIFIER_FILENAME);
	result.push_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
	auto &table_metadata = table_info.GetMetadata();
	if (table_metadata.iceberg_version >= 3) {
		//! Preserve assigned lineage on UPDATE; pending rows may have no assigned ID.
		result.push_back(COLUMN_IDENTIFIER_ROW_ID);
	}
	return result;
}

LogicalType IcebergTableSchemaVersion::GetExpectedTypeForInsert(const ColumnDefinition &column) const {
	auto type = column.Type();
	if (type.id() == LogicalTypeId::STRUCT) {
		return LogicalType::INVALID;
	}
	return type;
}

unique_ptr<Expression>
IcebergTableSchemaVersion::GetDefaultExpressionForColumn(ClientContext &context, const LogicalType &input_type,
                                                         const LogicalType &result_type, ColumnBinding binding,
                                                         const Expression &constant_value) const {
	return IcebergDefaultProjectionResolver::ResolveDefault(context, input_type, result_type, binding, constant_value);
}

TableStorageInfo IcebergTableSchemaVersion::GetStorageInfo(ClientContext &context) {
	TableStorageInfo result;
	// TODO fill info
	return result;
}

} // namespace duckdb
