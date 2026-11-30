#include "maintenance/maintenance_table_loader.hpp"
#include "common/iceberg_utils.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/enums/on_entry_not_found.hpp"
#include "duckdb/common/exception.hpp"

#include "catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/iceberg_schema_set.hpp"
#include "catalog/rest/iceberg_table_set.hpp"

namespace duckdb {

QualifiedName ResolveMaintenanceTableName(ClientContext &context, const string &identifier, const char *function_name) {
	auto name = IcebergUtils::ParseTableName(context, identifier);
	if (name.Path().size() >= 3) {
		return name;
	}
	//! The plan reloads the table by name when it runs, so keep the name it resolved to now
	auto &entry = Catalog::GetEntry(context, EntryLookupInfo(CatalogType::TABLE_ENTRY, std::move(name)));
	if (!IcebergUtils::IsIcebergCatalog(entry.Cast<InCatalogEntry>().catalog)) {
		throw InvalidInputException("%s: '%s' is not an Iceberg table", function_name, identifier);
	}
	return IcebergUtils::GetQualifiedTableName(entry);
}

static IcebergSchemaEntry &LoadIcebergSchema(ClientContext &context, const QualifiedName &table_name,
                                             const string &function_name) {
	auto &iceberg_catalog = GetMaintenanceIcebergCatalog(context, table_name, function_name);
	auto &schema_set = iceberg_catalog.GetSchemas();
	schema_set.LoadEntries(context);
	auto schema_name = IcebergCatalog::GetNamespaceKey(table_name.SchemaPath());
	auto schema_entry_opt = schema_set.GetEntry(context, schema_name, OnEntryNotFound::RETURN_NULL);
	if (!schema_entry_opt) {
		throw InvalidInputException("%s: schema '%s' not found in catalog '%s'", function_name, schema_name,
		                            table_name.Catalog().GetIdentifierName());
	}
	return schema_entry_opt->Cast<IcebergSchemaEntry>();
}

IcebergCatalog &GetMaintenanceIcebergCatalog(ClientContext &context, const QualifiedName &table_name,
                                             const string &function_name) {
	auto &catalog = Catalog::GetCatalog(context, table_name.Catalog());
	if (catalog.GetCatalogType() != "iceberg") {
		throw InvalidInputException("%s: catalog '%s' is not an Iceberg catalog (type='%s')", function_name,
		                            table_name.Catalog().GetIdentifierName(), catalog.GetCatalogType());
	}
	return catalog.Cast<IcebergCatalog>();
}

shared_ptr<IcebergTable> ReloadIcebergTableShared(ClientContext &context, const QualifiedName &table_name,
                                                  const string &function_name, bool force_refresh) {
	auto &iceberg_schema = LoadIcebergSchema(context, table_name, function_name);
	auto &tables = iceberg_schema.tables;
	auto table_name_string = table_name.Name().GetIdentifierName();
	auto table_info = IcebergTable::CreatePlaceholder(iceberg_schema.ParentCatalog().Cast<IcebergCatalog>(),
	                                                  iceberg_schema, table_name_string);
	if (force_refresh) {
		table_info->RefreshFromCatalog(context);
	} else if (!tables.FillEntry(context, *table_info)) {
		throw InvalidInputException("%s: table '%s' not found in schema '%s.%s'", function_name, table_name_string,
		                            table_name.Catalog().GetIdentifierName(),
		                            IcebergCatalog::GetNamespaceKey(table_name.SchemaPath()));
	}
	return table_info;
}

} // namespace duckdb
