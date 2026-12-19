#pragma once

#include "iceberg_options.hpp"
#include "catalog/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "storage/iceberg_file_secret.hpp"

namespace duckdb {

struct IcebergResolvedMetadata {
	IcebergResolvedMetadata(string table_location_p, shared_ptr<const IcebergTableMetadata> metadata_p,
	                        IcebergFileSecret file_secret_p = {})
	    : table_location(std::move(table_location_p)), metadata(std::move(metadata_p)),
	      file_secret(std::move(file_secret_p)) {
	}

	string ResolveStatisticsPath(const string &path, const IcebergOptions &options, FileSystem &fs) const;

	string table_location;
	shared_ptr<const IcebergTableMetadata> metadata;
	IcebergFileSecret file_secret;
};

struct IcebergCatalogLookup {
	//! Parse a 'table', 'schema.table' or 'catalog.schema.table' string, or a longer path into an attached catalog
	static QualifiedName ParseTableName(ClientContext &context, const string &input_string);
	//! Look up a table named by a 'table', 'schema.table' or 'catalog.schema.table' string
	static optional_ptr<CatalogEntry> GetTableEntry(ClientContext &context, string &input_string);
	//! Look up a catalog entry of 'type' named by a 'name', 'schema.name' or 'catalog.schema.name' string
	static optional_ptr<CatalogEntry> GetCatalogEntry(ClientContext &context, CatalogType type,
	                                                  const string &input_string, OnEntryNotFound if_not_found);
	//! For functions that take either a table name or a table location: the catalog table the string names, or
	//! nullptr when it names a location (or nothing in the catalog)
	static optional_ptr<CatalogEntry> TryGetCatalogTable(ClientContext &context, const string &input);
	//! The 'catalog.schema.table' name of a table entry
	static QualifiedName GetQualifiedTableName(CatalogEntry &table_entry);
	static optional_ptr<SchemaCatalogEntry> GetSchemaEntry(ClientContext &context, string &input_string);
	static string GetStorageLocation(ClientContext &context, const string &input);
	static IcebergResolvedMetadata ResolveTableMetadata(ClientContext &context, const string &input,
	                                                    const IcebergOptions &options);
};

} // namespace duckdb
