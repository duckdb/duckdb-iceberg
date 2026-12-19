//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/iceberg_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/printer.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/storage/external_file_cache/caching_file_system.hpp"
#include "duckdb/planner/expression.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "planning/iceberg_file_secret.hpp"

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

class IcebergUtils {
public:
	//! Downloads a file fully into a string
	static string FileToString(const OpenFileInfo &file, FileSystem &fs,
	                           optional_ptr<Context> remote_cache_context = nullptr);
	//! Downloads a gz file fully into a string
	static string GzFileToString(const OpenFileInfo &file, FileSystem &fs,
	                             optional_ptr<Context> remote_cache_context = nullptr);
	//! Somewhat hacky function that allows relative paths in iceberg tables to be resolved,
	//! used for the allow_moved_paths debug option which allows us to test with iceberg tables that
	//! were moved without their paths updated
	static string GetFullPath(const string &iceberg_path, const string &relative_file_path, FileSystem &fs);
	//! V4 locations with a URI scheme are absolute. Other locations are joined to the table base with '/'.
	//! A relative location with a '..' path component is rejected.
	static string ResolveTableRelativeLocation(const string &table_location, const string &location);
	//! Persist paths under the table base as relative references in V4 snapshots.
	static string RelativizeLocation(const string &table_location, const string &path);
	//! Identity of an already resolved data path. In a V4 tree a legacy absolute local path acquires its file scheme.
	static string DeletePathKey(string path, bool qualify = true);
	static string GetStorageLocation(ClientContext &context, const string &input);
	static IcebergResolvedMetadata ResolveTableMetadata(ClientContext &context, const string &input,
	                                                    const IcebergOptions &options);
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
	static idx_t CountOccurrences(const string &input, const string &to_find);
	static CopyFunctionCatalogEntry &GetCopyFunction(ClientContext &context, const Identifier &name);
	static idx_t ParseByteSizeOptionallyFormatted(const string &input);
	static int64_t AddFileSizeChecked(int64_t total, int64_t file_size_in_bytes);
	static timestamp_ms_t GetTransactionStartTimeMS(ClientContext &context);
	static bool IsIcebergCatalog(Catalog &catalog);
	//! Extract the nested field at 'child_indexes' (0-based, one per struct level) from 'column' with struct_extract_at
	static unique_ptr<Expression> ExtractStructField(ClientContext &context, unique_ptr<Expression> column,
	                                                 const vector<idx_t> &child_indexes);
};

} // namespace duckdb
