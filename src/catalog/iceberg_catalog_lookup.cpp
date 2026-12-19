#include "iceberg_options.hpp"
#include "catalog/iceberg_catalog_lookup.hpp"
#include "catalog/iceberg_catalog.hpp"
#include "catalog/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "catalog/catalog_entry/table/iceberg_table.hpp"
#include "catalog/iceberg_file_credentials.hpp"
#include "storage/metadata/iceberg_table_metadata_io.hpp"
#include "storage/iceberg_file_utils.hpp"
#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/common/path.hpp"

namespace duckdb {

static string ExtractIcebergScanPath(const string &sql) {
	auto lower_sql = StringUtil::Lower(sql);
	auto start = lower_sql.find("iceberg_scan('");
	if (start == string::npos) {
		throw InvalidInputException("Could not find ICEBERG_SCAN in referenced view");
	}
	start += 14;
	auto end = sql.find("\'", start);
	if (end == string::npos) {
		throw InvalidInputException("Could not find end of the ICEBERG_SCAN in referenced view");
	}
	return sql.substr(start, end - start);
}

//! File names have dots too, so a longer name is only a nested schema path when it starts with an attached catalog
static bool IsNestedCatalogPath(ClientContext &context, const string &input, const vector<Identifier> &components) {
	if (components.size() <= 3 || input.find_first_of("/\\") != string::npos) {
		return false;
	}
	for (auto &component : components) {
		if (component.empty()) {
			return false;
		}
	}
	return Catalog::GetCatalogEntry(context, components[0]) != nullptr;
}

QualifiedName IcebergCatalogLookup::ParseTableName(ClientContext &context, const string &input_string) {
	auto components = QualifiedName::ParseComponents(input_string);
	if (components.empty()) {
		throw InvalidInputException("Table name is empty");
	}
	if (components.size() > 3 && !IsNestedCatalogPath(context, input_string, components)) {
		throw InvalidInputException("Too many identifiers in table name %s", input_string);
	}
	vector<Identifier> path;
	for (auto &component : components) {
		if (component.empty()) {
			throw InvalidInputException("Table name %s has an empty component", input_string);
		}
		path.emplace_back(component);
	}
	return QualifiedName::FromPath(std::move(path));
}

optional_ptr<CatalogEntry> IcebergCatalogLookup::GetTableEntry(ClientContext &context, string &input_string) {
	return GetCatalogEntry(context, CatalogType::TABLE_ENTRY, input_string, OnEntryNotFound::THROW_EXCEPTION);
}

optional_ptr<CatalogEntry> IcebergCatalogLookup::GetCatalogEntry(ClientContext &context, CatalogType type,
                                                                 const string &input_string,
                                                                 OnEntryNotFound if_not_found) {
	//! Resolved as a reference in a query is: 'name' and 'schema.name' through the search path, so after
	//! 'USE catalog.schema' they name entries of that catalog
	EntryLookupInfo lookup_info(type, ParseTableName(context, input_string));
	return Catalog::GetEntry(context, lookup_info, if_not_found);
}

optional_ptr<CatalogEntry> IcebergCatalogLookup::TryGetCatalogTable(ClientContext &context, const string &input) {
	auto components = QualifiedName::ParseComponents(input);
	if (components.size() == 3) {
		EntryLookupInfo table_info(
		    CatalogType::TABLE_ENTRY,
		    QualifiedName(Identifier(components[0]), Identifier(components[1]), Identifier(components[2])));
		return Catalog::GetEntry(context, table_info, OnEntryNotFound::RETURN_NULL);
	}
	if (IsNestedCatalogPath(context, input, components)) {
		return GetCatalogEntry(context, CatalogType::TABLE_ENTRY, input, OnEntryNotFound::RETURN_NULL);
	}
	//! A shorter string could also be a table location: anything that looks like a path, or is an existing file or
	//! directory, stays a location
	if (components.empty() || components.size() > 3 || input.find_first_of("/\\") != string::npos ||
	    input.find("://") != string::npos) {
		return nullptr;
	}
	for (auto &component : components) {
		if (component.empty()) {
			return nullptr;
		}
	}
	auto &fs = FileSystem::GetFileSystem(context);
	if (fs.FileExists(input) || fs.DirectoryExists(input)) {
		return nullptr;
	}
	try {
		return GetCatalogEntry(context, CatalogType::TABLE_ENTRY, input, OnEntryNotFound::RETURN_NULL);
	} catch (CatalogException &) {
		// e.g. 'a.b' where 'a' is neither a catalog nor a schema
		return nullptr;
	} catch (BinderException &) {
		return nullptr;
	}
}

QualifiedName IcebergCatalogLookup::GetQualifiedTableName(CatalogEntry &table_entry) {
	auto &entry = table_entry.Cast<InCatalogEntry>();
	return entry.ParentSchema().GetQualifiedName(entry.name);
}

optional_ptr<SchemaCatalogEntry> IcebergCatalogLookup::GetSchemaEntry(ClientContext &context, string &input_string) {
	auto qualified_name = QualifiedName::ParseComponents(input_string);
	auto default_db = DatabaseManager::GetDefaultDatabase(context);

	switch (qualified_name.size()) {
	case 1: {
		// input: schema
		// we assume the catalog from context
		auto &catalog = Catalog::GetCatalog(context, Identifier(default_db));
		return catalog.GetSchema(context, Identifier(qualified_name[0]), OnEntryNotFound::THROW_EXCEPTION);
	}
	default: {
		// input: catalog.schema (schema may contain dots for nested namespaces)
		auto catalog_name = qualified_name[0];
		vector<string> schema_parts(qualified_name.begin() + 1, qualified_name.end());
		auto schema_name = StringUtil::Join(schema_parts, IcebergSchemaEntry::NAMESPACE_DELIMITER);
		auto lookup_info = EntryLookupInfo(CatalogType::SCHEMA_ENTRY,
		                                   QualifiedName(catalog_name, Identifier(), Identifier(schema_name)));
		auto retriever = CatalogEntryRetriever(context);
		return retriever.GetSchema(lookup_info, OnEntryNotFound::THROW_EXCEPTION);
	}
	}
}

string IcebergCatalogLookup::GetStorageLocation(ClientContext &context, const string &input) {
	auto qualified_name = QualifiedName::ParseComponents(input);
	string storage_location = input;

	do {
		if (qualified_name.size() != 3 && !IsNestedCatalogPath(context, input, qualified_name)) {
			break;
		}
		//! Fully qualified table reference, let's do a lookup
		auto catalog_entry = TryGetCatalogTable(context, input);
		if (!catalog_entry) {
			break;
		}
		if (catalog_entry->type == CatalogType::VIEW_ENTRY) {
			//! This is a view, which we will assume is wrapping an ICEBERG_SCAN(...) query
			auto &view_entry = catalog_entry->Cast<ViewCatalogEntry>();
			auto &sql = view_entry.sql;
			storage_location = ExtractIcebergScanPath(sql);
			break;
		}
		if (catalog_entry->type == CatalogType::TABLE_ENTRY) {
			//! This is a IRCTableEntry, set up the scan from this
			auto &table = catalog_entry->Cast<TableCatalogEntry>();
			if (table.catalog.GetCatalogType() != "iceberg") {
				throw InvalidInputException("Table %s is not an Iceberg table", input);
			}
			auto &table_entry = catalog_entry->Cast<IcebergTableSchemaVersion>();
			storage_location = table_entry.table_info.GetMetadata().GetLocation();
			// Prepare Iceberg Scan from entry will create the secret needed to access the table
			table_entry.PrepareIcebergScanFromEntry(context);
			break;
		}
	} while (false);
	return storage_location;
}

IcebergResolvedMetadata IcebergCatalogLookup::ResolveTableMetadata(ClientContext &context, const string &input,
                                                                   const IcebergOptions &options) {
	{
		auto catalog_entry = TryGetCatalogTable(context, input);
		if (catalog_entry && catalog_entry->type == CatalogType::TABLE_ENTRY) {
			auto &table = catalog_entry->Cast<TableCatalogEntry>();
			if (table.catalog.GetCatalogType() != "iceberg") {
				throw InvalidInputException("Table %s is not an Iceberg table", input);
			}

			auto &iceberg_table = catalog_entry->Cast<IcebergTableSchemaVersion>();
			iceberg_table.PrepareIcebergScanFromEntry(context);
			auto &metadata = iceberg_table.table_info.GetMetadata();
			return IcebergResolvedMetadata(
			    metadata.GetLocation(), iceberg_table.table_info.GetMetadataOwner(),
			    IcebergFileSecret(IcebergFileCredentialsCallback::Get(context, iceberg_table.table_info),
			                      std::to_string(iceberg_table.table_info.catalog.GetOid())));
		}
	}

	auto table_location = GetStorageLocation(context, input);
	auto &fs = FileSystem::GetFileSystem(context);
	auto metadata_path = IcebergTableMetadataIO::GetMetaDataPath(context, table_location, fs, options);
	auto table_metadata =
	    IcebergTableMetadataIO::Parse(metadata_path, fs, options.metadata_compression_codec, context.GetContext());
	if (table_location == metadata_path) {
		table_location = table_metadata.location.value_or("");
		if (options.allow_moved_paths || (table_metadata.format_version >= 4 && !table_metadata.location)) {
			auto parent = Path::FromString(metadata_path).Parent();
			if (fs.ExtractName(parent.ToString()) == "metadata") {
				table_location = parent.Parent().ToString();
			}
		}
	}
	auto metadata = make_shared_ptr<const IcebergTableMetadata>(
	    IcebergTableMetadata::FromTableMetadata(table_metadata, table_location));
	return IcebergResolvedMetadata(std::move(table_location), std::move(metadata));
}

string IcebergResolvedMetadata::ResolveStatisticsPath(const string &path, const IcebergOptions &options,
                                                      FileSystem &fs) const {
	if (!FileSystem::IsRemoteFile(path) && !StringUtil::StartsWith(path, "/") && !fs.IsPathAbsolute(path)) {
		return fs.JoinPath(table_location, path);
	}
	return options.allow_moved_paths ? IcebergFileUtils::GetFullPath(table_location, path, fs) : path;
}

} // namespace duckdb
