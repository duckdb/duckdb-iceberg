#include "catalog/iceberg_catalog.hpp"

#include "duckdb/storage/database_size.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"

#include "catalog/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "catalog/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/catalog_entry/table/iceberg_table.hpp"
#include "catalog/transaction/iceberg_transaction.hpp"
#include "catalog/rest/api/catalog_api.hpp"
#include "catalog/rest/api/catalog_utils.hpp"
#include "common/iceberg_utils.hpp"
#include "iceberg_logging.hpp"
#include "catalog/rest/api/api_utils.hpp"
#include "rest_catalog/objects/catalog_config.hpp"

namespace duckdb {

IcebergCatalog::IcebergCatalog(AttachedDatabase &db_p, AccessMode access_mode, IcebergAttachOptions &attach_options_p,
                               string attach_path_p, unique_ptr<IcebergCatalogBackend> backend_p)
    : Catalog(db_p), access_mode(access_mode), attach_options(attach_options_p), attach_path(std::move(attach_path_p)),
      backend(std::move(backend_p)), schemas(*this) {
	D_ASSERT(backend);
}

IcebergCatalog::~IcebergCatalog() = default;

//===--------------------------------------------------------------------===//
// Catalog API
//===--------------------------------------------------------------------===//

void IcebergCatalog::Initialize(bool load_builtin) {
}

void IcebergCatalog::OnDetach(ClientContext &context) {
	GetBackend().OnDetach(context);
}

void IcebergCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
	schemas.Scan(context, [&](CatalogEntry &schema) { callback(schema.Cast<IcebergSchemaEntry>()); });
}

optional_ptr<SchemaCatalogEntry> IcebergCatalog::LookupSchema(CatalogTransaction transaction,
                                                              const EntryLookupInfo &schema_lookup,
                                                              OnEntryNotFound if_not_found) {
	// a nested path names one namespace, as does a single part with dots
	auto &path = schema_lookup.GetQualifiedName().Path();
	auto schema_name = FoldIdentifier(GetNamespaceKey(path, path.size() > 1 ? 1 : 0));
	auto entry = schemas.GetEntry(transaction.GetContext(), schema_name, if_not_found);
	if (!entry && if_not_found != OnEntryNotFound::RETURN_NULL) {
		throw CatalogException(schema_lookup.GetErrorContext(), "Schema with name \"%s\" not found", schema_name);
	}

	return reinterpret_cast<SchemaCatalogEntry *>(entry.get());
}

optional<Identifier> IcebergCatalog::GetDefaultSchema() const {
	return default_schema;
}

string IcebergCatalog::FoldIdentifier(const string &name) const {
	if (attach_options.identifier_case == IcebergIdentifierCase::LOWERCASE) {
		return StringUtil::Lower(name);
	}
	return name;
}

string IcebergCatalog::GetNamespaceKey(const vector<Identifier> &schema_path, idx_t start) {
	string result;
	for (idx_t i = start; i < schema_path.size(); i++) {
		if (schema_path[i].empty()) {
			continue;
		}
		if (!result.empty()) {
			result += IcebergSchemaEntry::NAMESPACE_DELIMITER;
		}
		result += schema_path[i].GetIdentifierName();
	}
	return result;
}

QualifiedName IcebergCatalog::FoldName(const QualifiedName &name) const {
	if (attach_options.identifier_case == IcebergIdentifierCase::PRESERVE_CASE) {
		return name;
	}
	auto path = name.Path();
	for (idx_t i = name.Catalog().empty() ? 0 : 1; i < path.size(); i++) {
		path[i] = Identifier(FoldIdentifier(path[i].GetIdentifierName()));
	}
	return QualifiedName::FromPath(std::move(path));
}

optional_ptr<CatalogEntry> IcebergCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	optional_ptr<ClientContext> context = transaction.GetContext();
	if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		throw NotImplementedException(
		    "CREATE OR REPLACE not supported in DuckDB-Iceberg. Please use separate Drop and Create Statements");
	}

	D_ASSERT(context);
	info.SetQualifiedName(FoldName(info.GetQualifiedName()));
	auto &iceberg_transaction = IcebergTransaction::Get(*context, *this);
	auto schema_path = info.ParentSchemas();
	schema_path.push_back(info.SchemaName());
	auto schema_name = GetNamespaceKey(schema_path);
	auto created_schema = iceberg_transaction.created_schemas.CheckPending(schema_name, info.on_conflict);
	if (created_schema) {
		return created_schema.get();
	}

	const bool recreates = iceberg_transaction.deleted_schemas.count(schema_name) > 0;
	bool schema_exists = !recreates && GetBackend().NamespaceExists(*context, GetBackend().ParseNamespace(schema_name));

	if (schema_exists) {
		if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			// Schema already exists on the server - get or create a local entry and return it
			auto entry = schemas.GetEntry(*context, schema_name, OnEntryNotFound::RETURN_NULL);
			if (entry) {
				return entry;
			}
			auto new_schema = schemas.MakeEntry(*context, GetBackend().ParseNamespace(schema_name).levels);
			schemas.AddEntry(schema_name, new_schema);
			iceberg_transaction.schemas[schema_name] = new_schema;
			return new_schema.get();
		}
		throw CatalogException("Schema with name %s already exists", Identifier(schema_name));
	}

	// Schema does not exist - stage it locally and defer the server creation and catalog publication to commit
	iceberg_transaction.ValidateCommit(IcebergCatalogChange::NAMESPACE);
	auto new_schema = schemas.MakeEntry(*context, GetBackend().ParseNamespace(schema_name).levels);
	auto result = new_schema.get();
	if (recreates) {
		// The schema this transaction dropped is created again: the commit drops the namespace, then creates it, so
		// it starts with the properties of a new namespace rather than those of the dropped one
		iceberg_transaction.ResetSchemaProperties(
		    new_schema->namespace_items,
		    GetBackend().NewNamespaceProperties(IcebergNamespace(new_schema->namespace_items)));
	}
	iceberg_transaction.created_schemas.Add(schema_name, std::move(new_schema), info.on_conflict);
	return result;
}

void IcebergCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	auto cascade_only = GetBackend().Capabilities().drop_namespace == IcebergDropNamespaceMode::CASCADE_ONLY;
	if (info.cascade && !cascade_only) {
		throw NotImplementedException(
		    "DROP SCHEMA <schema_name> CASCADE is not supported for Iceberg schemas currently");
	}
	if (!info.cascade && cascade_only) {
		throw NotImplementedException("DROP SCHEMA without CASCADE is not supported for AWS Glue: deleting a namespace "
		                              "also deletes its tables. Use DROP SCHEMA <schema_name> CASCADE");
	}
	info.SetQualifiedName(FoldName(info.GetQualifiedName()));

	auto &iceberg_transaction = IcebergTransaction::Get(context, *this);
	auto &path = info.GetQualifiedName().Path();
	auto schema_name = GetNamespaceKey(path, path.size() > 1 ? 1 : 0);
	bool schema_exists = iceberg_transaction.created_schemas.Contains(schema_name) ||
	                     GetBackend().NamespaceExists(context, GetBackend().ParseNamespace(schema_name));

	if (!schema_exists) {
		if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
			// remove the entry if it exists locally
			// it could have been created during the bind phase.
			GetSchemas().RemoveEntry(schema_name, false);
			return;
		}
		throw CatalogException("Schema with name %s does not exist", Identifier(schema_name));
	}

	if (iceberg_transaction.created_schemas.Contains(schema_name)) {
		// Dropping a schema this transaction created undoes the create. If the transaction dropped the schema
		// before creating it again, the earlier drop stays.
		iceberg_transaction.ValidateCommit(IcebergCatalogChange::NAMESPACE);
		iceberg_transaction.created_schemas.Remove(schema_name);
		iceberg_transaction.DiscardSchemaProperties(GetBackend().ParseNamespace(schema_name).levels);
		return;
	}

	// Schema exists - defer the server deletion to commit
	if (!iceberg_transaction.deleted_schemas.count(schema_name)) {
		iceberg_transaction.ValidateCommit(IcebergCatalogChange::NAMESPACE);
		iceberg_transaction.deleted_schemas.insert(schema_name);
		iceberg_transaction.DiscardSchemaProperties(GetBackend().ParseNamespace(schema_name).levels);
	}
}

unique_ptr<LogicalOperator> IcebergCatalog::BindCreateIndex(Binder &binder, CreateStatement &stmt,
                                                            TableCatalogEntry &table,
                                                            unique_ptr<LogicalOperator> plan) {
	throw NotImplementedException("IcebergCatalog BindCreateIndex");
}

bool IcebergCatalog::InMemory() {
	return false;
}

string IcebergCatalog::GetDBPath() {
	return attach_path;
}

DatabaseSize IcebergCatalog::GetDatabaseSize(ClientContext &context) {
	DatabaseSize size;
	return size;
}

ErrorData IcebergCatalog::SupportsCreateTable(BoundCreateTableInfo &info) {
	return ErrorData();
}

IcebergSchemaSet &IcebergCatalog::GetSchemas() {
	return schemas;
}

//===--------------------------------------------------------------------===//
// Attach
//===--------------------------------------------------------------------===//

//! Streamlined initialization for recognized catalog types

void IcebergCatalog::SetAttachOptions(const unordered_map<string, Value> &options) {
	normalized_attach_options = NormalizeIcebergAttachOptions(options);
}

bool IcebergCatalog::HasConflictingAttachOptions(const string &path, const AttachOptions &options) {
	//! If the base catalog already considers the path or catalog type to conflict, re-attach.
	if (Catalog::HasConflictingAttachOptions(path, options)) {
		return true;
	}
	//! Otherwise compare the iceberg-specific attach options (URI, credentials, MAX_TABLE_STALENESS, ...)
	//! so that ATTACH OR REPLACE re-runs Attach when any of them changes.
	auto normalized_options = NormalizeIcebergAttachOptions(options.options);
	if (normalized_options.size() != normalized_attach_options.size()) {
		return true;
	}
	for (auto &entry : normalized_options) {
		auto it = normalized_attach_options.find(entry.first);
		if (it == normalized_attach_options.end()) {
			return true;
		}
		if (it->second.type() != entry.second.type() || it->second.ToString() != entry.second.ToString()) {
			return true;
		}
	}
	return false;
}

void IcebergCatalog::VerifyMergeOnRead(const IcebergTableMetadata &metadata, const string &table_name,
                                       const string &write_mode_property) {
	if (metadata.AllowsMergeOnRead(write_mode_property)) {
		return;
	}
	throw NotImplementedException(
	    "Table property '%s' is set to '%s' for table %s, and only merge-on-read is supported for deletes, updates "
	    "and merges. Set it with ALTER TABLE %s SET ('%s' = 'merge-on-read')",
	    write_mode_property, metadata.GetTableProperty(write_mode_property), table_name, table_name,
	    write_mode_property);
}

} // namespace duckdb
