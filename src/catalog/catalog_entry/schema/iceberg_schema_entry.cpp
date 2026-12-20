#include "catalog/catalog_entry/schema/iceberg_schema_entry.hpp"

#include "duckdb/parser/column_list.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/parser/constraints/list.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/parsed_data/alter_info.hpp"
#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"

#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"

#include "catalog/catalog_entry/table/iceberg_table.hpp"
#include "catalog/iceberg_catalog.hpp"
#include "catalog/catalog_entry/view/iceberg_view_entry.hpp"
#include "catalog/transaction/iceberg_transaction.hpp"
#include "catalog/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/transaction/iceberg_transaction_update.hpp"

namespace duckdb {

IcebergSchemaEntry::IcebergSchemaEntry(Catalog &catalog, CreateSchemaInfo &info, vector<string> namespace_items_p,
                                       shared_ptr<IcebergSchemaEntry> parent_p, weak_ptr<const idx_t> &cached_oid)
    : SchemaCatalogEntry(catalog, info, parent_p.get()), namespace_items(std::move(namespace_items_p)), exists(true),
      parent(std::move(parent_p)), namespace_oid(cached_oid.lock()), tables(*this) {
	if (namespace_oid) {
		oid = *namespace_oid;
	} else {
		namespace_oid = make_shared_ptr<idx_t>(oid);
		cached_oid = namespace_oid;
	}
}

IcebergSchemaEntry::~IcebergSchemaEntry() {
}

IcebergTransaction &GetICTransaction(CatalogTransaction transaction) {
	if (!transaction.transaction) {
		throw InternalException("No transaction!?");
	}
	return transaction.transaction->Cast<IcebergTransaction>();
}

bool IcebergSchemaEntry::HandleCreateConflict(CatalogTransaction &transaction, CatalogType catalog_type,
                                              const string &entry_name, OnCreateConflict on_conflict,
                                              optional_ptr<IcebergTable> &replacement_table) {
	replacement_table = nullptr;
	auto existing_entry = GetEntry(transaction, catalog_type, Identifier(entry_name));
	auto &iceberg_transaction = GetICTransaction(transaction);
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	auto table_id = GetEntryId(entry_name);
	auto latest_state = iceberg_transaction.GetLatestTableState(table_id);
	if (on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		if (latest_state && latest_state->IsDroppedOrRenamed()) {
			throw NotImplementedException(
			    "Cannot replace Iceberg table '%s' that was dropped or renamed in the same transaction", entry_name);
		}
		if (!existing_entry) {
			return true;
		}
		if (existing_entry->type != CatalogType::TABLE_ENTRY) {
			throw CatalogException("Existing object \"%s\" is of type %s, trying to replace with type Table",
			                       entry_name, CatalogTypeToString(existing_entry->type));
		}
		if (latest_state && latest_state->GetInfo().HasTransactionUpdates()) {
			throw NotImplementedException("Cannot replace Iceberg table '%s' that has pending updates in the same "
			                              "transaction. Commit or rollback the transaction before replacing the table.",
			                              entry_name);
		}
		replacement_table = existing_entry->Cast<IcebergTableSchemaVersion>().table_info;
		return true;
	}
	if (!existing_entry) {
		// A missing entry can be a pending drop or rename, which cannot be combined with creation.
		if (latest_state && latest_state->IsDroppedOrRenamed()) {
			vector<string> qualified_name = {ic_catalog.GetName().GetIdentifierName()};
			qualified_name.insert(qualified_name.end(), namespace_items.begin(), namespace_items.end());
			qualified_name.push_back(entry_name);
			auto qualified_table_name = StringUtil::Join(qualified_name, ".");
			throw NotImplementedException("Cannot create table deleted within a transaction: %s", qualified_table_name);
		}
		// no conflict
		return true;
	}
	switch (on_conflict) {
	case OnCreateConflict::ERROR_ON_CONFLICT:
		throw CatalogException("%s with name \"%s\" already exists!", CatalogTypeToString(existing_entry->type),
		                       entry_name);
	case OnCreateConflict::IGNORE_ON_CONFLICT: {
		// ignore - skip without throwing an error
		return false;
	}
	default:
		throw NotImplementedException("DuckDB-Iceberg, Unsupported conflict type: %s", EnumUtil::ToString(on_conflict));
	}
	return true;
}

bool IcebergSchemaEntry::CheckCreateTable(CatalogTransaction &transaction, ClientContext &context,
                                          BoundCreateTableInfo &info, optional_ptr<IcebergTable> &replacement_table) {
	auto &base_info = info.Base();
	base_info.SetQualifiedName(catalog.Cast<IcebergCatalog>().FoldName(base_info.GetQualifiedName()));
	for (auto &constraint : base_info.constraints) {
		if (constraint->type != ConstraintType::NOT_NULL) {
			throw NotImplementedException("Only NOT NULL constraints are supported for Iceberg tables");
		}
	}
	for (auto &column : base_info.columns.Logical()) {
		if (column.Generated()) {
			throw NotImplementedException("Generated columns are not supported for Iceberg tables");
		}
		if (column.CompressionType() != CompressionType::COMPRESSION_AUTO) {
			throw NotImplementedException("Column compression is not supported for Iceberg tables");
		}
		if (TypeVisitor::Contains(column.Type(), [](const LogicalType &type) {
			    return type.id() == LogicalTypeId::VARCHAR && !StringType::GetCollation(type).empty();
		    })) {
			throw NotImplementedException("Column collations are not supported for Iceberg tables");
		}
	}

	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);
	if (!exists && !iceberg_transaction.created_schemas.Contains(GetNamespaceKey())) {
		throw InvalidInputException("Schema with name \"%s\" does not exist", GetNamespaceKey());
	}
	return HandleCreateConflict(transaction, CatalogType::TABLE_ENTRY, base_info.GetTableName().GetIdentifierName(),
	                            base_info.on_conflict, replacement_table);
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateTable(CatalogTransaction &transaction, ClientContext &context,
                                                           BoundCreateTableInfo &info) {
	optional_ptr<IcebergTable> replacement_table;
	if (!CheckCreateTable(transaction, context, info, replacement_table)) {
		return nullptr;
	}
	auto &base_info = info.Base();
	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);
	auto &ir_catalog = catalog.Cast<IcebergCatalog>();
	if (replacement_table) {
		auto &table_info = iceberg_transaction.GetOrCreateAlter().GetOrInitializeTable(context, *replacement_table);
		IcebergTableSet::ReplaceDefinition(context, table_info, base_info);
		table_info.GetOrCreateTransactionData(iceberg_transaction)
		    .TableReplaceContents(table_info.GetMetadataMutable());
		return table_info.GetLatestSchema();
	}

	auto &table_info = IcebergTableSet::CreateNewEntry(context, ir_catalog, *this, base_info);
	return table_info.schema_versions[0].get();
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info) {
	auto &context = transaction.context;
	// directly create the table with stage_create = true;
	return CreateTable(transaction, *context, info);
}

void IcebergSchemaEntry::DropEntry(ClientContext &context, DropInfo &info) {
	DropEntry(context, info, false);
}

void IcebergSchemaEntry::DropEntry(ClientContext &context, DropInfo &info, bool delete_entry) {
	info.SetQualifiedName(catalog.Cast<IcebergCatalog>().FoldName(info.GetQualifiedName()));
	auto entry_name = info.GetQualifiedName().Name().GetIdentifierName();

	// CASCADE is not part of the Iceberg REST spec — reject before any type-specific handling.
	if (info.cascade) {
		switch (info.type) {
		case CatalogType::VIEW_ENTRY:
			throw NotImplementedException("DROP VIEW <view_name> CASCADE is not supported for Iceberg views currently");
		case CatalogType::TABLE_ENTRY:
			throw NotImplementedException(
			    "DROP TABLE <table_name> CASCADE is not supported for Iceberg tables currently");
		default:
			throw NotImplementedException("DROP %s CASCADE is not supported for Iceberg currently",
			                              CatalogTypeToString(info.type));
		}
	}

	switch (info.type) {
	case CatalogType::VIEW_ENTRY: {
		auto &transaction = IcebergTransaction::Get(context, catalog).Cast<IcebergTransaction>();
		auto view_id = GetEntryId(entry_name);

		// Check if view was created in this transaction — just remove from created_views
		if (transaction.created_views.erase(view_id) > 0) {
			transaction.InvalidateViewEntry(view_id);
			return;
		}

		// Dropping a known view does not require permission to list the namespace.
		if (!tables.GetViewEntry(context, entry_name)) {
			EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(Identifier(entry_name)));
			if (tables.GetEntry(context, lookup)) {
				throw CatalogException("Existing object \"%s\" is of type Table, trying to drop type View", entry_name);
			}
			if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
				return;
			}
			throw CatalogException("View %s does not exist", entry_name);
		}

		if (delete_entry) {
			transaction.InvalidateViewEntry(view_id);
		} else {
			transaction.ValidateCommit(IcebergCatalogChange::VIEW);
			transaction.deleted_views.insert(std::move(view_id));
		}
		return;
	}
	case CatalogType::TABLE_ENTRY: {
		EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(Identifier(entry_name)));
		if (!tables.GetEntry(context, lookup) && tables.GetViewEntry(context, entry_name)) {
			throw CatalogException("Existing object \"%s\" is of type View, trying to drop type Table", entry_name);
		}
		tables.DropEntry(context, info, delete_entry);
		return;
	}
	default:
		throw NotImplementedException("DropEntry not implemented for CatalogType '%s'", CatalogTypeToString(info.type));
	}
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateFunction(CatalogTransaction transaction,
                                                              CreateFunctionInfo &info) {
	throw BinderException("Iceberg databases do not support creating functions");
}

void ICUnqualifyColumnRef(ParsedExpression &expr) {
	if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
		auto &colref = expr.Cast<ColumnRefExpression>();
		auto name = std::move(colref.ColumnNamesMutable().back());
		colref.ColumnNamesMutable() = {std::move(name)};
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(expr, ICUnqualifyColumnRef);
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
                                                           TableCatalogEntry &table) {
	throw NotImplementedException("Create Index");
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateView(CatalogTransaction transaction, CreateViewInfo &info) {
	if (info.security_type != ViewSecurityType::REGULAR_VIEW) {
		throw NotImplementedException("Secure views are not supported in Iceberg catalogs");
	}
	if (info.sql.empty() && !info.query) {
		throw BinderException("Cannot create view in Iceberg without a query");
	}
	info.SetQualifiedName(catalog.Cast<IcebergCatalog>().FoldName(info.GetQualifiedName()));
	auto &context = transaction.GetContext();

	if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		throw NotImplementedException("CREATE OR REPLACE not supported for Iceberg views. Run DROP VIEW and CREATE "
		                              "VIEW in separate transactions");
	}

	auto existing_entry = GetEntry(transaction, CatalogType::TABLE_ENTRY, info.GetViewName());
	if (existing_entry) {
		if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			// CREATE VIEW IF NOT EXISTS also ignores a table with the same name.
			return existing_entry;
		}
		// ERROR_ON_CONFLICT
		throw CatalogException("%s with name \"%s\" already exists!", CatalogTypeToString(existing_entry->type),
		                       info.GetViewName().GetIdentifierName());
	}

	// The view is only sent at commit, so reject catalogs without a create view endpoint here.
	const auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	if (!ic_catalog.GetBackend().Capabilities().create_views) {
		throw NotImplementedException("This Iceberg REST catalog server does not support creating views");
	}

	// IF NOT EXISTS also skips binding when the view exists, so handle conflicts first.
	if (info.binding_mode == CreateViewBindingMode::SKIP_BINDING) {
		throw NotImplementedException("DEFER_BINDING is not supported for Iceberg views: an output schema is required");
	}
	// Refuse views that every read would refuse
	IcebergViewEntry::CheckCreate(info);

	// Generate default column names if the caller gave us types but no names.
	if (info.names.empty() && !info.types.empty()) {
		for (idx_t i = 0; i < info.types.size(); i++) {
			if (i < info.aliases.size() && !info.aliases[i].GetIdentifierName().empty()) {
				info.names.push_back(info.aliases[i]);
			} else {
				info.names.emplace_back("col" + to_string(i));
			}
		}
	}

	// Track the view in the transaction
	auto &iceberg_transaction = GetICTransaction(transaction);
	iceberg_transaction.ValidateCommit(IcebergCatalogChange::VIEW);
	auto view_id = GetEntryId(info.GetViewName().GetIdentifierName());

	auto view_info = unique_ptr_cast<CreateInfo, CreateViewInfo>(info.Copy());
	// Preserve the SELECT SQL — ViewCatalogEntry::Initialize() will move the query out,
	// so we need the SQL string available at commit time for the REST API request.
	if (view_info->query) {
		view_info->sql = view_info->query->ToString();
	}

	iceberg_transaction.created_views.emplace(view_id, std::move(view_info));

	// Return a pointer to an owned entry (avoid dangling pointer)
	return tables.GetViewEntry(transaction.GetContext(), info.GetViewName().GetIdentifierName());
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateType(CatalogTransaction transaction, CreateTypeInfo &info) {
	throw BinderException("Iceberg databases do not support creating types");
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateSequence(CatalogTransaction transaction,
                                                              CreateSequenceInfo &info) {
	throw BinderException("Iceberg databases do not support creating sequences");
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateTableFunction(CatalogTransaction transaction,
                                                                   CreateTableFunctionInfo &info) {
	throw BinderException("Iceberg databases do not support creating table functions");
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreateCopyFunction(CatalogTransaction transaction,
                                                                  CreateCopyFunctionInfo &info) {
	throw BinderException("Iceberg databases do not support creating copy functions");
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::CreatePragmaFunction(CatalogTransaction transaction,
                                                                    CreatePragmaFunctionInfo &info) {
	throw BinderException("Iceberg databases do not support creating pragma functions");
}

void IcebergSchemaEntry::Alter(CatalogTransaction transaction, AlterInfo &info) {
	if (info.type == AlterType::ALTER_VIEW) {
		IcebergViewEntry::RejectAlter();
	}
	auto &irc_transaction = GetICTransaction(transaction);
	auto &context = transaction.GetContext();
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	info.SetQualifiedName(ic_catalog.FoldName(info.GetQualifiedName()));

	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(info.GetQualifiedName().Name()));
	auto catalog_entry = tables.GetEntry(context, lookup);
	if (!catalog_entry) {
		if (tables.GetViewEntry(context, info.GetQualifiedName().Name().GetIdentifierName())) {
			IcebergViewEntry::RejectAlter();
		}
		throw CatalogException("Table with name %s does not exist!", info.GetQualifiedName().Name());
	}
	catalog_entry->Cast<IcebergTableSchemaVersion>().table_info.Alter(context, irc_transaction, info);
}

static bool CatalogTypeIsSupported(CatalogType type) {
	switch (type) {
	case CatalogType::TABLE_ENTRY:
	case CatalogType::VIEW_ENTRY:
		return true;
	default:
		return false;
	}
}

void IcebergSchemaEntry::Scan(ClientContext &context, CatalogType type,
                              const std::function<void(CatalogEntry &)> &callback) {
	if (type == CatalogType::SCHEMA_ENTRY) {
		for (auto &entry : catalog.Cast<IcebergCatalog>().GetSchemas().GetEntries(context)) {
			auto &child_items = entry->namespace_items;
			if (child_items.size() == namespace_items.size() + 1 &&
			    std::equal(namespace_items.begin(), namespace_items.end(), child_items.begin())) {
				callback(*entry);
			}
		}
		return;
	}
	if (!CatalogTypeIsSupported(type)) {
		return;
	}
	if (type == CatalogType::VIEW_ENTRY) {
		GetCatalogSet(type).ScanViews(context, callback);
		return;
	}
	GetCatalogSet(type).Scan(context, callback);
}
void IcebergSchemaEntry::Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) {
	throw NotImplementedException("Scan without context not supported");
}

optional_ptr<CatalogEntry> IcebergSchemaEntry::LookupEntry(CatalogTransaction transaction,
                                                           const EntryLookupInfo &original_lookup_info) {
	auto type = original_lookup_info.GetCatalogType();
	if (type != CatalogType::SCHEMA_ENTRY && !CatalogTypeIsSupported(type)) {
		return nullptr;
	}
	auto &context = transaction.GetContext();
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	EntryLookupInfo lookup_info(original_lookup_info, ic_catalog.FoldName(original_lookup_info.GetQualifiedName()));
	if (type == CatalogType::SCHEMA_ENTRY) {
		auto child_key = GetNamespaceKey() + NAMESPACE_DELIMITER + lookup_info.GetEntryName();
		return ic_catalog.GetSchemas().GetEntry(context, child_key, OnEntryNotFound::RETURN_NULL);
	}

	// For VIEW_ENTRY, try the view path
	if (type == CatalogType::VIEW_ENTRY) {
		auto view_entry = GetCatalogSet(type).GetViewEntry(context, lookup_info.GetEntryName());
		if (view_entry) {
			return view_entry;
		}
		// Tables and views share a namespace; DROP must distinguish a wrong type
		// from a missing entry, including when IF EXISTS was specified.
		return GetCatalogSet(type).GetEntry(context, lookup_info);
	}

	// For TABLE_ENTRY, use the existing table lookup
	auto table_entry = GetCatalogSet(type).GetEntry(context, lookup_info);
	if (!table_entry) {
		// Try looking up as a view — DuckDB sometimes looks up views as TABLE_ENTRY
		auto view_entry = GetCatalogSet(type).GetViewEntry(context, lookup_info.GetEntryName());
		if (view_entry) {
			return view_entry;
		}
		// verify the schema exists, unless this transaction creates it: it is not in the catalog before the commit
		auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);
		if (!iceberg_transaction.created_schemas.Contains(GetNamespaceKey()) &&
		    !ic_catalog.GetBackend().NamespaceExists(context, IcebergNamespace(namespace_items))) {
			// set exists to false here
			// we would like to throw an error, but this code is also called when listing schemas,
			// and throwing an error will abort the listing process.
			exists = false;
			return nullptr;
		}
	}
	return table_entry;
}

IcebergTableSet &IcebergSchemaEntry::GetCatalogSet(CatalogType type) {
	switch (type) {
	case CatalogType::TABLE_ENTRY:
	case CatalogType::VIEW_ENTRY:
		return tables;
	default:
		throw InternalException("Type not supported for GetCatalogSet");
	}
}

} // namespace duckdb
