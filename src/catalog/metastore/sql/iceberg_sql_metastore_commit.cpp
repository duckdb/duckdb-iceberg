#include "catalog/metastore/sql/iceberg_sql_metastore.hpp"

#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

namespace {

idx_t ChangedRows(const vector<vector<Value>> &result) {
	if (result.empty() || result[0].empty()) {
		return 0;
	}
	return result[0][0].GetValue<int64_t>();
}

const char *TypeName(IcebergEntryKind kind) {
	return kind == IcebergEntryKind::VIEW ? "VIEW" : "TABLE";
}

const char *EntryKind(IcebergEntryKind kind) {
	return kind == IcebergEntryKind::VIEW ? "View" : "Table";
}

IcebergCatalogSubject EntrySubject(const IcebergEntryId &id, IcebergEntryKind kind) {
	return kind == IcebergEntryKind::VIEW ? IcebergCatalogSubject::View(id) : IcebergCatalogSubject::Table(id);
}

} // namespace

IcebergSqlMetastoreCommit::IcebergSqlMetastoreCommit(IcebergSqlMetastore &metastore,
                                                     unique_ptr<Connection> connection_p)
    : metastore(metastore), connection(std::move(connection_p)) {
	connection->BeginTransaction();
}

IcebergSqlMetastoreCommit::~IcebergSqlMetastoreCommit() {
	Abort();
}

string IcebergSqlMetastoreCommit::TypeCondition(IcebergEntryKind kind) const {
	if (!metastore.HasIcebergTypeColumn()) {
		return string();
	}
	if (kind == IcebergEntryKind::VIEW) {
		return " AND iceberg_type = 'VIEW'";
	}
	return " AND coalesce(iceberg_type, 'TABLE') = 'TABLE'";
}

bool IcebergSqlMetastoreCommit::NamespaceExists(const IcebergNamespace &ns) {
	auto rows = IcebergSqlMetastore::Query(
	    *connection,
	    StringUtil::Format("SELECT 1 FROM %s WHERE catalog_name = $1 AND namespace = $2 "
	                       "UNION ALL SELECT 1 FROM %s WHERE catalog_name = $1 AND table_namespace = $2 LIMIT 1",
	                       metastore.CatalogTable(IcebergSqlMetastore::NAMESPACE_PROPERTIES_TABLE),
	                       metastore.CatalogTable(IcebergSqlMetastore::TABLES_TABLE)),
	    {Value(metastore.GetCatalogName()), Value(IcebergSqlMetastore::NamespaceName(ns))});
	return !rows.empty();
}

void IcebergSqlMetastoreCommit::CreateNamespace(const IcebergNamespace &ns) {
	// The JDBC catalog records namespaces without other properties with 'exists' = 'true'
	IcebergSqlMetastore::Query(
	    *connection,
	    StringUtil::Format("INSERT INTO %s (catalog_name, namespace, property_key, property_value) "
	                       "VALUES ($1, $2, 'exists', 'true')",
	                       metastore.CatalogTable(IcebergSqlMetastore::NAMESPACE_PROPERTIES_TABLE)),
	    {Value(metastore.GetCatalogName()), Value(IcebergSqlMetastore::NamespaceName(ns))});
}

void IcebergSqlMetastoreCommit::UpdateNamespaceProperties(const IcebergNamespacePropertyUpdate &update) {
	auto &catalog_name = metastore.GetCatalogName();
	auto namespace_name = IcebergSqlMetastore::NamespaceName(update.ns);
	auto properties_table = metastore.CatalogTable(IcebergSqlMetastore::NAMESPACE_PROPERTIES_TABLE);
	auto delete_property = StringUtil::Format(
	    "DELETE FROM %s WHERE catalog_name = $1 AND namespace = $2 AND property_key = $3", properties_table);
	for (auto &key : update.removals) {
		IcebergSqlMetastore::Query(*connection, delete_property,
		                           {Value(catalog_name), Value(namespace_name), Value(key)});
	}
	for (auto &property : update.updates) {
		IcebergSqlMetastore::Query(*connection, delete_property,
		                           {Value(catalog_name), Value(namespace_name), Value(property.first)});
		IcebergSqlMetastore::Query(
		    *connection,
		    StringUtil::Format("INSERT INTO %s (catalog_name, namespace, property_key, "
		                       "property_value) VALUES ($1, $2, $3, $4)",
		                       properties_table),
		    {Value(catalog_name), Value(namespace_name), Value(property.first), Value(property.second)});
	}
}

void IcebergSqlMetastoreCommit::DropNamespace(const IcebergNamespace &ns) {
	auto &catalog_name = metastore.GetCatalogName();
	auto namespace_name = IcebergSqlMetastore::NamespaceName(ns);
	auto tables = IcebergSqlMetastore::Query(
	    *connection,
	    StringUtil::Format("SELECT 1 FROM %s WHERE catalog_name = $1 AND table_namespace = $2 LIMIT 1",
	                       metastore.CatalogTable(IcebergSqlMetastore::TABLES_TABLE)),
	    {Value(catalog_name), Value(namespace_name)});
	if (!tables.empty()) {
		IcebergCatalogError::FromMetastore(metastore.Name(), IcebergCatalogStatus::NOT_EMPTY,
		                                   IcebergCatalogOperation::DROP_NAMESPACE,
		                                   IcebergCatalogSubject::Namespace(ns))
		    .Throw();
	}
	IcebergSqlMetastore::Query(
	    *connection,
	    StringUtil::Format("DELETE FROM %s WHERE catalog_name = $1 AND namespace = $2",
	                       metastore.CatalogTable(IcebergSqlMetastore::NAMESPACE_PROPERTIES_TABLE)),
	    {Value(catalog_name), Value(namespace_name)});
}

string IcebergSqlMetastoreCommit::LoadMetadataLocation(const IcebergEntryId &id, IcebergEntryKind kind) {
	auto rows = IcebergSqlMetastore::Query(
	    *connection,
	    StringUtil::Format("SELECT metadata_location FROM %s "
	                       "WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3%s",
	                       metastore.CatalogTable(IcebergSqlMetastore::TABLES_TABLE), TypeCondition(kind)),
	    {Value(metastore.GetCatalogName()), Value(IcebergSqlMetastore::NamespaceName(id.ns)), Value(id.name)});
	if (rows.empty() || rows[0][0].IsNull()) {
		return string();
	}
	return rows[0][0].ToString();
}

void IcebergSqlMetastoreCommit::CreateEntry(const IcebergEntryId &id, IcebergEntryKind kind,
                                            const string &metadata_location) {
	const bool has_type = metastore.HasIcebergTypeColumn();
	if (!has_type && kind == IcebergEntryKind::VIEW) {
		throw NotImplementedException("Iceberg SQL catalogs with the V0 schema of the JDBC catalog can't store views");
	}
	try {
		IcebergSqlMetastore::Query(
		    *connection,
		    StringUtil::Format("INSERT INTO %s (catalog_name, table_namespace, table_name, metadata_location, "
		                       "previous_metadata_location%s) VALUES ($1, $2, $3, $4, NULL%s)",
		                       metastore.CatalogTable(IcebergSqlMetastore::TABLES_TABLE),
		                       has_type ? ", iceberg_type" : "",
		                       has_type ? StringUtil::Format(", '%s'", TypeName(kind)) : string()),
		    {Value(metastore.GetCatalogName()), Value(IcebergSqlMetastore::NamespaceName(id.ns)), Value(id.name),
		     Value(metadata_location)});
	} catch (ConstraintException &) {
		IcebergCatalogError::FromMetastore(metastore.Name(), IcebergCatalogStatus::ALREADY_EXISTS,
		                                   kind == IcebergEntryKind::VIEW
		                                       ? IcebergCatalogOperation::CREATE_VIEW
		                                       : IcebergCatalogOperation::COMMIT_CREATED_TABLE,
		                                   EntrySubject(id, kind))
		    .Throw();
	}
}

void IcebergSqlMetastoreCommit::SwapMetadataLocation(const IcebergEntryId &id, IcebergEntryKind kind,
                                                     const string &base_location, const string &new_location) {
	auto changed = ChangedRows(IcebergSqlMetastore::Query(
	    *connection,
	    StringUtil::Format("UPDATE %s SET metadata_location = $1, previous_metadata_location = $2 "
	                       "WHERE catalog_name = $3 AND table_namespace = $4 AND table_name = $5 "
	                       "AND metadata_location = $2%s",
	                       metastore.CatalogTable(IcebergSqlMetastore::TABLES_TABLE), TypeCondition(kind)),
	    {Value(new_location), Value(base_location), Value(metastore.GetCatalogName()),
	     Value(IcebergSqlMetastore::NamespaceName(id.ns)), Value(id.name)}));
	if (changed != 1) {
		throw TransactionException("%s %s was changed by a concurrent transaction", EntryKind(kind), id.ToString());
	}
}

void IcebergSqlMetastoreCommit::DropEntry(const IcebergEntryId &id, IcebergEntryKind kind) {
	auto changed = ChangedRows(IcebergSqlMetastore::Query(
	    *connection,
	    StringUtil::Format("DELETE FROM %s WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3%s",
	                       metastore.CatalogTable(IcebergSqlMetastore::TABLES_TABLE), TypeCondition(kind)),
	    {Value(metastore.GetCatalogName()), Value(IcebergSqlMetastore::NamespaceName(id.ns)), Value(id.name)}));
	if (changed != 1) {
		IcebergCatalogError::FromMetastore(metastore.Name(), IcebergCatalogStatus::NOT_FOUND,
		                                   kind == IcebergEntryKind::VIEW ? IcebergCatalogOperation::DROP_VIEW
		                                                                  : IcebergCatalogOperation::DROP_TABLE,
		                                   EntrySubject(id, kind))
		    .Throw();
	}
}

void IcebergSqlMetastoreCommit::RenameEntry(const IcebergEntryId &id, IcebergEntryKind kind, const string &new_name) {
	idx_t changed;
	try {
		changed = ChangedRows(IcebergSqlMetastore::Query(
		    *connection,
		    StringUtil::Format("UPDATE %s SET table_name = $1 "
		                       "WHERE catalog_name = $2 AND table_namespace = $3 AND table_name = $4%s",
		                       metastore.CatalogTable(IcebergSqlMetastore::TABLES_TABLE), TypeCondition(kind)),
		    {Value(new_name), Value(metastore.GetCatalogName()), Value(IcebergSqlMetastore::NamespaceName(id.ns)),
		     Value(id.name)}));
	} catch (ConstraintException &) {
		IcebergCatalogError::FromMetastore(metastore.Name(), IcebergCatalogStatus::ALREADY_EXISTS,
		                                   IcebergCatalogOperation::RENAME_TABLE,
		                                   EntrySubject(IcebergEntryId(id.ns, new_name), kind))
		    .Throw();
	}
	if (changed != 1) {
		IcebergCatalogError::FromMetastore(metastore.Name(), IcebergCatalogStatus::NOT_FOUND,
		                                   IcebergCatalogOperation::RENAME_TABLE, EntrySubject(id, kind))
		    .Throw();
	}
}

void IcebergSqlMetastoreCommit::Finish() {
	connection->Commit();
}

void IcebergSqlMetastoreCommit::Abort() {
	if (connection && connection->HasActiveTransaction()) {
		(void)connection->Query("ROLLBACK");
	}
}

} // namespace duckdb
