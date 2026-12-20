#include "catalog/metastore/sql/iceberg_sql_metastore.hpp"

#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/parser/keyword_helper.hpp"

#include "catalog/metastore/iceberg_metastore_backend.hpp"
#include "catalog/iceberg_catalog.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "catalog/iceberg_attach.hpp"
#include "iceberg_logging.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Catalog URI
//===--------------------------------------------------------------------===//

IcebergSqlCatalogUri IcebergSqlCatalogUri::Parse(const string &uri_p) {
	auto uri = uri_p;
	if (StringUtil::StartsWith(StringUtil::Lower(uri), "jdbc:")) {
		uri = uri.substr(5);
	}
	auto colon = uri.find(':');
	if (colon == string::npos) {
		throw InvalidConfigurationException(
		    "Unrecognized 'uri' (%s) for an Iceberg SQL catalog, expected 'duckdb:<path>' for a DuckDB database file",
		    uri_p);
	}
	auto scheme = StringUtil::Lower(uri.substr(0, colon));
	auto location = uri.substr(colon + 1);
	if (scheme != "duckdb") {
		throw NotImplementedException(
		    "Unsupported database '%s' in the Iceberg SQL catalog 'uri': only DuckDB database "
		    "files ('duckdb:<path>') are supported",
		    scheme);
	}
	// Like SQLAlchemy URIs, 'duckdb:///<path>' is a relative and 'duckdb:////<path>' an absolute path
	if (StringUtil::StartsWith(location, "///")) {
		location = location.substr(3);
	} else if (StringUtil::StartsWith(location, "//")) {
		location = location.substr(2);
	}
	if (location.empty()) {
		throw InvalidConfigurationException("Missing the database path in the Iceberg SQL catalog 'uri' (%s)", uri_p);
	}
	IcebergSqlCatalogUri result;
	result.storage_type = scheme;
	result.path = location;
	return result;
}

//===--------------------------------------------------------------------===//
// Attach
//===--------------------------------------------------------------------===//

unique_ptr<IcebergCatalogBackend> IcebergSqlMetastore::CreateBackend(IcebergAttachInput &input) {
	string uri;
	string catalog_name = input.name;
	bool init_catalog_tables = true;
	bool remove_files_on_delete = true;
	bool support_nested_namespaces = false;
	for (auto &entry : input.client_options) {
		auto &option = entry.first;
		auto &value = entry.second;
		if (option == "type" || option == "read_only") {
			continue;
		}
		if (input.ParseGenericOption(option, value)) {
			continue;
		}
		if (option == "uri") {
			uri = value.ToString();
		} else if (option == "catalog_name") {
			catalog_name = value.ToString();
		} else if (option == "init_catalog_tables") {
			init_catalog_tables = value.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		} else if (option == "purge_requested") {
			if (value.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>()) {
				throw NotImplementedException("'purge_requested' is not supported for an Iceberg SQL catalog "
				                              "(CATALOG_TYPE 'sql') yet: DROP TABLE "
				                              "removes the table from the catalog but keeps its files");
			}
		} else if (option == "remove_files_on_delete") {
			remove_files_on_delete = value.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		} else if (option == "support_nested_namespaces") {
			support_nested_namespaces = value.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		} else if (option == "max_table_staleness") {
			throw InvalidConfigurationException("'max_table_staleness' is not supported for an Iceberg SQL catalog "
			                                    "(CATALOG_TYPE 'sql'): its tables are always revalidated");
		} else {
			throw InvalidConfigurationException("Unsupported option '%s' for an Iceberg SQL catalog (CATALOG_TYPE "
			                                    "'sql')",
			                                    option);
		}
	}
	input.VerifyDefaultSchemaPolicy();
	if (uri.empty()) {
		throw InvalidConfigurationException("Missing 'uri' option for an Iceberg SQL catalog: the database holding "
		                                    "the catalog, e.g. 'duckdb:<path>'");
	}
	if (catalog_name.empty()) {
		throw InvalidConfigurationException("'catalog_name' cannot be empty");
	}
	// Table locations are absolute paths, like those a catalog server assigns
	auto warehouse = input.info.path;
	if (!warehouse.empty()) {
		auto &fs = FileSystem::GetFileSystem(input.context);
		warehouse = fs.ExpandPath(warehouse);
		if (!FileSystem::IsRemoteFile(warehouse) && !fs.IsPathAbsolute(warehouse)) {
			warehouse = fs.JoinPath(FileSystem::GetWorkingDirectory(), warehouse);
		}
	}
	const bool read_only = input.options.access_mode == AccessMode::READ_ONLY;
	auto metastore = make_uniq<IcebergSqlMetastore>(
	    input.db.GetDatabase(), input.name, IcebergSqlCatalogUri::Parse(uri), catalog_name, std::move(warehouse),
	    init_catalog_tables, read_only, support_nested_namespaces);
	metastore->Initialize(input.context);
	return make_uniq<IcebergMetastoreBackend>(std::move(metastore), remove_files_on_delete);
}

//===--------------------------------------------------------------------===//
// Metastore
//===--------------------------------------------------------------------===//

IcebergSqlMetastore::IcebergSqlMetastore(DatabaseInstance &db, const string &attach_name, IcebergSqlCatalogUri uri_p,
                                         string catalog_name_p, string warehouse_p, bool init_catalog_tables_p,
                                         bool read_only_p, bool support_nested_namespaces_p)
    : db(db), uri(std::move(uri_p)), catalog_name(std::move(catalog_name_p)), warehouse(std::move(warehouse_p)),
      init_catalog_tables(init_catalog_tables_p), read_only(read_only_p),
      support_nested_namespaces(support_nested_namespaces_p), database_name(DATABASE_PREFIX + attach_name) {
}

IcebergSqlMetastore::~IcebergSqlMetastore() {
}

unique_ptr<Connection> IcebergSqlMetastore::Connect() {
	return make_uniq<Connection>(db);
}

//! ErrorData::Throw only preserves the exception type as a value; commits catch conflicts and constraint violations
//! (e.g. a concurrent write to the same catalog row) by their C++ type
[[noreturn]] static void ThrowQueryError(const ErrorData &error) {
	auto message = "Iceberg SQL catalog query failed: " + error.RawMessage();
	switch (error.Type()) {
	case ExceptionType::TRANSACTION:
		throw TransactionException(message);
	case ExceptionType::CONSTRAINT:
		throw ConstraintException(message);
	default:
		error.Throw("Iceberg SQL catalog query failed: ");
	}
}

vector<vector<Value>> IcebergSqlMetastore::Query(Connection &connection, const string &sql, vector<Value> parameters) {
	auto prepared = connection.Prepare(sql);
	if (prepared->HasError()) {
		ThrowQueryError(prepared->GetErrorObject());
	}
	auto result = prepared->Execute(parameters);
	if (result->HasError()) {
		ThrowQueryError(result->GetErrorObject());
	}
	vector<vector<Value>> rows;
	while (auto chunk = result->Fetch()) {
		for (idx_t row = 0; row < chunk->size(); row++) {
			vector<Value> values;
			for (idx_t col = 0; col < chunk->ColumnCount(); col++) {
				values.push_back(chunk->GetValue(col, row));
			}
			rows.push_back(std::move(values));
		}
	}
	return rows;
}

string IcebergSqlMetastore::CatalogTable(const string &table_name) const {
	return StringUtil::Format("%s.%s", SQLIdentifier(database_name), table_name);
}

string IcebergSqlMetastore::NamespaceName(const IcebergNamespace &ns) {
	return StringUtil::Join(ns.levels, ".");
}

void IcebergSqlMetastore::Initialize(ClientContext &context) {
	lock_guard<mutex> guard(initialize_lock);
	if (initialized) {
		return;
	}
	auto connection = Connect();
	// duckdb_databases() lists database files by their absolute path
	auto &fs = FileSystem::GetFileSystem(context);
	uri.path = fs.ExpandPath(uri.path);
	if (!fs.IsPathAbsolute(uri.path)) {
		uri.path = fs.JoinPath(FileSystem::GetWorkingDirectory(), uri.path);
	}
	// A database can only be attached once, so Iceberg catalogs stored in the same database share its attachment
	auto attached = Query(*connection,
	                      "SELECT database_name FROM duckdb_databases() WHERE path = $1 AND type = $2 AND "
	                      "starts_with(database_name, $3) ORDER BY database_name LIMIT 1",
	                      {Value(uri.path), Value(uri.storage_type), Value(DATABASE_PREFIX)});
	bool attached_here = false;
	if (!attached.empty()) {
		database_name = attached[0][0].ToString();
	} else {
		auto attach =
		    StringUtil::Format("ATTACH %s AS %s (TYPE %s%s)", SQLString(uri.path), SQLIdentifier(database_name),
		                       uri.storage_type, read_only ? ", READ_ONLY" : "");
		Query(*connection, attach);
		attached_here = true;
	}
	try {
		InitializeCatalogTables(*connection);
	} catch (std::exception &ex) {
		// Don't leave the database attached (and its file locked) by a failed attach; one that another catalog
		// attached stays
		ErrorData error(ex);
		DUCKDB_LOG(context, IcebergLogType, "Iceberg SQL catalog '%s' could not be initialized in '%s': %s",
		           catalog_name, uri.path, error.RawMessage());
		if (attached_here) {
			DetachDatabase(context, *connection, "its initialization failed");
		}
		throw;
	}
	initialized = true;
}

void IcebergSqlMetastore::InitializeCatalogTables(Connection &connection) {
	if (init_catalog_tables && !read_only) {
		// The V1 schema of the JDBC catalog, which PyIceberg's SqlCatalog also uses
		Query(connection, StringUtil::Format("CREATE TABLE IF NOT EXISTS %s ("
		                                     "catalog_name VARCHAR(255) NOT NULL, "
		                                     "table_namespace VARCHAR(255) NOT NULL, "
		                                     "table_name VARCHAR(255) NOT NULL, "
		                                     "metadata_location VARCHAR(1000), "
		                                     "previous_metadata_location VARCHAR(1000), "
		                                     "iceberg_type VARCHAR(5), "
		                                     "PRIMARY KEY (catalog_name, table_namespace, table_name))",
		                                     CatalogTable(TABLES_TABLE)));
		Query(connection, StringUtil::Format("CREATE TABLE IF NOT EXISTS %s ("
		                                     "catalog_name VARCHAR(255) NOT NULL, "
		                                     "namespace VARCHAR(255) NOT NULL, "
		                                     "property_key VARCHAR(255) NOT NULL, "
		                                     "property_value VARCHAR(1000), "
		                                     "PRIMARY KEY (catalog_name, namespace, property_key))",
		                                     CatalogTable(NAMESPACE_PROPERTIES_TABLE)));
	}
	// Catalogs created by the V0 schema of the JDBC catalog only store tables, and have no 'iceberg_type' column
	auto prepared = connection.Prepare(StringUtil::Format("SELECT * FROM %s LIMIT 0", CatalogTable(TABLES_TABLE)));
	if (prepared->HasError()) {
		prepared->GetErrorObject().Throw(
		    StringUtil::Format("The Iceberg SQL catalog database '%s' has no catalog tables, ATTACH with "
		                       "INIT_CATALOG_TABLES true to create them: ",
		                       uri.path));
	}
	has_iceberg_type_column = false;
	for (auto &name : prepared->GetNames()) {
		if (StringUtil::CIEquals(name.GetIdentifierName(), "iceberg_type")) {
			has_iceberg_type_column = true;
		}
	}
}

void IcebergSqlMetastore::OnDetach(ClientContext &context) {
	lock_guard<mutex> guard(initialize_lock);
	if (!initialized) {
		return;
	}
	initialized = false;
	// Keep the catalog database attached while another Iceberg catalog uses it
	for (auto &database : DatabaseManager::Get(context).GetDatabases()) {
		if (database->IsSystem() || database->IsTemporary()) {
			continue;
		}
		auto &other = database->GetCatalog();
		if (other.GetCatalogType() != "iceberg") {
			continue;
		}
		auto metastore_backend = other.Cast<IcebergCatalog>().GetBackend().TryCast<IcebergMetastoreBackend>();
		if (!metastore_backend) {
			continue;
		}
		auto other_sql = dynamic_cast<IcebergSqlMetastore *>(&metastore_backend->GetMetastore());
		if (other_sql && other_sql != this && other_sql->database_name == database_name) {
			DUCKDB_LOG(context, IcebergLogType,
			           "Iceberg SQL catalog '%s' keeps database '%s' attached: Iceberg catalog '%s' still uses it",
			           catalog_name, database_name, database->GetName().GetIdentifierName());
			return;
		}
	}
	auto connection = Connect();
	DetachDatabase(context, *connection, "the catalog is detached");
}

void IcebergSqlMetastore::DetachDatabase(ClientContext &context, Connection &connection, const string &reason) {
	DUCKDB_LOG(context, IcebergLogType, "Iceberg SQL catalog '%s' detaches database '%s' (%s): %s", catalog_name,
	           database_name, uri.path, reason);
	auto result = connection.Query(StringUtil::Format("DETACH DATABASE IF EXISTS %s", SQLIdentifier(database_name)));
	if (result->HasError()) {
		DUCKDB_LOG(context, IcebergLogType, "Iceberg SQL catalog '%s' could not detach database '%s': %s", catalog_name,
		           database_name, result->GetError());
	}
}

//===--------------------------------------------------------------------===//
// Reads
//===--------------------------------------------------------------------===//

bool IcebergSqlMetastore::NamespaceExists(ClientContext &context, const IcebergNamespace &ns) {
	Initialize(context);
	return IcebergSqlMetastoreCommit(*this, Connect()).NamespaceExists(ns);
}

vector<IcebergNamespace> IcebergSqlMetastore::ListNamespaces(ClientContext &context, const IcebergNamespace &parent) {
	Initialize(context);
	auto connection = Connect();
	// A namespace exists if it has properties, or if a table refers to it
	auto rows = Query(*connection,
	                  StringUtil::Format("SELECT namespace FROM %s WHERE catalog_name = $1 "
	                                     "UNION SELECT table_namespace FROM %s WHERE catalog_name = $1 "
	                                     "ORDER BY 1",
	                                     CatalogTable(NAMESPACE_PROPERTIES_TABLE), CatalogTable(TABLES_TABLE)),
	                  {Value(catalog_name)});
	auto parent_prefix = parent.levels.empty() ? string() : NamespaceName(parent) + ".";
	vector<IcebergNamespace> result;
	for (auto &row : rows) {
		auto name = row[0].ToString();
		if (!StringUtil::StartsWith(name, parent_prefix)) {
			continue;
		}
		auto levels = StringUtil::Split(name, '.');
		if (!support_nested_namespaces && levels.size() > 1) {
			continue;
		}
		result.emplace_back(std::move(levels));
	}
	return result;
}

IcebergCatalogResult<case_insensitive_map_t<string>>
IcebergSqlMetastore::LoadNamespaceProperties(ClientContext &context, const IcebergNamespace &ns) {
	Initialize(context);
	auto connection = Connect();
	// 'exists' only marks namespaces without other properties in the JDBC catalog
	auto rows = Query(*connection,
	                  StringUtil::Format("SELECT property_key, property_value FROM %s "
	                                     "WHERE catalog_name = $1 AND namespace = $2 AND property_key != 'exists'",
	                                     CatalogTable(NAMESPACE_PROPERTIES_TABLE)),
	                  {Value(catalog_name), Value(NamespaceName(ns))});
	case_insensitive_map_t<string> properties;
	for (auto &row : rows) {
		properties.emplace(row[0].ToString(), row[1].IsNull() ? string() : row[1].ToString());
	}
	// Like the JDBC catalog, report where the namespace's tables are created by default
	if (!properties.count("location") && !warehouse.empty()) {
		properties.emplace("location", DefaultNamespaceLocation(ns));
	}
	return properties;
}

case_insensitive_map_t<string> IcebergSqlMetastore::NewNamespaceProperties(const IcebergNamespace &ns) const {
	case_insensitive_map_t<string> properties;
	if (!warehouse.empty()) {
		properties.emplace("location", DefaultNamespaceLocation(ns));
	}
	return properties;
}

vector<IcebergListedEntry> IcebergSqlMetastore::ListEntries(ClientContext &context, const IcebergNamespace &ns,
                                                            IcebergEntryKind kind) {
	vector<IcebergListedEntry> result;
	if (kind == IcebergEntryKind::VIEW) {
		// Views are not supported by the SQL catalog yet
		return result;
	}
	Initialize(context);
	auto connection = Connect();
	auto rows =
	    Query(*connection,
	          StringUtil::Format("SELECT table_name FROM %s WHERE catalog_name = $1 AND table_namespace = $2%s "
	                             "ORDER BY table_name",
	                             CatalogTable(TABLES_TABLE),
	                             has_iceberg_type_column ? " AND coalesce(iceberg_type, 'TABLE') = 'TABLE'" : ""),
	          {Value(catalog_name), Value(NamespaceName(ns))});
	for (auto &row : rows) {
		IcebergListedEntry entry;
		entry.name = row[0].ToString();
		entry.kind = IcebergEntryKind::TABLE;
		result.push_back(std::move(entry));
	}
	return result;
}

string IcebergSqlMetastore::LookupMetadataLocation(ClientContext &context, const IcebergEntryId &id,
                                                   IcebergEntryKind kind) {
	Initialize(context);
	return IcebergSqlMetastoreCommit(*this, Connect()).LoadMetadataLocation(id, kind);
}

//===--------------------------------------------------------------------===//
// Writes
//===--------------------------------------------------------------------===//

string IcebergSqlMetastore::DefaultTableLocation(ClientContext &context, const IcebergEntryId &id,
                                                 IcebergNewTable &table) {
	// Like the JDBC catalog: the namespace's 'location' property, which defaults to '<warehouse>/<namespace levels>'
	auto &properties = table.namespace_properties();
	auto location = properties.find("location");
	if (location == properties.end() || location->second.empty()) {
		throw InvalidInputException("Cannot create table %s without a 'location': the Iceberg SQL catalog has no "
		                            "warehouse (the ATTACH path) and the namespace has no 'location' property",
		                            id.ToString());
	}
	return IcebergMetastore::DefaultTableLocation(context, id, table);
}

string IcebergSqlMetastore::DefaultNamespaceLocation(const IcebergNamespace &ns) const {
	auto warehouse_root = warehouse;
	StringUtil::RTrim(warehouse_root, "/");
	return warehouse_root + "/" + StringUtil::Join(ns.levels, "/");
}

unique_ptr<IcebergMetastoreCommit> IcebergSqlMetastore::BeginCommit(ClientContext &context) {
	Initialize(context);
	return make_uniq<IcebergSqlMetastoreCommit>(*this, Connect());
}

} // namespace duckdb
