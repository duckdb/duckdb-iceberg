//===----------------------------------------------------------------------===//
//                         DuckDB
//
// catalog/metastore/sql/iceberg_sql_metastore.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/main/connection.hpp"

#include "catalog/metastore/iceberg_metastore.hpp"

namespace duckdb {

struct IcebergAttachInput;

//! How the catalog database is reached, parsed from the 'uri' ATTACH option
struct IcebergSqlCatalogUri {
	//! The DuckDB storage type the database is attached with. Only 'duckdb' (a DuckDB database file) for now
	string storage_type;
	//! The path passed to ATTACH
	string path;

	//! Accepts 'duckdb:<path>' and its JDBC spelling 'jdbc:duckdb:<path>'
	static IcebergSqlCatalogUri Parse(const string &uri);
};

//! An Iceberg catalog stored in the tables of a SQL database, compatible with the JDBC catalog of Iceberg Java
//! (iceberg_tables and iceberg_namespace_properties). The database only stores a pointer to each table's current
//! metadata file, and a commit swaps the pointers in one SQL transaction (see IcebergSqlMetastoreCommit). The
//! database is attached to the DuckDB instance as '__iceberg_sql_<name>', shared by every Iceberg catalog that is
//! stored in it.
class IcebergSqlMetastore : public IcebergMetastore {
public:
	static constexpr const char *TABLES_TABLE = "iceberg_tables";
	static constexpr const char *NAMESPACE_PROPERTIES_TABLE = "iceberg_namespace_properties";
	static constexpr const char *DATABASE_PREFIX = "__iceberg_sql_";

public:
	IcebergSqlMetastore(DatabaseInstance &db, const string &attach_name, IcebergSqlCatalogUri uri, string catalog_name,
	                    string warehouse, bool init_catalog_tables, bool read_only, bool support_nested_namespaces);
	~IcebergSqlMetastore() override;

	//! Creates the backend of an ATTACH ... (TYPE ICEBERG, CATALOG_TYPE 'sql')
	static unique_ptr<IcebergCatalogBackend> CreateBackend(IcebergAttachInput &input);

public:
	string Name() const override {
		return "SQL Catalog";
	}
	bool AtomicCommits() const override {
		return true;
	}

	bool NamespaceExists(ClientContext &context, const IcebergNamespace &ns) override;
	vector<IcebergNamespace> ListNamespaces(ClientContext &context, const IcebergNamespace &parent) override;
	IcebergCatalogResult<case_insensitive_map_t<string>> LoadNamespaceProperties(ClientContext &context,
	                                                                             const IcebergNamespace &ns) override;
	case_insensitive_map_t<string> NewNamespaceProperties(const IcebergNamespace &ns) const override;
	vector<IcebergListedEntry> ListEntries(ClientContext &context, const IcebergNamespace &ns,
	                                       IcebergEntryKind kind) override;
	string LookupMetadataLocation(ClientContext &context, const IcebergEntryId &id, IcebergEntryKind kind) override;

	string DefaultTableLocation(ClientContext &context, const IcebergEntryId &id, IcebergNewTable &table) override;
	unique_ptr<IcebergMetastoreCommit> BeginCommit(ClientContext &context) override;
	string PurgeLocation(const IcebergTableMetadata &metadata) const override;
	void OnDetach(ClientContext &context) override;

public:
	//! Attaches the catalog database (once) and creates the catalog tables if requested
	void Initialize(ClientContext &context);
	//! A new connection, for queries on the catalog database
	unique_ptr<Connection> Connect();
	//! Runs a statement with parameters on 'connection', throwing on errors. Returns the result rows.
	static vector<vector<Value>> Query(Connection &connection, const string &sql, vector<Value> parameters = {});
	//! The qualified name of a table of the catalog database
	string CatalogTable(const string &table_name) const;
	//! The namespace stored for 'ns': its levels joined with '.', as the JDBC catalog does
	static string NamespaceName(const IcebergNamespace &ns);
	const string &GetCatalogName() const {
		return catalog_name;
	}
	//! '<warehouse>/<namespace levels>', where tables of a namespace without a 'location' property are created
	string DefaultNamespaceLocation(const IcebergNamespace &ns) const;
	//! The 'iceberg_type' column was added to iceberg_tables by the V1 schema of the JDBC catalog
	bool HasIcebergTypeColumn() const {
		return has_iceberg_type_column;
	}

private:
	//! Creates the catalog tables if requested, and checks that they exist
	void InitializeCatalogTables(Connection &connection);
	//! Whether 'location' is inside the warehouse
	bool InWarehouse(const string &location) const;

private:
	DatabaseInstance &db;
	IcebergSqlCatalogUri uri;
	//! The value of the 'catalog_name' column, which lets several catalogs share one database
	const string catalog_name;
	const string warehouse;
	const bool init_catalog_tables;
	const bool read_only;
	const bool support_nested_namespaces;
	//! The name the catalog database is attached as, shared by the Iceberg catalogs stored in the same database
	string database_name;

	mutex initialize_lock;
	bool initialized = false;
	bool has_iceberg_type_column = true;
};

//! A commit attempt on an Iceberg SQL catalog. A SQL database has transactions, so all namespace and table changes of
//! a DuckDB transaction are written in one SQL transaction: a table's pointer is swapped with
//! 'UPDATE ... WHERE metadata_location = <the metadata the commit is based on>'.
class IcebergSqlMetastoreCommit : public IcebergMetastoreCommit {
public:
	IcebergSqlMetastoreCommit(IcebergSqlMetastore &metastore, unique_ptr<Connection> connection);
	~IcebergSqlMetastoreCommit() override;

public:
	bool IsAtomic() const override {
		return true;
	}
	bool NamespaceExists(const IcebergNamespace &ns) override;
	void CreateNamespace(const IcebergNamespace &ns) override;
	void UpdateNamespaceProperties(const IcebergNamespacePropertyUpdate &update) override;
	void DropNamespace(const IcebergNamespace &ns) override;
	string LoadMetadataLocation(const IcebergEntryId &id, IcebergEntryKind kind) override;
	void CreateEntry(const IcebergEntryId &id, IcebergEntryKind kind, const string &metadata_location) override;
	void SwapMetadataLocation(const IcebergEntryId &id, IcebergEntryKind kind, const string &base_location,
	                          const string &new_location) override;
	void DropEntry(const IcebergEntryId &id, IcebergEntryKind kind) override;
	void RenameEntry(const IcebergEntryId &id, IcebergEntryKind kind, const string &new_name) override;
	void Finish() override;
	void Abort() override;

private:
	//! The 'iceberg_type' condition for 'kind', empty for catalogs with the V0 schema
	string TypeCondition(IcebergEntryKind kind) const;

private:
	IcebergSqlMetastore &metastore;
	unique_ptr<Connection> connection;
};

} // namespace duckdb
