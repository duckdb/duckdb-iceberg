#pragma once

#include "catalog/iceberg_catalog_backend.hpp"
#include "catalog/jdbc/jdbc_connection.hpp"
#include "catalog/jdbc/jdbc_schema.hpp"

namespace duckdb {

class IcebergCatalog;

class JdbcCatalogBackend : public IcebergCatalogBackend {
public:
	JdbcCatalogBackend(IcebergCatalog &catalog, string catalog_name, string warehouse,
	                   unique_ptr<JdbcConnection> connection, JdbcSchemaVersion schema_version);
	~JdbcCatalogBackend() override = default;

	JdbcSchemaVersion SchemaVersion() const {
		return schema_version;
	}
	const string &CatalogName() const {
		return catalog_name;
	}
	const string &Warehouse() const {
		return warehouse;
	}

	// Capabilities
	bool SupportsMultiTableCommit() const override;
	bool SupportsTableCommit() const override;
	bool SupportsViews() const override;
	bool SupportsListViews() const override;
	bool SupportsCreateViews() const override;
	bool SupportsNestedNamespaces() const override;
	bool SupportsStagedCreate() const override;
	bool SupportsNamespaceProperties() const override;
	bool SupportsVendedCredentials() const override;
	bool SupportsServerSideScanPlanning() const override;

	string GetEndpointDescription() const override;

	// Namespaces
	IcebergListSchemasResult ListSchemas(ClientContext &context, const vector<string> &parent) override;
	bool SchemaExists(ClientContext &context, const vector<string> &ns) override;
	APIResult<unique_ptr<const rest_api_objects::GetNamespaceResponse>>
	GetSchemaProperties(ClientContext &context, const vector<string> &ns) override;
	bool CreateSchema(ClientContext &context, const rest_api_objects::CreateNamespaceRequest &request) override;
	void DropSchema(ClientContext &context, const vector<string> &ns) override;
	void UpdateSchemaProperties(ClientContext &context, const vector<string> &ns,
	                            const rest_api_objects::UpdateNamespacePropertiesRequest &request) override;

	// Tables
	IcebergListTablesResult ListTables(ClientContext &context, const vector<string> &ns,
	                                   bool allow_forbidden = true) override;
	bool TableExists(ClientContext &context, const vector<string> &ns, const string &table_name) override;
	IcebergLoadTableResult LoadTable(ClientContext &context, const vector<string> &ns, const string &table_name,
	                                 const shared_ptr<const IcebergLoadTableResponse> &cached_result,
	                                 const string &etag) override;
	rest_api_objects::LoadTableResult CreateTable(ClientContext &context, const vector<string> &ns,
	                                              const IcebergCreateTableRequest &request) override;
	CommitResult CommitTable(ClientContext &context, const vector<string> &ns, const string &table_name,
	                         const rest_api_objects::CommitTableRequest &request) override;
	CommitResult CommitMultiTable(ClientContext &context,
	                              const rest_api_objects::CommitTransactionRequest &request) override;
	void DropTable(ClientContext &context, const vector<string> &ns, const string &table_name,
	               bool purge_requested) override;
	void RenameTable(ClientContext &context, const rest_api_objects::RenameTableRequest &request) override;

	// Views
	IcebergListViewsResult ListViews(ClientContext &context, const vector<string> &ns) override;
	IcebergLoadViewResult LoadView(ClientContext &context, const vector<string> &ns, const string &view_name) override;
	void CreateView(ClientContext &context, const vector<string> &ns,
	                const rest_api_objects::CreateViewRequest &request) override;
	void DropView(ClientContext &context, const vector<string> &ns, const string &view_name) override;

	// Credentials
	APIResult<IRCAPICredentials> GetTableCredentials(ClientContext &context, const vector<string> &ns,
	                                                 const string &table_name) override;

private:
	string JoinNamespace(const vector<string> &ns) const;
	vector<string> SplitNamespace(const string &joined) const;
	string TableTypePredicate() const;
	string ResolveTableLocation(const vector<string> &ns, const string &table_name,
	                            const string &explicit_location) const;
	optional<string> LookupMetadataLocationLocked(JdbcConnection &tx, const string &joined_ns, const string &name,
	                                              const string &expected_type) const;
	optional<string> LookupMetadataLocation(const string &joined_ns, const string &name,
	                                        const string &expected_type) const;

	IcebergCatalog &catalog;
	string catalog_name;
	string warehouse;
	unique_ptr<JdbcConnection> connection;
	JdbcSchemaVersion schema_version;
};

} // namespace duckdb
