#pragma once

#include "catalog/iceberg_namespace_utils.hpp"
#include "catalog/rest/api/catalog_api.hpp"

namespace duckdb {

//! Backend abstraction for Iceberg catalog metadata persistence and capability queries.
//! Implementations include RestCatalogBackend (Iceberg REST Catalog) and JdbcCatalogBackend
//! (Apache Iceberg JDBC Catalog).
class IcebergCatalogBackend {
public:
	virtual ~IcebergCatalogBackend() = default;

	//===--------------------------------------------------------------------===//
	// Capabilities
	//===--------------------------------------------------------------------===//
	virtual bool SupportsMultiTableCommit() const = 0;
	virtual bool SupportsTableCommit() const {
		return true;
	}
	virtual bool SupportsViews() const = 0;
	virtual bool SupportsListViews() const {
		return SupportsViews();
	}
	virtual bool SupportsCreateViews() const {
		return SupportsViews();
	}
	virtual bool SupportsNestedNamespaces() const = 0;
	virtual bool SupportsStagedCreate() const = 0;
	virtual bool SupportsNamespaceProperties() const = 0;
	virtual bool SupportsVendedCredentials() const = 0;
	virtual bool SupportsServerSideScanPlanning() const = 0;

	//! Human-readable endpoint/target identifier for error messages (e.g. REST base URL or JDBC URI).
	virtual string GetEndpointDescription() const = 0;

	//===--------------------------------------------------------------------===//
	// Namespaces
	//===--------------------------------------------------------------------===//
	virtual IcebergListSchemasResult ListSchemas(ClientContext &context, const vector<string> &parent) = 0;
	virtual bool SchemaExists(ClientContext &context, const vector<string> &ns) = 0;
	bool SchemaExists(ClientContext &context, const string &schema_name) {
		return SchemaExists(context, IcebergNamespaceUtils::ParseSchemaName(schema_name));
	}
	virtual APIResult<unique_ptr<const rest_api_objects::GetNamespaceResponse>>
	GetSchemaProperties(ClientContext &context, const vector<string> &ns) = 0;
	//! Returns false if the namespace already exists.
	virtual bool CreateSchema(ClientContext &context, const rest_api_objects::CreateNamespaceRequest &request) = 0;
	virtual void DropSchema(ClientContext &context, const vector<string> &ns) = 0;
	virtual void UpdateSchemaProperties(ClientContext &context, const vector<string> &ns,
	                                    const rest_api_objects::UpdateNamespacePropertiesRequest &request) = 0;

	//===--------------------------------------------------------------------===//
	// Tables
	//===--------------------------------------------------------------------===//
	virtual IcebergListTablesResult ListTables(ClientContext &context, const vector<string> &ns,
	                                           bool allow_forbidden = true) = 0;
	virtual bool TableExists(ClientContext &context, const vector<string> &ns, const string &table_name) = 0;
	virtual IcebergLoadTableResult LoadTable(ClientContext &context, const vector<string> &ns, const string &table_name,
	                                         const shared_ptr<const IcebergLoadTableResponse> &cached_result,
	                                         const string &etag) = 0;
	IcebergLoadTableResult LoadTable(ClientContext &context, const vector<string> &ns, const string &table_name,
	                                 optional_ptr<const LoadTableCachePublication> publication = nullptr);
	virtual rest_api_objects::LoadTableResult CreateTable(ClientContext &context, const vector<string> &ns,
	                                                      const IcebergCreateTableRequest &request) = 0;
	virtual CommitResult CommitTable(ClientContext &context, const vector<string> &ns, const string &table_name,
	                                 const rest_api_objects::CommitTableRequest &request) = 0;
	virtual CommitResult CommitMultiTable(ClientContext &context,
	                                      const rest_api_objects::CommitTransactionRequest &request) = 0;
	virtual void DropTable(ClientContext &context, const vector<string> &ns, const string &table_name,
	                       bool purge_requested) = 0;
	virtual void RenameTable(ClientContext &context, const rest_api_objects::RenameTableRequest &request) = 0;

	//===--------------------------------------------------------------------===//
	// Views
	//===--------------------------------------------------------------------===//
	virtual IcebergListViewsResult ListViews(ClientContext &context, const vector<string> &ns) = 0;
	virtual IcebergLoadViewResult LoadView(ClientContext &context, const vector<string> &ns,
	                                       const string &view_name) = 0;
	virtual void CreateView(ClientContext &context, const vector<string> &ns,
	                        const rest_api_objects::CreateViewRequest &request) = 0;
	virtual void DropView(ClientContext &context, const vector<string> &ns, const string &view_name) = 0;

	//===--------------------------------------------------------------------===//
	// Credentials
	//===--------------------------------------------------------------------===//
	virtual APIResult<IRCAPICredentials> GetTableCredentials(ClientContext &context, const vector<string> &ns,
	                                                         const string &table_name) = 0;
};

} // namespace duckdb
