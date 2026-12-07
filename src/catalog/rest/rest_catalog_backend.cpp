#include "catalog/rest/rest_catalog_backend.hpp"

#include "catalog/rest/api/iceberg_scan_planning.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

namespace {

template <class RESTObject>
string RESTObjectToJSONString(const RESTObject &object) {
	JSONWriter writer;
	writer.SetRoot(object.ToJSON(writer));
	return writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);
}

} // namespace

RestCatalogBackend::RestCatalogBackend(IcebergCatalog &catalog) : catalog(catalog) {
}

bool RestCatalogBackend::SupportsMultiTableCommit() const {
	return !catalog.attach_options.disable_multi_table_commit &&
	       catalog.supported_urls.count("POST /v1/{prefix}/transactions/commit") > 0;
}

bool RestCatalogBackend::SupportsTableCommit() const {
	return catalog.supported_urls.count("POST /v1/{prefix}/namespaces/{namespace}/tables/{table}") > 0;
}

bool RestCatalogBackend::SupportsViews() const {
	return catalog.supported_urls.count("GET /v1/{prefix}/namespaces/{namespace}/views/{view}") > 0;
}

bool RestCatalogBackend::SupportsListViews() const {
	return catalog.supported_urls.count("GET /v1/{prefix}/namespaces/{namespace}/views") > 0;
}

bool RestCatalogBackend::SupportsCreateViews() const {
	return catalog.supported_urls.count("POST /v1/{prefix}/namespaces/{namespace}/views") > 0;
}

bool RestCatalogBackend::SupportsNestedNamespaces() const {
	return catalog.attach_options.support_nested_namespaces;
}

bool RestCatalogBackend::SupportsStagedCreate() const {
	return catalog.attach_options.stage_create_tables;
}

bool RestCatalogBackend::SupportsNamespaceProperties() const {
	return catalog.supported_urls.count("POST /v1/{prefix}/namespaces/{namespace}/properties") > 0;
}

bool RestCatalogBackend::SupportsVendedCredentials() const {
	return catalog.attach_options.access_mode == IRCAccessDelegationMode::VENDED_CREDENTIALS;
}

bool RestCatalogBackend::SupportsServerSideScanPlanning() const {
	return catalog.supported_urls.count(IcebergServerSideScanPlanning::PLAN_ENDPOINT) > 0;
}

string RestCatalogBackend::GetEndpointDescription() const {
	return catalog.GetBaseUrl().GetURLEncoded();
}

IcebergListSchemasResult RestCatalogBackend::ListSchemas(ClientContext &context, const vector<string> &parent) {
	return IRCAPI::ListSchemasREST(context, catalog, parent);
}

bool RestCatalogBackend::SchemaExists(ClientContext &context, const vector<string> &ns) {
	return IRCAPI::VerifySchemaExistence(context, catalog, ns);
}

APIResult<unique_ptr<const rest_api_objects::GetNamespaceResponse>>
RestCatalogBackend::GetSchemaProperties(ClientContext &context, const vector<string> &ns) {
	return IRCAPI::GetNamespace(context, catalog, ns);
}

bool RestCatalogBackend::CreateSchema(ClientContext &context, const rest_api_objects::CreateNamespaceRequest &request) {
	auto schema_name = StringUtil::Join(request._namespace.value, ".");
	auto body = RESTObjectToJSONString(request);
	return IRCAPI::CommitNamespaceCreate(context, catalog, schema_name, std::move(body));
}

void RestCatalogBackend::DropSchema(ClientContext &context, const vector<string> &ns) {
	IRCAPI::CommitNamespaceDrop(context, catalog, ns);
}

void RestCatalogBackend::UpdateSchemaProperties(ClientContext &context, const vector<string> &ns,
                                                const rest_api_objects::UpdateNamespacePropertiesRequest &request) {
	auto body = RESTObjectToJSONString(request);
	IRCAPI::CommitNamespacePropertiesUpdate(context, catalog, std::move(body), ns);
}

IcebergListTablesResult RestCatalogBackend::ListTables(ClientContext &context, const vector<string> &ns,
                                                       bool allow_forbidden) {
	return IRCAPI::ListTablesREST(context, catalog, ns, allow_forbidden);
}

bool RestCatalogBackend::TableExists(ClientContext &context, const vector<string> &ns, const string &table_name) {
	return IRCAPI::VerifyTableExistence(context, catalog, ns, table_name);
}

IcebergLoadTableResult RestCatalogBackend::LoadTable(ClientContext &context, const vector<string> &ns,
                                                     const string &table_name,
                                                     const shared_ptr<const IcebergLoadTableResponse> &cached_result,
                                                     const string &etag) {
	return IRCAPI::LoadTableREST(context, catalog, ns, table_name, cached_result, etag);
}

rest_api_objects::LoadTableResult RestCatalogBackend::CreateTable(ClientContext &context, const vector<string> &ns,
                                                                  const IcebergCreateTableRequest &request) {
	return IRCAPI::CommitNewTable(context, catalog, ns, request);
}

CommitResult RestCatalogBackend::CommitTable(ClientContext &context, const vector<string> &ns, const string &table_name,
                                             const rest_api_objects::CommitTableRequest &request) {
	auto body = RESTObjectToJSONString(request);
	return IRCAPI::CommitTableUpdate(context, catalog, ns, table_name, body);
}

CommitResult RestCatalogBackend::CommitMultiTable(ClientContext &context,
                                                  const rest_api_objects::CommitTransactionRequest &request) {
	auto body = RESTObjectToJSONString(request);
	return IRCAPI::CommitMultiTableUpdate(context, catalog, body);
}

void RestCatalogBackend::DropTable(ClientContext &context, const vector<string> &ns, const string &table_name,
                                   bool purge_requested) {
	IRCAPI::CommitTableDelete(context, catalog, ns, table_name, purge_requested);
}

void RestCatalogBackend::RenameTable(ClientContext &context, const rest_api_objects::RenameTableRequest &request) {
	auto body = RESTObjectToJSONString(request);
	IRCAPI::CommitTableRename(context, catalog, body);
}

IcebergListViewsResult RestCatalogBackend::ListViews(ClientContext &context, const vector<string> &ns) {
	return IRCAPI::ListViewsREST(context, catalog, ns);
}

IcebergLoadViewResult RestCatalogBackend::LoadView(ClientContext &context, const vector<string> &ns,
                                                   const string &view_name) {
	return IRCAPI::LoadViewREST(context, catalog, ns, view_name);
}

void RestCatalogBackend::CreateView(ClientContext &context, const vector<string> &ns,
                                    const rest_api_objects::CreateViewRequest &request) {
	JSONWriter writer;
	writer.SetRoot(request.ToJSON(writer));
	auto json_body = writer.ToString();
	IRCAPI::CommitNewView(context, catalog, ns, json_body);
}

void RestCatalogBackend::DropView(ClientContext &context, const vector<string> &ns, const string &view_name) {
	IRCAPI::CommitViewDelete(context, catalog, ns, view_name);
}

APIResult<IRCAPICredentials> RestCatalogBackend::GetTableCredentials(ClientContext &context, const vector<string> &ns,
                                                                     const string &table_name) {
	return IRCAPI::GetTableCredentials(context, catalog, ns, table_name);
}

} // namespace duckdb
