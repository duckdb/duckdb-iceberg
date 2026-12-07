#include "catalog/rest/iceberg_catalog.hpp"

#include "catalog/iceberg_catalog_backend.hpp"
#include "catalog/iceberg_namespace_utils.hpp"
#include "catalog/rest/rest_catalog_backend.hpp"

#include "duckdb/storage/database_size.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"

#include "catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/api/catalog_api.hpp"
#include "catalog/rest/api/catalog_utils.hpp"
#include "common/iceberg_utils.hpp"
#include "iceberg_logging.hpp"
#include "catalog/rest/api/api_utils.hpp"
#include "rest_catalog/objects/catalog_config.hpp"

namespace duckdb {

LoadTableCachePublication::~LoadTableCachePublication() {
	if (cache) {
		cache->Release(*this);
	}
}

bool LoadTableCachePublication::TryPublish(shared_ptr<const IcebergLoadTableResponse> result, string etag) {
	return cache->TryPublish(*this, std::move(result), std::move(etag));
}

unique_ptr<LoadTableCachePublication> LoadTableResultCache::BeginLoad(const string &table_key) {
	auto publication = unique_ptr<LoadTableCachePublication>(new LoadTableCachePublication(table_key));
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto cached = tables.find(table_key);
	if (cached != tables.end()) {
		publication->cached_result = cached->second.load_table_result;
		publication->etag = cached->second.etag;
	}
	auto &pending = pending_loads[table_key];
	pending.latest = publication.get();
	pending.count++;
	publication->cache = this;
	return publication;
}

void LoadTableResultCache::Release(LoadTableCachePublication &publication) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto it = pending_loads.find(publication.table_key);
	D_ASSERT(it != pending_loads.end() && it->second.count > 0);
	it->second.count--;
	if (it->second.count == 0) {
		pending_loads.erase(it);
	} else if (it->second.latest.get() == &publication) {
		it->second.latest = nullptr;
	}
}

void LoadTableResultCache::InvalidateLoads(const string &table_key) {
	auto it = pending_loads.find(table_key);
	if (it != pending_loads.end()) {
		it->second.latest = nullptr;
	}
}

bool LoadTableResultCache::TryPublish(LoadTableCachePublication &publication,
                                      shared_ptr<const IcebergLoadTableResponse> result, string etag) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	auto it = pending_loads.find(publication.table_key);
	if (it == pending_loads.end() || it->second.latest.get() != &publication) {
		return false;
	}
	Store(publication.table_key, std::move(result), std::move(etag));
	it->second.latest = nullptr;
	return true;
}

void LoadTableResultCache::SetOrOverwrite(const string &table_key, shared_ptr<const IcebergLoadTableResponse> result) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	InvalidateLoads(table_key);
	Store(table_key, std::move(result), "");
}

void LoadTableResultCache::Store(const string &table_key, shared_ptr<const IcebergLoadTableResponse> result,
                                 string etag) {
	// With staleness disabled, retain the payload for ETag revalidation and identity-based invalidation,
	// but require a catalog request before reusing it.
	system_clock::time_point expires_at;
	if (attach_options.max_table_staleness_micros.IsValid()) {
		expires_at =
		    system_clock::now() + std::chrono::microseconds(attach_options.max_table_staleness_micros.GetIndex());
	} else {
		expires_at = system_clock::time_point::min();
	}
	auto epoch_micros = timestamp_t(duration_cast<microseconds>(expires_at.time_since_epoch()).count());
	auto expire_timestamp_ms = timestamp_ms_t(Timestamp::GetEpochMs(epoch_micros));
	tables.erase(table_key);
	tables.emplace(table_key, MetadataCacheValue(expire_timestamp_ms, std::move(result), std::move(etag)));
}

void LoadTableResultCache::EvictIfCurrent(const IcebergTable &table) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	// Even without a matching cached payload, a pre-write fetch must not repopulate the cache.
	InvalidateLoads(table.GetTableKey());
	auto it = tables.find(table.GetTableKey());
	if (it == tables.end()) {
		return;
	}
	if (it->second.load_table_result.get() != table.initialization_source.get()) {
		return;
	}
	tables.erase(it);
}

IcebergCatalog::IcebergCatalog(AttachedDatabase &db_p, AccessMode access_mode,
                               unique_ptr<IcebergAuthorization> auth_handler, IcebergAttachOptions &attach_options_p,
                               const optional<Identifier> &default_schema)
    : Catalog(db_p), access_mode(access_mode), auth_handler(std::move(auth_handler)),
      base_uri(attach_options_p.catalog_uri), version("v1"), attach_options(attach_options_p),
      default_schema(default_schema), attach_path(attach_options.warehouse), warehouse(attach_options.warehouse),
      backend(make_uniq<RestCatalogBackend>(*this)), schemas(*this), table_request_cache(attach_options) {
}

IcebergCatalog::~IcebergCatalog() = default;

IcebergCatalogBackend &IcebergCatalog::GetBackend() {
	D_ASSERT(backend);
	return *backend;
}

const IcebergCatalogBackend &IcebergCatalog::GetBackend() const {
	D_ASSERT(backend);
	return *backend;
}

void IcebergCatalog::SetBackend(unique_ptr<IcebergCatalogBackend> backend_p) {
	D_ASSERT(backend_p);
	backend = std::move(backend_p);
}

//===--------------------------------------------------------------------===//
// Catalog API
//===--------------------------------------------------------------------===//

void IcebergCatalog::Initialize(bool load_builtin) {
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
			result += ".";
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

	bool schema_exists = !iceberg_transaction.deleted_schemas.count(schema_name) &&
	                     GetBackend().SchemaExists(*context, schema_name);

	if (schema_exists) {
		if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			// Schema already exists on the server - get or create a local entry and return it
			auto entry = schemas.GetEntry(*context, schema_name, OnEntryNotFound::RETURN_NULL);
			if (entry) {
				return entry;
			}
			auto new_schema = schemas.MakeEntry(*context, IcebergNamespaceUtils::ParseSchemaName(schema_name));
			schemas.AddEntry(schema_name, new_schema);
			iceberg_transaction.schemas[schema_name] = new_schema;
			return new_schema.get();
		}
		throw CatalogException("Schema with name %s already exists", Identifier(schema_name));
	}

	// Schema does not exist - stage it locally and defer the server creation and catalog publication to commit
	iceberg_transaction.VerifyCanAddRequest(IcebergTransaction::RequestType::NAMESPACE);
	auto new_schema = schemas.MakeEntry(*context, IcebergNamespaceUtils::ParseSchemaName(schema_name));
	auto result = new_schema.get();
	iceberg_transaction.created_schemas.Add(schema_name, std::move(new_schema), info.on_conflict);
	return result;
}

void IcebergCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	if (info.cascade && endpoint_type != IcebergEndpointType::AWS_GLUE) {
		throw NotImplementedException(
		    "DROP SCHEMA <schema_name> CASCADE is not supported for Iceberg schemas currently");
	}
	if (!info.cascade && endpoint_type == IcebergEndpointType::AWS_GLUE) {
		throw NotImplementedException("DROP SCHEMA without CASCADE is not supported for AWS Glue: deleting a namespace "
		                              "also deletes its tables. Use DROP SCHEMA <schema_name> CASCADE");
	}
	info.SetQualifiedName(FoldName(info.GetQualifiedName()));

	auto &iceberg_transaction = IcebergTransaction::Get(context, *this);
	auto &path = info.GetQualifiedName().Path();
	auto schema_name = GetNamespaceKey(path, path.size() > 1 ? 1 : 0);
	bool schema_exists = iceberg_transaction.created_schemas.Contains(schema_name) ||
	                     GetBackend().SchemaExists(context, schema_name);

	if (!schema_exists) {
		if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
			// remove the entry if it exists locally
			// it could have been created during the bind phase.
			GetSchemas().RemoveEntry(schema_name, false);
			return;
		}
		throw CatalogException("Schema with name %s does not exist", Identifier(schema_name));
	}

	// Schema exists - defer the server deletion to commit
	if (!iceberg_transaction.deleted_schemas.count(schema_name)) {
		iceberg_transaction.VerifyCanAddRequest(IcebergTransaction::RequestType::NAMESPACE);
		iceberg_transaction.deleted_schemas.insert(schema_name);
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

//===--------------------------------------------------------------------===//
// Iceberg REST Catalog
//===--------------------------------------------------------------------===//

IRCEndpointBuilder IcebergCatalog::GetBaseUrl() const {
	auto url_builder = IRCEndpointBuilder();
	url_builder.SetHost(base_uri);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent(version));

	return url_builder;
}

unique_ptr<SecretEntry> IcebergCatalog::GetStorageSecret(ClientContext &context, const string &secret_name) {
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);

	vector<string> accepted_secret_types {"s3", "aws"};

	if (!secret_name.empty()) {
		auto secret_entry = context.db->GetSecretManager().GetSecretByName(transaction, secret_name);
		if (secret_entry) {
			auto secret_type = secret_entry->secret->GetType();
			auto matching_secret = std::find(accepted_secret_types.begin(), accepted_secret_types.end(), secret_type);
			if (matching_secret != accepted_secret_types.end()) {
				return secret_entry;
			}
			throw InvalidConfigurationException(
			    "Found a secret by the name of '%s', but it is not of an accepted type for a 'secret', "
			    "accepted types are: 's3' or 'aws', found %s",
			    secret_name, secret_type);
		}
		throw InvalidConfigurationException(
		    "No secret by the name of '%s' could be found, consider changing the 'secret'", secret_name);
	}

	// Check explicit defaults of both types before considering automatic fallback credentials.
	for (const auto &type : accepted_secret_types) {
		auto secret_entry =
		    context.db->GetSecretManager().GetSecretByName(transaction, StringUtil::Format("__default_%s", type));
		if (secret_entry) {
			return secret_entry;
		}
	}

	SecretMatch best_match;
	for (const auto &type : accepted_secret_types) {
		auto secret_match = context.db->GetSecretManager().LookupSecret(transaction, type + "://", type);
		if (!secret_match.HasMatch()) {
			//! Didn't result in a match at all
			continue;
		}
		if (secret_match.score < best_match.score) {
			//! Lower score, skip
			continue;
		}
		if (secret_match.score != best_match.score) {
			//! Higher score, replace the current best
			best_match = secret_match;
			continue;
		}
		if (secret_match.GetSecret().GetName() < best_match.GetSecret().GetName()) {
			best_match = secret_match;
		}
	}
	if (best_match.HasMatch()) {
		return std::move(best_match.secret_entry);
	}
	throw InvalidConfigurationException("Could not find a valid storage secret (s3 or aws)");
}

IcebergSchemaSet &IcebergCatalog::GetSchemas() {
	return schemas;
}

unique_ptr<SecretEntry> IcebergCatalog::GetIcebergSecret(ClientContext &context, const string &secret_name) {
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	unique_ptr<SecretEntry> secret_entry = nullptr;
	if (secret_name.empty()) {
		//! Try to find any secret with type 'iceberg'
		auto secret_match = context.db->GetSecretManager().LookupSecret(transaction, "", "iceberg");
		if (!secret_match.HasMatch()) {
			return nullptr;
		}
		secret_entry = std::move(secret_match.secret_entry);
	} else {
		secret_entry = context.db->GetSecretManager().GetSecretByName(transaction, secret_name);
	}
	return secret_entry;
}

unique_ptr<SecretEntry> IcebergCatalog::GetHTTPSecret(ClientContext &context, const string &secret_name) {
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	unique_ptr<SecretEntry> secret_entry = nullptr;

	if (!secret_name.empty()) {
		secret_entry = context.db->GetSecretManager().GetSecretByName(transaction, secret_name);
		if (!secret_entry) {
			throw InternalException("Secret '%s' not found", secret_name);
		}
		auto http_kv_secret = dynamic_cast<const KeyValueSecret &>(*secret_entry->secret);
		bool has_proxy = !http_kv_secret.TryGetValue("http_proxy").IsNull();
		if (has_proxy) {
			return secret_entry;
		}
	}
	auto secret_match = context.db->GetSecretManager().LookupSecret(transaction, "", "http");
	if (!secret_match.HasMatch()) {
		return nullptr;
	}
	secret_entry = std::move(secret_match.secret_entry);
	return secret_entry;
}
void IcebergCatalog::AddDefaultSupportedEndpoints() {
	// insert namespaces based on REST API spec.
	// List namespaces
	supported_urls.insert("GET /v1/{prefix}/namespaces");
	// create namespace
	supported_urls.insert("POST /v1/{prefix}/namespaces");
	// Load metadata for a Namespace
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}");
	// Drop a namespace
	supported_urls.insert("DELETE /v1/{prefix}/namespaces/{namespace}");
	// set or remove properties on a namespace
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/properties");
	// list all table identifiers
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}/tables");
	// create table in the namespace
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/tables");
	// get table from the catalog
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// commit updates to a tbale
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// drop table from a catalog
	supported_urls.insert("DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// Register a table using given metadata file location.
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/register");
	// send metrics report to this endpoint to be processed by the backend
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics");
	// Rename a table from one identifier to another.
	supported_urls.insert("POST /v1/{prefix}/tables/rename");
	// commit updates to multiple tables in an atomic transaction
	supported_urls.insert("POST /v1/{prefix}/transactions/commit");
	// Views aren't in the spec defaults; catalogs that support them advertise via /v1/config
}

void IcebergCatalog::AddS3TablesEndpoints() {
	// insert namespaces based on REST API spec.
	// List namespaces
	supported_urls.insert("GET /v1/{prefix}/namespaces");
	// create namespace
	supported_urls.insert("POST /v1/{prefix}/namespaces");
	// Load metadata for a Namespace
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}");
	// Drop a namespace
	supported_urls.insert("DELETE /v1/{prefix}/namespaces/{namespace}");
	// list all table identifiers
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}/tables");
	// create table in the namespace
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/tables");
	// get table from the catalog
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// commit updates to a table
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// drop table from a catalog
	supported_urls.insert("DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// Rename a table from one identifier to another.
	supported_urls.insert("POST /v1/{prefix}/tables/rename");
	// table exists
	supported_urls.insert("HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// namespace exists
	supported_urls.insert("HEAD /v1/{prefix}/namespaces/{namespace}");
}

void IcebergCatalog::AddGlueEndpoints() {
	// insert namespaces based on REST API spec.
	// List namespaces
	supported_urls.insert("GET /v1/{prefix}/namespaces");
	// create namespace
	supported_urls.insert("POST /v1/{prefix}/namespaces");
	// Load metadata for a Namespace
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}");
	// Drop a namespace
	supported_urls.insert("DELETE /v1/{prefix}/namespaces/{namespace}");
	// list all table identifiers
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}/tables");
	// create table in the namespace
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/tables");
	// get table from the catalog
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// table exists
	supported_urls.insert("HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// commit updates to a table
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// drop table from a catalog
	supported_urls.insert("DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}");
}

void IcebergCatalog::ParsePrefix() {
	prefix.clear();
	auto &prefix_property = attach_options.prefix;
	if (prefix_property.empty()) {
		return;
	}

	auto decoded_prefix = StringUtil::URLDecode(prefix_property);
	if (attach_options.encode_entire_prefix || !StringUtil::Equals(decoded_prefix, prefix_property)) {
		prefix.push_back(std::move(decoded_prefix));
	} else {
		prefix = StringUtil::Split(decoded_prefix, '/');
	}
}

void IcebergCatalog::Configure(ClientContext &context, const rest_api_objects::CatalogConfig &catalog_config,
                               IcebergEndpointType endpoint_type) {
	this->endpoint_type = endpoint_type;
	base_uri = attach_options.catalog_uri;
	StringUtil::RTrim(base_uri, "/");
	if (base_uri.empty()) {
		throw InvalidConfigurationException("Missing 'uri' option for Iceberg attach");
	}
	attach_options.catalog_uri = base_uri;
	warehouse = attach_options.warehouse;
	ParsePrefix();
	namespace_separator = attach_options.namespace_separator;

	catalog_properties = catalog_config.defaults;
	for (auto &entry : catalog_config.overrides) {
		catalog_properties[entry.first] = entry.second;
	}

	supported_urls.clear();
	if (auto &endpoints = catalog_config.endpoints) {
		for (auto &endpoint : *endpoints) {
			supported_urls.insert(endpoint);
		}
	}
	// should be if s3tables
	if (!catalog_config.endpoints && endpoint_type == IcebergEndpointType::AWS_S3TABLES) {
		supported_urls.clear();
		AddS3TablesEndpoints();
	} else if (!catalog_config.endpoints && endpoint_type == IcebergEndpointType::AWS_GLUE) {
		supported_urls.clear();
		AddGlueEndpoints();
	} else if (!catalog_config.endpoints) {
		AddDefaultSupportedEndpoints();
	}

	if (prefix.empty()) {
		DUCKDB_LOG(context, IcebergLogType, "No prefix found for catalog with warehouse value %s", warehouse);
	}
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
