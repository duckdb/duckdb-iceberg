#pragma once

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/common/enums/access_mode.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/common/http_util.hpp"

#include "catalog/rest/api/url_utils.hpp"
#include "catalog/rest/iceberg_schema_set.hpp"
#include "catalog/rest/iceberg_table_metadata_cache.hpp"
#include "catalog/rest/storage/iceberg_authorization.hpp"
#include "common/iceberg_utils.hpp"

namespace duckdb {

namespace rest_api_objects {
class CatalogConfig;
}

class IcebergSchemaEntry;
struct IcebergTable;

class MetadataCacheValue {
public:
	MetadataCacheValue(timestamp_ms_t expire_timestamp_ms, shared_ptr<const IcebergLoadTableResponse> load_table_result,
	                   string etag)
	    : expire_timestamp_ms(expire_timestamp_ms), load_table_result(std::move(load_table_result)),
	      etag(std::move(etag)) {
	}

public:
	//! The timestamp until when this entry is valid
	timestamp_ms_t expire_timestamp_ms;
	//! The payload of the cache entry
	shared_ptr<const IcebergLoadTableResponse> load_table_result;
	string etag;
};

class LoadTableResultCache;

//! Caller-owned state controlling whether a fetched result can enter the cache.
//! The cache must outlive this state, which is kept separate from worker requests.
class LoadTableCachePublication {
public:
	~LoadTableCachePublication();
	bool TryPublish(shared_ptr<const IcebergLoadTableResponse> result, string etag);

	//! An expired response may still be revalidated with its ETag.
	shared_ptr<const IcebergLoadTableResponse> cached_result;
	string etag;

private:
	friend class LoadTableResultCache;
	explicit LoadTableCachePublication(string table_key) : table_key(std::move(table_key)) {
	}
	LoadTableCachePublication(const LoadTableCachePublication &) = delete;
	LoadTableCachePublication &operator=(const LoadTableCachePublication &) = delete;

	optional_ptr<LoadTableResultCache> cache;
	string table_key;
};

class LoadTableResultCache {
public:
	LoadTableResultCache(IcebergAttachOptions &attach_options) : attach_options(attach_options) {
	}

public:
	bool Get(ClientContext &context, const string &table_key,
	         const std::function<void(shared_ptr<const IcebergLoadTableResponse>)> &callback,
	         bool validate_cache = true) {
		shared_ptr<const IcebergLoadTableResponse> response;
		{
			annotated_lock_guard<annotated_mutex> guard(lock);
			auto it = tables.find(table_key);
			if (it == tables.end()) {
				return false;
			}
			auto transaction_start_ms = IcebergUtils::GetTransactionStartTimeMS(context);
			if (validate_cache && transaction_start_ms > it->second.expire_timestamp_ms) {
				return false;
			}
			response = it->second.load_table_result;
		}
		// Metadata parsing (including authoritative file I/O) never holds the catalog-wide lock.
		callback(std::move(response));
		return true;
	}
	//! Create publication state before fetching. A later fetch supersedes earlier loads for the same key.
	unique_ptr<LoadTableCachePublication> BeginLoad(const string &table_key);
	//! Authoritative publication (e.g. staged creation) also invalidates outstanding fetches.
	void SetOrOverwrite(const string &table_key, shared_ptr<const IcebergLoadTableResponse> load_table_result);

	//! Evict only if the table was initialized from the result that is still cached for its key.
	void EvictIfCurrent(const IcebergTable &table);

private:
	friend class LoadTableCachePublication;
	struct PendingLoads {
		optional_ptr<LoadTableCachePublication> latest;
		idx_t count = 0;
	};
	bool TryPublish(LoadTableCachePublication &publication, shared_ptr<const IcebergLoadTableResponse> result,
	                string etag);
	void Release(LoadTableCachePublication &publication);
	void InvalidateLoads(const string &table_key) DUCKDB_REQUIRES(lock);
	void Store(const string &table_key, shared_ptr<const IcebergLoadTableResponse> result, string etag)
	    DUCKDB_REQUIRES(lock);

	IcebergAttachOptions &attach_options;
	annotated_mutex lock;
	unordered_map<string, MetadataCacheValue> tables DUCKDB_GUARDED_BY(lock);
	unordered_map<string, PendingLoads> pending_loads DUCKDB_GUARDED_BY(lock);
};

class IcebergCatalog : public Catalog {
public:
	explicit IcebergCatalog(AttachedDatabase &db_p, AccessMode access_mode,
	                        unique_ptr<IcebergAuthorization> auth_handler, IcebergAttachOptions &attach_options,
	                        const optional<Identifier> &default_schema);
	~IcebergCatalog() override;

public:
	static unique_ptr<SecretEntry> GetStorageSecret(ClientContext &context, const string &secret_name);
	static unique_ptr<SecretEntry> GetIcebergSecret(ClientContext &context, const string &secret_name);
	static unique_ptr<SecretEntry> GetHTTPSecret(ClientContext &context, const string &secret_name);
	void ParsePrefix();
	void Configure(ClientContext &context, const rest_api_objects::CatalogConfig &config,
	               IcebergEndpointType endpoint_type);
	IRCEndpointBuilder GetBaseUrl() const;
	string GetWarehouse() const {
		return warehouse;
	}
	//! Whether or not this catalog should search a specific type with the standard priority
	CatalogLookupBehavior CatalogTypeLookupRule(CatalogType type) const override {
		switch (type) {
		case CatalogType::TABLE_FUNCTION_ENTRY:
		case CatalogType::SCALAR_FUNCTION_ENTRY:
		case CatalogType::AGGREGATE_FUNCTION_ENTRY:
			return CatalogLookupBehavior::NEVER_LOOKUP;
		default:
			return CatalogLookupBehavior::STANDARD;
		}
	}
	bool CheckAmbiguousCatalogOrSchema(ClientContext &context, const Identifier &schema) override {
		return false;
	}
	optional<Identifier> GetDefaultSchema() const override;
	ErrorData SupportsCreateTable(BoundCreateTableInfo &info) override;
	//! Applies IDENTIFIER_CASE to a namespace or table name
	string FoldIdentifier(const string &name) const;
	//! Applies IDENTIFIER_CASE to the schema and name parts, keeping the catalog alias as written
	QualifiedName FoldName(const QualifiedName &name) const;
	//! The key of a namespace in the schema set: its schema parts, from 'start' on, joined with '.'
	static string GetNamespaceKey(const vector<Identifier> &schema_path, idx_t start = 0);
	bool SupportsNestedSchemas() const override {
		return true;
	}

public:
	void Initialize(bool load_builtin) override;
	string GetCatalogType() override {
		return "iceberg";
	}
	bool SupportsTimeTravel() const override {
		return true;
	}
	void DropSchema(ClientContext &context, DropInfo &info) override;
	optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) override;
	void ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) override;
	IcebergSchemaSet &GetSchemas();
	optional_ptr<SchemaCatalogEntry> LookupSchema(CatalogTransaction transaction, const EntryLookupInfo &schema_lookup,
	                                              OnEntryNotFound if_not_found) override;
	PhysicalOperator &PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
	                             optional_ptr<PhysicalOperator> plan) override;
	PhysicalOperator &PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner, LogicalCreateTable &op,
	                                    PhysicalOperator &plan) override;
	//! Plans a copy-on-write DELETE itself; any other DELETE plans its child and continues below
	PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op) override;
	PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
	                             PhysicalOperator &plan) override;
	//! Shared delete-planning body both PlanDelete and MERGE build on; only PlanDelete additionally opts the
	//! standalone DELETE into metadata-only deletes, so MERGE must plan its delete action through here directly.
	PhysicalOperator &PlanDeleteOperation(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
	                                      PhysicalOperator &plan);
	//! Plans a copy-on-write UPDATE itself; any other UPDATE plans its child and continues below
	PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op) override;
	PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
	                             PhysicalOperator &plan) override;
	PhysicalOperator &PlanMergeInto(ClientContext &context, PhysicalPlanGenerator &planner, LogicalMergeInto &op,
	                                PhysicalOperator &plan) override;
	PhysicalOperator &PlanCopyOnWriteMergeInto(ClientContext &context, PhysicalPlanGenerator &planner,
	                                           LogicalMergeInto &op, PhysicalOperator &plan,
	                                           IcebergTableSchemaVersion &table);
	unique_ptr<LogicalOperator> BindCreateIndex(Binder &binder, CreateStatement &stmt, TableCatalogEntry &table,
	                                            unique_ptr<LogicalOperator> plan) override;
	DatabaseSize GetDatabaseSize(ClientContext &context) override;
	void AddDefaultSupportedEndpoints();
	void AddS3TablesEndpoints();
	void AddGlueEndpoints();
	//! Whether or not this is an in-memory Iceberg database
	bool InMemory() override;
	string GetDBPath() override;
	//! Allow ATTACH OR REPLACE to actually re-attach when iceberg-specific options change
	bool HasConflictingAttachOptions(const string &path, const AttachOptions &options) override;
	void SetAttachOptions(const unordered_map<string, Value> &options);
	//! Throws if the write mode property doesn't allow merge-on-read delete files, which is all DuckDB-Iceberg writes
	static void VerifyMergeOnRead(const IcebergTableMetadata &metadata, const string &table_name,
	                              const string &write_mode_property);

public:
	AccessMode access_mode;
	unique_ptr<IcebergAuthorization> auth_handler;
	//! Base URI of the REST catalog
	string base_uri;
	//! version
	const string version;
	//! optional prefix path components
	vector<string> prefix;
	string namespace_separator = "\x1f";
	//! attach options
	IcebergAttachOptions attach_options;
	//! Optionally (user-)provided default schema to use
	optional<Identifier> default_schema;
	case_insensitive_map_t<string> catalog_properties;

private:
	IcebergEndpointType endpoint_type = IcebergEndpointType::INVALID;
	//! Original client selector, used for ATTACH OR REPLACE comparisons.
	const string attach_path;
	//! warehouse
	string warehouse;
	//! Normalized attach options (after core stripping) used to detect a conflicting ATTACH OR REPLACE
	unordered_map<string, Value> normalized_attach_options;

public:
	unordered_set<string> supported_urls;
	IcebergSchemaSet schemas;
	LoadTableResultCache table_request_cache;
};

} // namespace duckdb
