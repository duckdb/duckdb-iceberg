#pragma once

#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/storage/external_file_cache/caching_file_system_wrapper.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/api/catalog_api.hpp"
#include "core/metadata/manifest/iceberg_manifest.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "rest_catalog/objects/storage_credential.hpp"
#include "iceberg_attach.hpp"
#include "catalog/rest/iceberg_table_metadata_cache.hpp"

namespace duckdb {
class LoadTableCachePublication;
class IcebergTableSchema;
class ParsedExpression;
struct CreateTableInfo;
class IcebergSchemaEntry;
struct IcebergManifestEntry;

struct IRCAPITableCredentials {
	unique_ptr<CreateSecretInput> config;
	vector<CreateSecretInput> storage_credentials;
};

struct IcebergTable {
public:
	IcebergTable(IcebergCatalog &catalog, IcebergSchemaEntry &schema, const string &name,
	             IcebergTableMetadata metadata);
	IcebergTable(IcebergCatalog &catalog, IcebergSchemaEntry &schema, const string &name,
	             shared_ptr<const IcebergLoadTableResponse> load_table_result);
	IcebergTable(IcebergCatalog &catalog, IcebergSchemaEntry &schema, const string &name,
	             shared_ptr<const IcebergTableMetadata> metadata);
	//! A listing placeholder has no schemas until FillEntry resolves it.
	static shared_ptr<IcebergTable> CreatePlaceholder(IcebergCatalog &catalog, IcebergSchemaEntry &schema,
	                                                  const string &name);

public:
	//! Resolve credential options in context and register the secrets in destination (defaults to context).
	void LoadCredentials(ClientContext &context, optional_ptr<ClientContext> destination = nullptr) const;
	void LoadCredentials(ClientContext &context, IRCAPITableCredentials table_credentials,
	                     optional_ptr<ClientContext> destination = nullptr) const;
	optional_ptr<CatalogEntry> GetLatestSchema();
	idx_t GetIcebergVersion() const;
	optional_ptr<CatalogEntry> GetSchemaVersion(optional_ptr<BoundAtClause> at);
	optional_ptr<CatalogEntry> CreateSchemaVersion(const IcebergTableSchema &table_schema);
	idx_t GetMaxSchemaId();
	idx_t GetNextPartitionSpecId();
	idx_t GetNextPartitionFieldId() const;
	idx_t GetNextSortOrderId();
	optional<int64_t> GetExistingSpecId(IcebergPartitionSpec &spec);
	optional<int64_t> GetExistingSortOrderId(IcebergSortOrder &sort_order);
	void SetPartitionedBy(IcebergTransaction &transaction, const vector<unique_ptr<ParsedExpression>> &partition_keys,
	                      const IcebergTableSchema &schema);
	void SetSortedBy(IcebergTransaction &transaction, const vector<OrderByNode> &orders,
	                 const IcebergTableSchema &schema, bool first_sort_spec = false);
	//! Build an IcebergPartitionSpec from parsed PARTITIONED BY expressions and a schema.
	static IcebergPartitionSpec BuildPartitionSpec(const vector<unique_ptr<ParsedExpression>> &partition_keys,
	                                               const IcebergTableSchema &schema, int32_t spec_id,
	                                               idx_t base_partition_field_id);
	static IcebergSortOrder BuildSortOrder(ClientContext &context, const vector<OrderByNode> &orders,
	                                       const IcebergTableSchema &schema, int32_t sort_order_id);
	//! Build a sort order from CreateTableInfo::sort_keys (expressions in the current DuckDB parser),
	//! resolving direction and null ordering from the client settings.
	static IcebergSortOrder BuildSortOrder(ClientContext &context,
	                                       const vector<unique_ptr<ParsedExpression>> &sort_keys,
	                                       const IcebergTableSchema &schema, int32_t sort_order_id);
	IRCAPITableCredentials GetVendedCredentials(ClientContext &context) const;
	IRCAPITableCredentials
	GetVendedCredentials(ClientContext &context, const vector<rest_api_objects::StorageCredential> &storage_credentials,
	                     optional_ptr<const case_insensitive_map_t<string>> config_override = nullptr) const;
	const string &BaseFilePath() const;
	//! Verify if the catalog asks for unsupported read side encryption
	void VerifyReadEncryptionSupported() const;
	//! Verify if the catalog asks for unsupported write side encryption
	void VerifyWriteEncryptionSupported() const;
	bool IsRenamed() const;

	IcebergTransactionData &GetOrCreateTransactionData(IcebergTransaction &transaction);

	static string GetTableKey(const IcebergCatalog &catalog, const vector<string> &namespace_items,
	                          const string &table_name);
	string GetTableKey() const;
	IcebergTableMetadata CreateMetadataFromLog(ClientContext &context, timestamp_ms_t transaction_start_ms,
	                                           timestamp_ms_t metadata_cutoff_ms) const;
	// With metadata-log enabled, reconstruct table state at transaction start plus the clock-skew allowance.
	// Otherwise pin and copy the complete catalog state that was resolved for this transaction.
	IcebergTable Copy(IcebergTransaction &iceberg_transaction) const;
	// This copy is used for deletes, where we don't care about valid table state
	IcebergTable Copy() const;
	void InitSchemaVersions();

	bool HasTransactionUpdates() const;
	//! Initialize from a LoadTableResult, preferring the authoritative metadata file referenced by
	//! 'metadata-location' over the metadata embedded in the catalog response.
	void InitializeFromCatalogResponse(ClientContext &context,
	                                   shared_ptr<const IcebergLoadTableResponse> load_table_result);
	void RefreshFromCatalog(ClientContext &context);

	const IcebergTableMetadata &GetMetadata() const;
	shared_ptr<const IcebergTableMetadata> GetMetadataOwner() const;
	//! Only transaction-local writers may request mutable metadata. Detaches from cached metadata and
	//! any outstanding scan/copy before changing it. References obtained from an owner stay valid.
	IcebergTableMetadata &GetMetadataMutable();

public:
	IcebergCatalog &catalog;
	IcebergSchemaEntry &schema;
	string name;
	case_insensitive_map_t<string> config;
	vector<rest_api_objects::StorageCredential> storage_credentials;
	unordered_map<int32_t, unique_ptr<IcebergTableSchemaVersion>> schema_versions;
	// dummy entry to hold existence of a table, but no schema versions
	unique_ptr<IcebergTableSchemaVersion> dummy_entry;
	unique_ptr<IcebergTransactionData> transaction_data;
	//! Owns the validated generation used for identity-based eviction (not a historical metadata identity).
	shared_ptr<const IcebergLoadTableResponse> initialization_source;
	//! Set on the shared entry when a transaction commits changes to this table. A lookup always reloads, but a
	//! scan serves the entry as resolved, so it reloads a stale one first. Guarded by the owning table set's lock.
	bool stale = false;

private:
	void ApplyRefreshResult(ClientContext &context, IcebergLoadTableResult result,
	                        LoadTableCachePublication &publication);
	void SetLoadTableResult(shared_ptr<const IcebergLoadTableResponse> load_table_result);
	vector<string> GetS3EncryptionTypes() const;
	shared_ptr<const IcebergTableMetadata> table_metadata;
	shared_ptr<IcebergTableMetadata> mutable_metadata;

	//! Unchanged by rename, used to check for a rename
	const string original_name;
};

} // namespace duckdb
