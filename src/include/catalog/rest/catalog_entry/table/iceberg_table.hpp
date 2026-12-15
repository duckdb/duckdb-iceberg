#pragma once

#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/common/mutex.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/api/catalog_api.hpp"
#include "core/metadata/manifest/iceberg_manifest.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "rest_catalog/objects/storage_credential.hpp"
#include "iceberg_attach.hpp"
#include "catalog/rest/iceberg_table_metadata_cache.hpp"

namespace duckdb {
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
	             shared_ptr<const IcebergLoadedTable> load_table_result);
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
	//! The entry for Spark's 't.branch_<name>' ('is_branch') or 't.tag_<name>' selector. Throws if there's no such ref.
	optional_ptr<CatalogEntry> GetSelectorEntry(const IcebergTableSelector &selector);
	//! The entry the data changes of this transaction read and write: their branch, at the current schema
	IcebergTableSchemaVersion &GetWriteEntry();
	idx_t GetMaxSchemaId();
	idx_t GetNextPartitionSpecId();
	idx_t GetNextPartitionFieldId() const;
	idx_t GetNextSortOrderId();
	optional<int64_t> GetExistingSpecId(IcebergPartitionSpec &spec);
	optional<int64_t> GetExistingSortOrderId(IcebergSortOrder &sort_order);
	void SetPartitionedBy(IcebergTransaction &transaction, const vector<unique_ptr<ParsedExpression>> &partition_keys,
	                      const IcebergTableSchema &schema);
	void SetSortedBy(ClientContext &context, IcebergTransaction &transaction, const vector<OrderByNode> &orders,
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
	GetVendedCredentials(ClientContext &context, const vector<IcebergStorageCredential> &storage_credentials,
	                     optional_ptr<const case_insensitive_map_t<string>> config_override = nullptr) const;
	const string &BaseFilePath() const;
	//! Verify if the catalog asks for unsupported read side encryption
	void VerifyReadEncryptionSupported() const;
	//! Check the table format and catalog encryption requirements before writing files.
	void VerifyWriteSupported(int32_t max_version = MAX_ICEBERG_WRITE_VERSION) const;
	bool IsRenamed() const;

	IcebergTransactionData &GetOrCreateTransactionData(IcebergTransaction &transaction);

	IcebergEntryId GetEntryId() const;
	IcebergTableMetadata CreateMetadataFromLog(ClientContext &context, timestamp_ms_t transaction_start_ms,
	                                           timestamp_ms_t metadata_cutoff_ms) const;
	// With metadata-log enabled, reconstruct table state at transaction start plus the clock-skew allowance.
	// Otherwise pin and copy the complete catalog state that was resolved for this transaction.
	IcebergTable Copy(ClientContext &context) const;
	// This copy is used for deletes, where we don't care about valid table state
	IcebergTable Copy() const;
	void InitSchemaVersions();

	bool HasTransactionUpdates() const;
	//! Initialize from a generation the catalog backend loaded (for REST, preferring the authoritative metadata file
	//! referenced by 'metadata-location' over the metadata embedded in the catalog response).
	void InitializeFromCatalogResponse(ClientContext &context, shared_ptr<const IcebergLoadedTable> load_table_result,
	                                   optional_ptr<IcebergTableLoad> load = nullptr);
	void RefreshFromCatalog(ClientContext &context);
	void InvalidateCachedTable(bool dropped) const;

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
	vector<IcebergStorageCredential> storage_credentials;
	unordered_map<int32_t, unique_ptr<IcebergTableSchemaVersion>> schema_versions;
	//! Entries for branch and tag selectors, by selector and schema id. Cleared with schema_versions.
	//! Unlike schema_versions they are created while binding, on a table that other connections may share.
	struct RefEntryCache {
		RefEntryCache() = default;
		//! The entries point back at their table, so a moved table starts with an empty cache
		RefEntryCache(RefEntryCache &&) noexcept {
		}
		RefEntryCache &operator=(RefEntryCache &&) noexcept {
			lock_guard<mutex> guard(lock);
			entries.clear();
			return *this;
		}
		void Clear() {
			lock_guard<mutex> guard(lock);
			entries.clear();
		}

		mutex lock;
		unordered_map<string, unique_ptr<IcebergTableSchemaVersion>> entries;
	};
	RefEntryCache ref_entries;
	// dummy entry to hold existence of a table, but no schema versions
	unique_ptr<IcebergTableSchemaVersion> dummy_entry;
	unique_ptr<IcebergTransactionData> transaction_data;
	//! Owns the validated generation used for identity-based eviction (not a historical metadata identity).
	shared_ptr<const IcebergLoadedTable> initialization_source;

private:
	void SetLoadTableResult(shared_ptr<const IcebergLoadedTable> load_table_result);
	unique_ptr<IcebergTableSchemaVersion> BuildSchemaVersion(const IcebergTableSchema &table_schema);
	vector<string> GetS3EncryptionTypes() const;
	shared_ptr<const IcebergTableMetadata> table_metadata;
	shared_ptr<IcebergTableMetadata> mutable_metadata;

	//! Unchanged by rename, used to check for a rename
	const string original_name;
};

} // namespace duckdb
