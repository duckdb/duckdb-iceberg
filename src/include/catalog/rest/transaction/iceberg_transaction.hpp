
#pragma once

#include "duckdb/common/map.hpp"

#include "duckdb/transaction/transaction.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "catalog/rest/iceberg_schema_set.hpp"
#include "catalog/rest/catalog_entry/schema/iceberg_schema_information.hpp"
#include "catalog/rest/transaction/iceberg_pending_schema_creates.hpp"
#include "catalog/rest/api/iceberg_retry.hpp"
#include "catalog/rest/transaction/iceberg_transaction_update.hpp"

namespace duckdb {
class BoundAtClause;
class IcebergCatalog;
class IcebergTablePrefetch;
class IcebergSchemaEntry;
class IcebergTableSchemaVersion;

enum class IcebergTableStatus : uint8_t { ALIVE, DROPPED, RENAMED, MISSING };

struct IcebergTransactionTableState {
public:
	IcebergTransactionTableState();
	explicit IcebergTransactionTableState(shared_ptr<IcebergTable> catalog_table);
	explicit IcebergTransactionTableState(IcebergTable &&transaction_table);

public:
	IcebergTable &GetInfo() {
		if (transaction_table) {
			return *transaction_table;
		}
		if (!catalog_table) {
			throw InternalException("GetInfo called on IcebergTransactionTableState without a table, status: %d",
			                        static_cast<uint8_t>(status));
		}
		return *catalog_table;
	}
	const IcebergTable &GetInfo() const;
	void MarkCacheHit() {
		loaded_from_cache = true;
	}
	IcebergTable &ResolveTable(ClientContext &context, IcebergTransaction &transaction, optional_ptr<BoundAtClause> at);
	bool IsUnmodifiedCatalogTable() const;
	IcebergTable &GetOrCreateTransactionInfo(IcebergTransaction &transaction);

public:
	bool IsDroppedOrRenamed() const {
		return status == IcebergTableStatus::DROPPED || status == IcebergTableStatus::RENAMED;
	}
	bool IsMissing() const {
		return status == IcebergTableStatus::MISSING;
	}
	bool IsAlive() const {
		return status == IcebergTableStatus::ALIVE;
	}
	void SetStatus(IcebergTableStatus value) {
		status = value;
	}
	bool IsExpirationMetadataInitialized() const {
		return expiration_metadata_initialized;
	}
	void MarkExpirationMetadataInitialized() {
		expiration_metadata_initialized = true;
	}

private:
	//! The catalog state is retained as the source for lazily materializing transaction-local state.
	shared_ptr<IcebergTable> catalog_table;
	//! Lazily materialized transaction-local state. Its stable address is referenced by table updates and schema
	//! entries.
	unique_ptr<IcebergTable> transaction_table;
	//! A cold lookup has already consulted the catalog.
	bool loaded_from_cache = false;
	//! Keep earlier bindings and the transaction's ordinary reads on their original schema.
	shared_ptr<IcebergTable> snapshot_table;
	IcebergTableStatus status;
	//! True only when snapshot expiration force-refreshed and pinned this state.
	bool expiration_metadata_initialized = false;
};

struct SchemaPropertyUpdates {
	case_insensitive_map_t<string> updates;
	set<string> removals;
};

class IcebergTransaction : public Transaction {
public:
	friend struct IcebergTransactionData;
	friend struct IcebergTransactionAlterUpdate;

	IcebergTransaction(IcebergCatalog &ic_catalog, TransactionManager &manager, ClientContext &context);
	~IcebergTransaction() override;

public:
	void Start();
	void Commit();
	void Rollback();
	static IcebergTransaction &Get(ClientContext &context, Catalog &catalog);
	AccessMode GetAccessMode() const {
		return access_mode;
	}
	void DoTableUpdates(IcebergTransactionAlterUpdate &alter_update, ClientContext &context);
	void DoTableDeletes(IcebergTransactionDeleteUpdate &delete_update, ClientContext &context);
	void DoTableRename(IcebergTransactionRenameUpdate &rename_update, ClientContext &context);
	void DoSchemaCreates(ClientContext &context);
	void DoSchemaDeletes(ClientContext &context);
	void DoSchemaPropertyUpdates(ClientContext &context);
	void DoViewCreates(ClientContext &context);
	void DoViewDeletes(ClientContext &context);
	void InvalidateViewEntry(const IcebergEntryId &view_id);
	IcebergCatalog &GetCatalog();
	//! LoadTable requests scheduled ahead of binding for the tables a query references, created on first use
	IcebergTablePrefetch &GetTablePrefetch(ClientContext &context);
	optional_ptr<IcebergTablePrefetch> TryGetTablePrefetch();
	void DoMultiTableCommitUpdates(IcebergTransactionAlterUpdate &alter_update, ClientContext &context);
	void DoSingleTableCommitUpdates(IcebergTransactionAlterUpdate &alter_update, ClientContext &context);
	optional_ptr<IcebergTransactionTableState> GetLatestTableState(const IcebergEntryId &table_id);
	IcebergTransactionTableState &SetCatalogTableState(shared_ptr<IcebergTable> table);
	IcebergTransactionTableState &SetTransactionTableState(const IcebergEntryId &table_id, IcebergTable &&table,
	                                                       IcebergTableStatus status);
	IcebergTransactionTableState &GetOrCreateTransactionTableState(const IcebergTable &table);
	IcebergTransactionTableState &SetLatestTableState(const IcebergEntryId &table_id, IcebergTableStatus status);
	bool StartedBefore(timestamp_ms_t timestamp_ms) const;
	IcebergTransactionAlterUpdate &GetOrCreateAlter();
	IcebergTable &DeleteTable(IcebergTable &table);
	IcebergTable &RenameTable(IcebergTable &table, const string &new_name);
	bool MultiTableCommitAvailable() const;
	enum class RequestType : uint8_t { TABLE, NAMESPACE, VIEW };
	//! Check before staging a write that needs a new catalog request.
	void VerifyCanAddRequest(RequestType request) const;
	case_insensitive_map_t<string> &GetSchemaProperties(ClientContext &context, const IcebergSchemaEntry &schema);
	SchemaPropertyUpdates &GetOrCreateSchemaPropertyUpdates(const vector<string> &namespace_items);
	//! Register a table the catalog created without stage-create, which exists there ahead of the commit.
	void TableCreatedInCatalog(IcebergEntryId id, shared_ptr<const IcebergLoadTableResponse> created);

public:
	//! Set while a MERGE INTO is planned: its UPDATE and DELETE actions are governed by write.merge.mode, not by
	//! write.update.mode and write.delete.mode
	bool planning_merge_into = false;

private:
	bool HasTableUpdate() const;
	idx_t CatalogRequestCount() const;
	IcebergTransactionAlterUpdate *GetAlterUpdate();
	const IcebergTransactionAlterUpdate *GetAlterUpdate() const;
	bool CanUseMultiTableCommit(const IcebergTransactionAlterUpdate &alter_update) const;
	void VerifyAlterUpdateAtomicity(const IcebergTransactionAlterUpdate &alter_update) const;
	void CleanupMetadataFiles(ClientContext &context, const vector<string> &paths);
	//! After a committed snapshot expiration: delete the files only the expired snapshots reached
	void CleanupExpiredSnapshotFiles(IcebergTransactionAlterUpdate &alter_update, ClientContext &context);
	void RefreshRetryTables(IcebergTransactionAlterUpdate &alter_update,
	                        const unordered_set<IcebergEntryId, IcebergEntryIdHash> &table_ids, ClientContext &context);
	void CleanupFiles();
	//! Drop the tables registered through TableCreatedInCatalog, when the transaction does not commit.
	void DropCreatedTables();
	//! Evict the touched tables' cached LoadTableResult so a retry after a failed commit (e.g. a 409
	//! conflict) doesn't keep reusing the same stale metadata.
	void EvictCachedTables();
	//! A table commit was sent and may have published the pending files and tables.
	bool commit_may_have_succeeded = false;

	struct CreatedTable {
		IcebergEntryId id;
		//! The catalog's response to the create request
		shared_ptr<const IcebergLoadTableResponse> created;
	};
	vector<CreatedTable> created_tables;

private:
	DatabaseInstance &db;
	IcebergCatalog &catalog;
	unique_ptr<IcebergTablePrefetch> table_prefetch;
	AccessMode access_mode;

public:
	//! Process-independent identity for rejecting scan copies outside their originating transaction.
	const hugeint_t scan_serialization_id;

	//! Schemas referenced by this transaction that have to stay alive for the duration of the transaction.
	unordered_map<string, shared_ptr<IcebergSchemaEntry>> schemas;
	//! Schemas staged by this transaction. These are separate from catalog-referenced schemas so both generations stay
	//! alive when a transaction creates a schema after referencing a stale entry with the same name.
	IcebergPendingSchemaCreates created_schemas;
	//! Tables referenced by this transaction that have to stay alive for the duration of the transaction.
	unordered_map<IcebergEntryId, shared_ptr<IcebergTable>, IcebergEntryIdHash> tables;
	//! The visible state of every resolved table in this transaction.
	unordered_map<IcebergEntryId, IcebergTransactionTableState, IcebergEntryIdHash> current_table_data;
	//! Declared after the schema and table states so update references are destroyed before the referenced states.
	IcebergTransactionUpdate transaction_update;

	//! views that have been created in this transaction, to be committed on commit.
	unordered_map<IcebergEntryId, unique_ptr<CreateViewInfo>, IcebergEntryIdHash> created_views;
	//! Resolved views belong to this transaction, never to the shared schema cache.
	unordered_map<IcebergEntryId, unique_ptr<ViewCatalogEntry>, IcebergEntryIdHash> views;
	//! Keep replaced entries alive for statements already bound in this transaction.
	vector<unique_ptr<ViewCatalogEntry>> retired_views;
	//! Catalog view listings, keyed by schema name, with transaction-local lifetime.
	unordered_map<string, unordered_set<string>> listed_views;
	//! views that have been deleted in this transaction, to be deleted on commit.
	unordered_set<IcebergEntryId, IcebergEntryIdHash> deleted_views;

	unordered_set<string> deleted_schemas;

	bool called_list_schemas = false;
	//! Set of schemas that this transaction has listed tables for
	unordered_set<string> listed_schemas;

	unordered_set<string> looked_up_entries;
	mutex lock;
	//! Operators and table functions of one statement run on different threads. This lock serializes the ones that
	//! change catalog state: table updates, snapshot expiration, the table creation of a CREATE TABLE AS, and
	//! accesses to transaction-local namespace properties.
	//! Lock order: IcebergCopyToFile::create_lock before table_update_lock, and table_update_lock before
	//! IcebergTransaction::lock and IcebergTransactionData::lock.
	mutex table_update_lock;

private:
	//! Loaded namespace properties and pending edits are visible only within this transaction.
	map<vector<string>, IcebergSchemaInformation> schema_properties;
	map<vector<string>, SchemaPropertyUpdates> schema_property_updates;
};

//! Registers 'table_info' as changed in the transaction and applies 'callback' to its transaction-local state, while
//! holding IcebergTransaction::table_update_lock. The lock is not recursive: 'callback' must not call ApplyTableUpdate
void ApplyTableUpdate(IcebergTable &table_info, IcebergTransaction &iceberg_transaction,
                      const std::function<void(IcebergTable &)> &callback);
//! The same for a caller that holds the lock already: 'table_update_guard' has to own table_update_lock
void ApplyTableUpdate(unique_lock<mutex> &table_update_guard, IcebergTable &table_info,
                      IcebergTransaction &iceberg_transaction, const std::function<void(IcebergTable &)> &callback);

} // namespace duckdb
