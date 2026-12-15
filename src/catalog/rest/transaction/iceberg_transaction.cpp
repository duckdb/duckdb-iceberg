#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "duckdb/main/context.hpp"

#include "duckdb/common/assert.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/catalog/catalog_entry/index_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/storage/table/update_state.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/common/json_document.hpp"

#include <chrono>
#include <optional>
#include <random>
#include <thread>

#include "common/iceberg_constants.hpp"
#include "planning/metadata_io/manifest/iceberg_manifest_reader.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/api/iceberg_retry.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/transaction/iceberg_commit_plan.hpp"
#include "catalog/rest/iceberg_table_prefetch.hpp"
#include "catalog/rest/storage/iceberg_authorization.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/api/iceberg_add_snapshot.hpp"
#include "catalog/rest/api/iceberg_create_table_request.hpp"
#include "catalog/rest/api/catalog_api.hpp"
#include "catalog/rest/api/catalog_utils.hpp"
#include "maintenance/expire_snapshots_cleanup.hpp"
#include "core/metadata/snapshot/iceberg_snapshot.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "catalog/rest/api/iceberg_type.hpp"
#include "planning/metadata_io/avro/avro_scan.hpp"
#include "iceberg_logging.hpp"
#include "catalog/rest/api/table_update.hpp"
#include "catalog/rest/transaction/iceberg_transaction_update.hpp"
#include "rest_catalog/objects/list.hpp"

namespace duckdb {

IcebergTransactionTableState::IcebergTransactionTableState() : status(IcebergTableStatus::MISSING) {
}

IcebergTransactionTableState::IcebergTransactionTableState(shared_ptr<IcebergTable> catalog_table)
    : catalog_table(std::move(catalog_table)), status(IcebergTableStatus::ALIVE) {
}

IcebergTransactionTableState::IcebergTransactionTableState(IcebergTable &&transaction_table_p)
    : transaction_table(make_uniq<IcebergTable>(std::move(transaction_table_p))), status(IcebergTableStatus::ALIVE) {
	if (!transaction_table->GetMetadata().GetSchemas().IsEmpty()) {
		transaction_table->InitSchemaVersions();
	}
}

const IcebergTable &IcebergTransactionTableState::GetInfo() const {
	return const_cast<IcebergTransactionTableState &>(*this).GetInfo();
}

bool IcebergTransactionTableState::IsUnmodifiedCatalogTable() const {
	return IsAlive() && catalog_table && !GetInfo().HasTransactionUpdates();
}

IcebergTable &IcebergTransactionTableState::GetOrCreateTransactionInfo(ClientContext &context) {
	if (transaction_table) {
		return *transaction_table;
	}
	if (!catalog_table) {
		throw InternalException("Cannot materialize transaction table state without table information");
	}
	transaction_table = make_uniq<IcebergTable>(catalog_table->Copy(context));
	transaction_table->InitSchemaVersions();
	return *transaction_table;
}

IcebergTransaction::IcebergTransaction(IcebergCatalog &ic_catalog, TransactionManager &manager, Context &context)
    : Transaction(manager, context), db(context.GetDatabase()), catalog(ic_catalog),
      access_mode(ic_catalog.access_mode), scan_serialization_id(UUID::GenerateRandomUUID()) {
}

IcebergTransaction::~IcebergTransaction() = default;

void IcebergTransaction::Start() {
}

IcebergCatalog &IcebergTransaction::GetCatalog() {
	return catalog;
}

IcebergTablePrefetch &IcebergTransaction::GetTablePrefetch(ClientContext &context) {
	if (!table_prefetch) {
		table_prefetch = make_uniq<IcebergTablePrefetch>(context, catalog);
	}
	return *table_prefetch;
}

optional_ptr<IcebergTablePrefetch> IcebergTransaction::TryGetTablePrefetch() {
	return table_prefetch.get();
}

bool IcebergTransaction::CanUseMultiTableCommit(const IcebergTransactionAlterUpdate &alter_update) const {
	auto &capabilities = catalog.GetBackend().Capabilities();
	if (!capabilities.atomic_multi_table_commit) {
		return false;
	}
	if (capabilities.atomic_commit_with_creates) {
		return true;
	}
	for (const auto &entry : alter_update.updated_tables) {
		const auto &table_info = entry.second.get();
		if (!table_info.transaction_data) {
			continue;
		}
		if (table_info.transaction_data->has_assert_create) {
			return false;
		}
	}
	return true;
}

void IcebergTransaction::VerifyAlterUpdateAtomicity(const IcebergTransactionAlterUpdate &alter_update) const {
	if (alter_update.updated_tables.size() <= 1) {
		return;
	}
	if (CanUseMultiTableCommit(alter_update)) {
		return;
	}
	throw TransactionException("Iceberg %s cannot commit this transaction atomically because it would "
	                           "require multiple table commit requests without atomic multi-table commit support",
	                           catalog.GetBackend().Name());
}

bool IcebergTransaction::MultiTableCommitAvailable() const {
	return catalog.GetBackend().Capabilities().atomic_multi_table_commit;
}

bool IcebergTransaction::HasTableUpdate() const {
	return !std::holds_alternative<std::monostate>(transaction_update);
}

idx_t IcebergTransaction::CatalogRequestCount() const {
	// Compatible table changes share a request, as do property edits to the same namespace.
	return HasTableUpdate() + created_schemas.Size() + deleted_schemas.size() + schema_property_updates.size() +
	       created_views.size() + deleted_views.size();
}

void IcebergTransaction::VerifyCanAddRequest(RequestType request) const {
	if (CatalogRequestCount() == 0) {
		return;
	}
	auto &backend = catalog.GetBackend();
	//! A transaction makes one kind of table change (the IcebergTransactionUpdate variant), whatever the backend
	if (request == RequestType::TABLE && HasTableUpdate()) {
		throw TransactionException("Iceberg %s cannot commit this transaction atomically because it mixes "
		                           "table updates with rename/drop requests",
		                           backend.Name());
	}
	if (backend.Capabilities().atomic_catalog_commit) {
		return;
	}
	//! The backend publishes each catalog request on its own: a transaction may contain only one
	if (request == RequestType::VIEW || !created_views.empty() || !deleted_views.empty()) {
		throw TransactionException("Iceberg %s cannot commit view changes atomically with other catalog "
		                           "changes. Run each view create or drop in a separate transaction",
		                           backend.Name());
	}
	throw TransactionException("Iceberg %s cannot commit this transaction atomically because the namespace "
	                           "operation requires a separate REST request",
	                           backend.Name());
}

case_insensitive_map_t<string> &IcebergTransaction::GetSchemaProperties(ClientContext &context,
                                                                        const IcebergSchemaEntry &schema) {
	auto &info = schema_properties[schema.namespace_items];
	if (!info.properties_loaded) {
		auto properties =
		    catalog.GetBackend().LoadNamespaceProperties(context, IcebergNamespace(schema.namespace_items));
		if (properties.error) {
			properties.error->Throw();
		}
		info.properties = std::move(properties.value);
		info.properties_loaded = true;
	}
	return info.properties;
}

SchemaPropertyUpdates &IcebergTransaction::GetOrCreateSchemaPropertyUpdates(const vector<string> &namespace_items) {
	auto it = schema_property_updates.find(namespace_items);
	if (it != schema_property_updates.end()) {
		return it->second;
	}
	VerifyCanAddRequest(RequestType::NAMESPACE);
	return schema_property_updates[namespace_items];
}

IcebergTransactionAlterUpdate *IcebergTransaction::GetAlterUpdate() {
	return std::get_if<IcebergTransactionAlterUpdate>(&transaction_update);
}

const IcebergTransactionAlterUpdate *IcebergTransaction::GetAlterUpdate() const {
	return std::get_if<IcebergTransactionAlterUpdate>(&transaction_update);
}

namespace {

void RemoveFilesBestEffort(ClientContext &context, FileSystem &fs, const vector<string> &paths,
                           const char *description) {
	if (paths.empty()) {
		return;
	}
	try {
		fs.RemoveFiles(paths);
		DUCKDB_LOG(context, IcebergLogType, "Iceberg Transaction Cleanup, deleted %llu %s(s)",
		           static_cast<uint64_t>(paths.size()), description);
	} catch (std::exception &ex) {
		//! A bulk delete reports one error for the whole batch, so some of these files may well have been removed.
		DUCKDB_LOG(context, IcebergLogType,
		           "Iceberg Transaction Cleanup, failed to delete one or more of %llu %s(s): %s",
		           static_cast<uint64_t>(paths.size()), description, ex.what());
	}
}

} // namespace

void IcebergTransaction::CleanupMetadataFiles(ClientContext &context, const vector<string> &paths) {
	if (!catalog.GetBackend().Capabilities().delete_written_files || paths.empty()) {
		return;
	}
	auto &fs = FileSystem::GetFileSystem(context);
	unordered_set<string> seen;
	vector<string> unique_paths;
	unique_paths.reserve(paths.size());
	for (const auto &path : paths) {
		if (seen.insert(path).second) {
			unique_paths.push_back(path);
		}
	}
	RemoveFilesBestEffort(context, fs, unique_paths, "metadata file");
}

void IcebergTransaction::CleanupExpiredSnapshotFiles(IcebergTransactionAlterUpdate &alter_update,
                                                     ClientContext &context) {
	for (auto &entry : alter_update.updated_tables) {
		auto &table = entry.second.get();
		if (!table.transaction_data || table.transaction_data->expired_snapshots.empty()) {
			continue;
		}
		auto &transaction_data = *table.transaction_data;
		if (!transaction_data.clean_expired_files) {
			continue;
		}
		if (!catalog.GetBackend().Capabilities().delete_written_files) {
			DUCKDB_LOG(context, IcebergLogType,
			           "Iceberg Snapshot Expiration, kept the files of %llu expired snapshot(s) of table \"%s\": "
			           "remove_files_on_delete is off",
			           static_cast<uint64_t>(transaction_data.expired_snapshots.size()), table.name);
			continue;
		}
		try {
			//! The committed metadata decides what is still reachable; the reads use this table's credentials.
			table.GetLatestSchema()->Cast<IcebergTableSchemaVersion>().PrepareIcebergScanFromEntry(context);
			auto load_result = catalog.GetBackend().LoadTable(context, table.GetEntryId());
			if (load_result.error) {
				load_result.error->Throw();
			}
			auto after = load_result.value->GetMetadata(context, table, false);
			auto &before = table.GetMetadata();
			if (after->table_uuid != before.table_uuid) {
				throw InvalidConfigurationException("The table UUID changed after snapshot expiration");
			}
			auto files = PlanExpiredSnapshotFiles(context, before, transaction_data.expired_snapshots, *after);
			auto &fs = FileSystem::GetFileSystem(context);
			RemoveFilesBestEffort(context, fs, files.data_files, "expired data file");
			RemoveFilesBestEffort(context, fs, files.manifests, "expired manifest");
			RemoveFilesBestEffort(context, fs, files.manifest_lists, "expired manifest list");
			RemoveFilesBestEffort(context, fs, files.statistics_files, "expired statistics file");
		} catch (std::exception &ex) {
			//! The catalog already committed. Even an interrupted cleanup must not enter the commit failure path.
			DUCKDB_LOG(context, IcebergLogType,
			           "Iceberg Snapshot Expiration, could not determine the files of the expired snapshots of table "
			           "\"%s\", nothing deleted: %s",
			           table.name, ex.what());
		}
	}
}

void IcebergTransaction::RefreshRetryTables(IcebergTransactionAlterUpdate &alter_update,
                                            const unordered_set<IcebergEntryId, IcebergEntryIdHash> &table_ids,
                                            ClientContext &context) {
	for (const auto &table_id : table_ids) {
		auto it = alter_update.updated_tables.find(table_id);
		if (it == alter_update.updated_tables.end()) {
			continue;
		}
		auto &table_info = it->second.get();
		if (!table_info.transaction_data) {
			continue;
		}
		if (!table_info.transaction_data->RetryStateMatches(table_info)) {
			throw TransactionException("Table %s changed incompatibly while retrying commit", table_id.ToString());
		}
		table_info.RefreshFromCatalog(context);
		if (!table_info.transaction_data->RetryStateMatches(table_info)) {
			throw TransactionException("Table %s changed incompatibly while retrying commit", table_id.ToString());
		}
	}
}

void IcebergTransaction::Commit(ClientContext &context) {
	auto requests = CatalogRequestCount();
	if (requests == 0) {
		return;
	}
	auto &backend = catalog.GetBackend();
	if (!backend.Capabilities().atomic_catalog_commit && requests > 1) {
		// Staging checks enforce this invariant. Fail closed before publishing if a write path missed a check.
		Rollback();
		throw TransactionException("Iceberg %s cannot commit this transaction atomically because it has "
		                           "multiple pending catalog write requests",
		                           backend.Name());
	}

	Connection temp_con(db);
	temp_con.BeginTransaction();
	auto &temp_con_context = temp_con.context;

	// Copy user settings from the original context so that e.g. s3_access_key_id are available
	ClientConfig::GetConfig(*temp_con_context) = ClientConfig::GetConfig(context);

	try {
		IcebergCommitPlan plan(*this);
		backend.Commit(*temp_con_context, plan);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		auto alter = GetAlterUpdate();
		if (alter && alter->published.has_value()) {
			commit_state_unknown = *alter->published;
		}
		CleanupFiles();
		DropCreatedTables();
		temp_con.Rollback();
		EvictCachedTables();
		error.Throw("Failed to commit Iceberg transaction: ");
	}

	temp_con.Rollback();
}

namespace {

struct ScopedTransaction {
public:
	ScopedTransaction(DatabaseInstance &db) : connection(db) {
		connection.BeginTransaction();
	}
	~ScopedTransaction() {
		//! Prevent the connection from destructing with an active transaction
		//! As that causes it to ROLLBACK and enter CleanupFiles - resulting in a stack overflow due to recursion
		auto result = connection.Query("COMMIT");
		if (result->HasError()) {
			connection.Query("ROLLBACK");
		}
	}

public:
	ClientContext &GetContext() {
		return *connection.context;
	}

public:
	Connection connection;
};

} // namespace

void IcebergTransaction::InvalidateViewEntry(const IcebergEntryId &view_id) {
	auto entry = views.find(view_id);
	if (entry != views.end()) {
		retired_views.push_back(std::move(entry->second));
		views.erase(entry);
	}
}

void IcebergTransaction::CleanupFiles() {
	// remove any files that were written
	if (!catalog.GetBackend().Capabilities().delete_written_files) {
		// certain catalogs don't allow deletes and will have a s3.deletes attribute in the config describing this
		// aws s3 tables rejects deletes and will handle garbage collection on its own, any attempt to delete the files
		// on the aws side will result in an error.
		return;
	}
	if (commit_state_unknown) {
		// Commit may have landed (CommitStateUnknownException); keep the files.
		return;
	}
	ScopedTransaction temp_con(db);
	auto &temp_context = temp_con.GetContext();
	auto &fs = FileSystem::GetFileSystem(temp_context);

	if (auto alter_update = GetAlterUpdate()) {
		for (auto &up_table : alter_update->updated_tables) {
			auto &table = up_table.second.get();
			if (!table.transaction_data) {
				// error occurred before transaction data was initialized
				// this can happen during table creation with table schema that cannot convert to
				// an iceberg table schema due to type incompatabilities
				continue;
			}
			auto &transaction_data = table.transaction_data;
			//! Batched per table: the keys PrepareIcebergScanFromEntry registers below belong to this table, so
			//! the files have to be deleted before moving on to the next one.
			vector<string> data_files;
			unordered_set<string> seen_paths;
			for (auto &update : transaction_data->updates) {
				if (update->type != IcebergTableUpdateType::ADD_SNAPSHOT) {
					continue;
				}
				// we need to recreate the keys in the current context.
				auto &ic_table_entry = table.GetLatestSchema()->Cast<IcebergTableSchemaVersion>();
				ic_table_entry.PrepareIcebergScanFromEntry(temp_context);

				auto &add_snapshot = update->Cast<IcebergAddSnapshot>();
				for (const auto &manifest : add_snapshot.GetPendingManifests()) {
					for (const auto &manifest_entry : manifest.GetEntries()) {
						// Several deletion-vector entries can reference the same physical Puffin file.
						const auto &path = manifest_entry.data_file.file_path;
						if (seen_paths.insert(path).second) {
							data_files.push_back(path);
						}
					}
				}
			}
			RemoveFilesBestEffort(temp_context, fs, data_files, "data_file");
		}
	}
}

void IcebergTransaction::EvictCachedTables() {
	std::visit(
	    [&](auto &update) {
		    using T = std::decay_t<decltype(update)>;
		    if constexpr (std::is_same_v<T, IcebergTransactionAlterUpdate>) {
			    for (auto &up_table : update.updated_tables) {
				    up_table.second.get().InvalidateCachedTable(false);
			    }
		    } else if constexpr (std::is_same_v<T, IcebergTransactionDeleteUpdate>) {
			    update.deleted_table.get().InvalidateCachedTable(false);
		    }
	    },
	    transaction_update);
}

void IcebergTransaction::TableCreatedInCatalog(IcebergEntryId id, shared_ptr<const IcebergLoadedTable> created) {
	created_tables.push_back({std::move(id), std::move(created)});
}

void IcebergTransaction::DropCreatedTables() {
	if (created_tables.empty()) {
		return;
	}
	if (commit_state_unknown) {
		// Commit may have landed (CommitStateUnknownException); keep the tables.
		return;
	}
	ScopedTransaction temp_con(db);
	auto &temp_context = temp_con.GetContext();
	auto &backend = catalog.GetBackend();
	for (auto &table : created_tables) {
		auto state = GetLatestTableState(table.id);
		if (state && state->IsAlive()) {
			state->GetInfo().InvalidateCachedTable(true);
		}
	}
	IcebergCommitPlan plan(*this);
	backend.Abort(temp_context, plan);
	created_tables.clear();
}

void IcebergTransaction::Rollback() {
	CleanupFiles();
	DropCreatedTables();
}

IcebergTransaction &IcebergTransaction::Get(ClientContext &context, Catalog &catalog) {
	D_ASSERT(catalog.GetCatalogType() == "iceberg");
	return Transaction::Get(context, catalog).Cast<IcebergTransaction>();
}

bool IcebergTransaction::StartedBefore(ClientContext &context, timestamp_ms_t timestamp_ms) const {
	auto transaction_start_ms = IcebergUtils::GetTransactionStartTimeMS(context);
	return transaction_start_ms < timestamp_ms;
}

optional_ptr<IcebergTransactionTableState> IcebergTransaction::GetLatestTableState(const IcebergEntryId &table_id) {
	auto it = current_table_data.find(table_id);
	if (it == current_table_data.end()) {
		return nullptr;
	}
	return it->second;
}

IcebergTransactionTableState &IcebergTransaction::SetLatestTableState(const IcebergEntryId &table_id,
                                                                      IcebergTableStatus status) {
	auto it = current_table_data.find(table_id);
	if (it == current_table_data.end()) {
		it = current_table_data.emplace(table_id, IcebergTransactionTableState()).first;
	}
	it->second.SetStatus(status);
	return it->second;
}

IcebergTransactionTableState &IcebergTransaction::SetCatalogTableState(shared_ptr<IcebergTable> table) {
	auto table_id = table->GetEntryId();
	auto result = current_table_data.emplace(table_id, IcebergTransactionTableState(std::move(table)));
	return result.first->second;
}

IcebergTransactionTableState &IcebergTransaction::SetTransactionTableState(const IcebergEntryId &table_id,
                                                                           IcebergTable &&table,
                                                                           IcebergTableStatus status) {
	auto it = current_table_data.find(table_id);
	if (it == current_table_data.end()) {
		it = current_table_data.emplace(table_id, IcebergTransactionTableState(std::move(table))).first;
	} else {
		if (!it->second.IsMissing()) {
			throw InternalException("Transaction state already exists for table '%s'", table_id.ToString());
		}
		it->second = IcebergTransactionTableState(std::move(table));
	}
	it->second.SetStatus(status);
	return it->second;
}

IcebergTransactionTableState &IcebergTransaction::GetOrCreateTransactionTableState(ClientContext &context,
                                                                                   const IcebergTable &table) {
	auto table_id = table.GetEntryId();
	auto state = GetLatestTableState(table_id);
	if (state) {
		return *state;
	}
	auto copy = table.Copy(context);
	return SetTransactionTableState(table_id, std::move(copy), IcebergTableStatus::ALIVE);
}

IcebergTransactionAlterUpdate &IcebergTransaction::GetOrCreateAlter() {
	if (auto alter_update = GetAlterUpdate()) {
		return *alter_update;
	}
	VerifyCanAddRequest(RequestType::TABLE);
	return transaction_update.emplace<IcebergTransactionAlterUpdate>(*this);
}

IcebergTable &IcebergTransaction::DeleteTable(ClientContext &context, IcebergTable &table) {
	VerifyCanAddRequest(RequestType::TABLE);
	auto table_id = table.GetEntryId();
	auto state = GetLatestTableState(table_id);

	if (!state) {
		state = GetOrCreateTransactionTableState(context, table);
	}
	auto &deleted_table = state->GetOrCreateTransactionInfo(context);
	deleted_table.GetMetadata().RequireWritableVersion();
	state->SetStatus(IcebergTableStatus::DROPPED);
	transaction_update.emplace<IcebergTransactionDeleteUpdate>(*this, deleted_table);
	return state->GetInfo();
}

IcebergTable &IcebergTransaction::RenameTable(ClientContext &context, IcebergTable &table, const string &new_name) {
	VerifyCanAddRequest(RequestType::TABLE);
	auto table_id = table.GetEntryId();
	auto state = GetLatestTableState(table_id);

	if (!state) {
		state = GetOrCreateTransactionTableState(context, table);
	}
	auto &source_table = state->GetInfo();
	source_table.GetMetadata().RequireWritableVersion();
	state->SetStatus(IcebergTableStatus::RENAMED);
	auto new_table = source_table.Copy();
	new_table.name = new_name;
	auto new_table_id = new_table.GetEntryId();
	auto &new_state = SetTransactionTableState(new_table_id, std::move(new_table), IcebergTableStatus::ALIVE);

	//! Create the rename update, creating the new IcebergTable in the process
	transaction_update.emplace<IcebergTransactionRenameUpdate>(*this, source_table, new_state.GetInfo(), new_name);
	return state->GetInfo();
}

void ApplyTableUpdate(ClientContext &context, unique_lock<mutex> &table_update_guard, IcebergTable &table_info,
                      IcebergTransaction &iceberg_transaction, const std::function<void(IcebergTable &)> &callback,
                      int32_t max_version) {
	D_ASSERT(table_update_guard.owns_lock() && table_update_guard.mutex() == &iceberg_transaction.table_update_lock);
	auto &alter = iceberg_transaction.GetOrCreateAlter();
	auto &updated_table = alter.GetOrInitializeTable(context, table_info, max_version);
	callback(updated_table);
}

void ApplyTableUpdate(ClientContext &context, IcebergTable &table_info, IcebergTransaction &iceberg_transaction,
                      const std::function<void(IcebergTable &)> &callback, int32_t max_version) {
	//! Several operators or table functions of one statement can change tables of this transaction concurrently
	unique_lock<mutex> guard(iceberg_transaction.table_update_lock);
	ApplyTableUpdate(context, guard, table_info, iceberg_transaction, callback, max_version);
}

} // namespace duckdb
