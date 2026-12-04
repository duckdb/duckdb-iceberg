#include "catalog/rest/transaction/iceberg_transaction.hpp"

#include "duckdb/common/assert.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception/http_exception.hpp"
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

IcebergTable &IcebergTransactionTableState::GetOrCreateTransactionInfo(IcebergTransaction &transaction) {
	if (transaction_table) {
		return *transaction_table;
	}
	if (!catalog_table) {
		throw InternalException("Cannot materialize transaction table state without table information");
	}
	transaction_table = make_uniq<IcebergTable>(catalog_table->Copy(transaction));
	transaction_table->InitSchemaVersions();
	return *transaction_table;
}

IcebergTransaction::IcebergTransaction(IcebergCatalog &ic_catalog, TransactionManager &manager, ClientContext &context)
    : Transaction(manager, context), db(*context.db), catalog(ic_catalog), access_mode(ic_catalog.access_mode),
      scan_serialization_id(UUID::GenerateRandomUUID()) {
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

template <class RESTObject>
static string RESTObjectToJSONString(const RESTObject &object) {
	JSONWriter writer;
	writer.SetRoot(object.ToJSON(writer));
	return writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);
}

static string ConstructTableUpdateJSON(rest_api_objects::CommitTableRequest &table_change) {
	return RESTObjectToJSONString(table_change);
}

static rest_api_objects::TableRequirement CreateAssertRefSnapshotIdRequirement(const IcebergSnapshot &old_snapshot) {
	rest_api_objects::TableRequirement req;
	req.assert_ref_snapshot_id = rest_api_objects::AssertRefSnapshotId();

	auto &res = *req.assert_ref_snapshot_id;
	res.ref = "main";
	res.snapshot_id = old_snapshot.snapshot_id;
	res.type = "assert-ref-snapshot-id";
	return req;
}

static rest_api_objects::TableRequirement CreateAssertNoSnapshotRequirement() {
	rest_api_objects::TableRequirement req;
	req.assert_ref_snapshot_id = rest_api_objects::AssertRefSnapshotId();

	auto &res = *req.assert_ref_snapshot_id;
	res.ref = "main";
	res.type = "assert-ref-snapshot-id";
	return req;
}

namespace {

struct SingleTableStagedCommit {
	rest_api_objects::CommitTableRequest request;
	vector<string> created_metadata_files;
	bool retryable = false;
	//! Retried by planning the snapshot expiration again on the refreshed table
	bool expiration_retryable = false;
	IcebergRetryConfig retry_config;
};

struct MultiTableStagedCommit {
	rest_api_objects::CommitTransactionRequest request;
	vector<string> created_metadata_files;
	unordered_set<string> table_keys;
	bool retryable = false;
	IcebergRetryConfig retry_config;
};

//! Per-retry-loop backoff state: decorrelated jitter (de-synchronizes a thundering herd of
//! concurrent writers) plus a cumulative total-timeout budget. Independent RNG per loop so
//! concurrent committers do not wake in lockstep.
struct IcebergRetryBackoff {
	explicit IcebergRetryBackoff(const IcebergRetryConfig &config_p)
	    : config(config_p), prev_sleep_ms(config_p.min_wait_ms), start(std::chrono::steady_clock::now()),
	      rng(std::random_device {}() ^
	          static_cast<uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count())),
	      dist(0.0, 1.0) {
	}

	//! Sleep before the next attempt (attempt is the just-failed 0-based attempt index). Returns
	//! false if the wait would exceed commit.retry.total-timeout-ms (only after >=1 retry, mirroring
	//! Java's Tasks.runTaskWithRetry), signalling the caller to stop retrying.
	bool WaitBeforeRetry(idx_t attempt) {
		auto wait_ms = config.DecorrelatedBackoffMs(prev_sleep_ms, dist(rng));
		prev_sleep_ms = wait_ms;
		auto elapsed_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
		if (attempt > 0 && (wait_ms > config.total_wait_ms || elapsed_ms > config.total_wait_ms - wait_ms)) {
			return false;
		}
		if (wait_ms > 0) {
			std::this_thread::sleep_for(std::chrono::milliseconds(wait_ms));
		}
		return true;
	}

	IcebergRetryConfig config;
	int64_t prev_sleep_ms;
	std::chrono::steady_clock::time_point start;
	std::mt19937_64 rng;
	std::uniform_real_distribution<double> dist;
};

static void CreateTableRequirements(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state,
                                    const IcebergTransactionData &transaction_data,
                                    const optional_ptr<const IcebergSnapshot> &current_snapshot) {
	const bool has_assert_create = transaction_data.has_assert_create;
	for (auto &requirement : transaction_data.requirements) {
		requirement->CreateRequirement(db, context, commit_state);
	}
	if (!has_assert_create &&
	    (transaction_data.assert_schema_id || transaction_data.HasUpdate(IcebergTableUpdateType::SET_CURRENT_SCHEMA))) {
		AssertCurrentSchemaIdRequirement requirement(transaction_data.initial_schema_id);
		requirement.CreateRequirement(db, context, commit_state);
	}
	//! As in Iceberg's UpdateRequirements: these updates are only valid on top of the table state this transaction
	//! started from, so the commit asserts that state.
	if (!has_assert_create && (transaction_data.assert_last_assigned_field_id ||
	                           transaction_data.HasUpdate(IcebergTableUpdateType::ADD_SCHEMA))) {
		AssertLastAssignedFieldIdRequirement requirement(
		    NumericCast<int32_t>(transaction_data.initial_last_column_id.GetIndex()));
		requirement.CreateRequirement(db, context, commit_state);
	}
	if (!has_assert_create && transaction_data.HasUpdate(IcebergTableUpdateType::ADD_PARTITION_SPEC)) {
		AssertLastAssignedPartitionIdRequirement requirement(transaction_data.initial_last_partition_field_id);
		requirement.CreateRequirement(db, context, commit_state);
	}
	// A concurrent layout change can invalidate the layout IDs chosen for replacement files.
	const bool assert_both_layouts = transaction_data.drops_field || transaction_data.replaces_table;
	if (!has_assert_create &&
	    (assert_both_layouts || transaction_data.HasUpdate(IcebergTableUpdateType::SET_DEFAULT_SPEC))) {
		AssertDefaultSpecIdRequirement requirement(transaction_data.initial_default_spec_id);
		requirement.CreateRequirement(db, context, commit_state);
	}
	if (!has_assert_create &&
	    (assert_both_layouts || transaction_data.HasUpdate(IcebergTableUpdateType::SET_DEFAULT_SORT_ORDER))) {
		//! V1 metadata may omit sort orders; its implicit default is the unsorted order.
		int32_t default_sort_order_id = UNSORTED_SORT_ORDER_ID;
		if (transaction_data.initial_default_sort_order_id.IsValid()) {
			default_sort_order_id = NumericCast<int32_t>(transaction_data.initial_default_sort_order_id.GetIndex());
		}
		AssertDefaultSortOrderIdRequirement requirement(default_sort_order_id);
		requirement.CreateRequirement(db, context, commit_state);
	}
	if (!has_assert_create && commit_state.table_info.HasTransactionUpdates()) {
		auto uuid_requirement = AssertTableUUIDRequirement(transaction_data.initial_table_uuid);
		uuid_requirement.CreateRequirement(db, context, commit_state);
	}
	if (transaction_data.replaces_table) {
		AssertRefSnapshotId requirement(transaction_data.initial_snapshot_id);
		requirement.CreateRequirement(db, context, commit_state);
	} else if (current_snapshot && !transaction_data.alters.empty()) {
		commit_state.table_change.requirements.push_back(CreateAssertRefSnapshotIdRequirement(*current_snapshot));
	} else if (!current_snapshot && !transaction_data.alters.empty() && !has_assert_create) {
		commit_state.table_change.requirements.push_back(CreateAssertNoSnapshotRequirement());
	}
}

//! Safe to re-apply a DELETE on retry only if every commit in (base, tip] was a
//! pure append and the tip descends from the scanned snapshot. Keep the sequence
//! range validation, then verify ancestry to reject replacement lineage breaks.
static bool DeleteCanReapply(const IcebergTableMetadata &metadata, int64_t base_snapshot_id, int64_t tip_snapshot_id) {
	if (base_snapshot_id == tip_snapshot_id) {
		return true;
	}
	auto base = metadata.FindSnapshotByIdInternal(base_snapshot_id);
	auto tip = metadata.FindSnapshotByIdInternal(tip_snapshot_id);
	if (!base || !tip) {
		return false;
	}
	if (!base->sequence_number || !tip->sequence_number) {
		throw InvalidConfigurationException("Committed snapshot is missing a sequence number");
	}
	int64_t base_sequence = *base->sequence_number;
	int64_t tip_sequence = *tip->sequence_number;
	for (auto &entry : metadata.snapshots) {
		auto &snapshot = entry.second;
		if (!snapshot.sequence_number) {
			throw InvalidConfigurationException("Committed snapshot is missing a sequence number");
		}
		int64_t sequence = *snapshot.sequence_number;
		if (sequence <= base_sequence || sequence > tip_sequence) {
			continue;
		}
		if (snapshot.operation != IcebergSnapshotOperationType::APPEND) {
			return false;
		}
	}
	// Replacement can publish a newer append with no parent. Sequence order alone
	// does not prove that the tip continues the history the DELETE scanned.
	unordered_set<int64_t> visited;
	auto ancestor = tip;
	while (ancestor->snapshot_id != base_snapshot_id) {
		if (!ancestor->parent_snapshot_id || !visited.insert(ancestor->snapshot_id).second) {
			return false;
		}
		ancestor = metadata.FindSnapshotByIdInternal(*ancestor->parent_snapshot_id);
		if (!ancestor) {
			return false;
		}
	}
	return true;
}

//! Throw if a retried DELETE can't be safely re-applied. No-op on the first
//! attempt (tip == scan) and for non-delete transactions.
static void VerifyDeleteRetryability(const IcebergTable &table_info,
                                     optional_ptr<const IcebergSnapshot> current_snapshot) {
	if (!table_info.transaction_data) {
		return;
	}
	auto &transaction_data = *table_info.transaction_data;
	if (!transaction_data.ContainsDelete()) {
		return;
	}
	//! No base snapshot: the delete targets data created in this transaction, so there is no
	//! committed base to rebase against and nothing to verify.
	if (!transaction_data.base_snapshot_id) {
		return;
	}
	if (!current_snapshot) {
		return;
	}
	auto scan_snapshot_id = *transaction_data.base_snapshot_id;
	auto tip_snapshot_id = current_snapshot->snapshot_id;

	//! Nothing to reconcile if the tip hasn't moved since we scanned (e.g. the first attempt).
	if (scan_snapshot_id == tip_snapshot_id) {
		return;
	}

	//! Re-applying a DELETE over concurrent commits is opt-in: the table must explicitly request
	//! 'snapshot' isolation, and even then only a pure-append history is safe (DeleteCanReapply). Any
	//! other isolation - unset (Iceberg's default is 'serializable') or an explicit 'serializable' - must
	//! abort, since a concurrent append can add rows matching the delete predicate that a silent re-apply
	//! would leave behind.
	auto isolation_level = table_info.GetMetadata().GetTableProperty(WRITE_DELETE_ISOLATION_LEVEL);
	if (StringUtil::CIEquals(isolation_level, "snapshot") &&
	    DeleteCanReapply(table_info.GetMetadata(), scan_snapshot_id, tip_snapshot_id)) {
		return;
	}
	throw TransactionException(
	    "DELETE on \"%s\" conflicts with a concurrent commit (scanned snapshot %s, now at %s); re-run the DELETE. "
	    "Set 'write.delete.isolation-level'='snapshot' to allow re-applying deletes over concurrent appends.",
	    table_info.name, std::to_string(scan_snapshot_id), std::to_string(tip_snapshot_id));
}

static SingleTableStagedCommit StageSingleTableCommit(DatabaseInstance &db, IcebergTable &table_info,
                                                      ClientContext &context) {
	SingleTableStagedCommit info;
	IcebergCommitState commit_state(table_info, context);
	auto &table_change = commit_state.table_change;
	auto &schema = table_info.schema.Cast<IcebergSchemaEntry>();
	table_change.identifier = rest_api_objects::TableIdentifier();
	table_change.identifier->_namespace.value = schema.namespace_items;
	table_change.identifier->name = table_info.name;

	auto &metadata = commit_state.table_info.GetMetadata();
	auto current_snapshot = metadata.GetLatestSnapshot();
	auto &transaction_data = *commit_state.table_info.transaction_data;
	transaction_data.VerifyMergeDeletesComplete();
	// Nessie ignores removal of main. Without a new snapshot, it would retain the old rows under the new schema.
	if (transaction_data.replaces_table && transaction_data.initial_snapshot_id && transaction_data.alters.empty()) {
		auto &properties = table_info.catalog.catalog_properties;
		auto nessie = properties.find("nessie.is-nessie-catalog");
		if (nessie != properties.end() && StringUtil::CIEquals(nessie->second, "true")) {
			throw NotImplementedException(
			    "Nessie cannot commit CREATE OR REPLACE TABLE without a new snapshot because it does not support "
			    "removing the current snapshot. Use CREATE OR REPLACE TABLE AS SELECT (with WHERE false for an "
			    "empty replacement) or insert into the replacement in the same transaction.");
		}
	}
	info.retryable = transaction_data.SupportsAppendRetry();
	info.expiration_retryable = transaction_data.SupportsExpirationRetry();
	info.retry_config = IcebergRetryConfig::FromTableMetadata(metadata);
	if (!transaction_data.alters.empty()) {
		table_info.LoadCredentials(context);
		commit_state.LoadExistingManifests(db, std::move(transaction_data.existing_manifest_list));
	}
	VerifyDeleteRetryability(commit_state.table_info, current_snapshot);

	for (auto &update : transaction_data.updates) {
		update->CreateUpdate(db, context, commit_state);
	}

	CreateTableRequirements(db, context, commit_state, transaction_data, current_snapshot);

	if (!transaction_data.alters.empty()) {
		auto &snapshot = *commit_state.GetLatestSnapshot();
		SetSnapshotRef set_snapshot_ref(snapshot.snapshot_id);
		set_snapshot_ref.CreateUpdate(db, context, commit_state);
	}

	info.created_metadata_files = std::move(commit_state.created_metadata_files);
	info.request = std::move(table_change);
	return info;
}

static MultiTableStagedCommit StageMultiTableCommit(DatabaseInstance &db, IcebergTransactionAlterUpdate &alter_update,
                                                    ClientContext &context) {
	MultiTableStagedCommit info;
	auto &transaction = info.request;
	bool all_retryable = true;
	bool expiration_retryable = false;
	bool saw_table = false;
	for (auto &updated_table : alter_update.updated_tables) {
		auto &table_info = updated_table.second.get();
		if (!table_info.HasTransactionUpdates()) {
			//! No changes to commit
			continue;
		}

		auto table_transaction_info = StageSingleTableCommit(db, table_info, context);
		info.created_metadata_files.insert(info.created_metadata_files.end(),
		                                   table_transaction_info.created_metadata_files.begin(),
		                                   table_transaction_info.created_metadata_files.end());
		info.table_keys.insert(updated_table.first);
		transaction.table_changes.push_back(std::move(table_transaction_info.request));
		//! Tables in one atomic transaction share a single retry loop, so fold their retry policies
		//! into the most lenient one (first table seeds it, the rest are merged in).
		info.retry_config = saw_table ? info.retry_config.MostLenient(table_transaction_info.retry_config)
		                              : table_transaction_info.retry_config;
		saw_table = true;
		all_retryable = all_retryable && table_transaction_info.retryable;
		expiration_retryable = table_transaction_info.expiration_retryable;
	}
	//! A snapshot expiration is planned again on its refreshed table before a retry (RefreshRetryTables); a
	//! commit is retried that way only when the expiration is its single table change.
	const bool single_expiration = transaction.table_changes.size() == 1 && expiration_retryable;
	info.retryable = saw_table && (all_retryable || single_expiration);
	return info;
}

static optional_ptr<IcebergTable> GetSingleUpdatedTable(IcebergTransactionAlterUpdate &alter_update) {
	optional_ptr<IcebergTable> result;
	for (auto &entry : alter_update.updated_tables) {
		auto &table_info = entry.second.get();
		if (!table_info.HasTransactionUpdates()) {
			continue;
		}
		if (result) {
			throw InternalException("Single-table Iceberg commit staged multiple tables");
		}
		result = table_info;
	}
	return result;
}

} // namespace

bool IcebergTransaction::CanUseMultiTableCommit(const IcebergTransactionAlterUpdate &alter_update) const {
	if (!MultiTableCommitAvailable()) {
		return false;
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
	throw TransactionException("Iceberg REST Catalog cannot commit this transaction atomically because it would "
	                           "require multiple table commit requests without atomic multi-table commit support");
}

bool IcebergTransaction::MultiTableCommitAvailable() const {
	return !catalog.attach_options.disable_multi_table_commit &&
	       catalog.supported_urls.count("POST /v1/{prefix}/transactions/commit");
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
	if (request == RequestType::VIEW || !created_views.empty() || !deleted_views.empty()) {
		throw TransactionException("Iceberg REST Catalog cannot commit view changes atomically with other catalog "
		                           "changes. Run each view create or drop in a separate transaction");
	}
	if (request == RequestType::TABLE && HasTableUpdate()) {
		throw TransactionException("Iceberg REST Catalog cannot commit this transaction atomically because it mixes "
		                           "table updates with rename/drop requests");
	}
	throw TransactionException("Iceberg REST Catalog cannot commit this transaction atomically because the namespace "
	                           "operation requires a separate REST request");
}

case_insensitive_map_t<string> &IcebergTransaction::GetSchemaProperties(ClientContext &context,
                                                                        const IcebergSchemaEntry &schema) {
	auto &info = schema_properties[schema.namespace_items];
	if (!info.properties_loaded) {
		auto result = IRCAPI::GetNamespace(context, catalog, schema);
		if (result.error_) {
			throw HTTPException(
			    StringUtil::Format("GetNamespace endpoint returned response code %s with message \"%s\"",
			                       EnumUtil::ToString(result.status_), result.error_->_error.message));
		}
		if (auto &properties = result.result_->properties) {
			info.properties = *properties;
		}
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
	if (!catalog.attach_options.remove_files_on_delete || paths.empty()) {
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
		if (!catalog.attach_options.remove_files_on_delete) {
			DUCKDB_LOG(context, IcebergLogType,
			           "Iceberg Snapshot Expiration, kept the files of %llu expired snapshot(s) of table \"%s\": "
			           "remove_files_on_delete is off",
			           static_cast<uint64_t>(transaction_data.expired_snapshots.size()), table.name);
			continue;
		}
		try {
			//! The committed metadata decides what is still reachable; the reads use this table's credentials.
			table.GetLatestSchema()->Cast<IcebergTableSchemaVersion>().PrepareIcebergScanFromEntry(context);
			auto get_table_result = IRCAPI::GetTable(context, catalog, table.schema, table.name);
			if (get_table_result.error_) {
				throw HTTPException(StringUtil::Format(
				    "GetTableInformation endpoint returned response code %s with message \"%s\"",
				    EnumUtil::ToString(get_table_result.status_), get_table_result.error_->_error.message));
			}
			auto after = get_table_result.result_->GetMetadata(context, table, false);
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
                                            const unordered_set<string> &table_keys, ClientContext &context) {
	for (const auto &table_key : table_keys) {
		auto it = alter_update.updated_tables.find(table_key);
		if (it == alter_update.updated_tables.end()) {
			continue;
		}
		auto &table_info = it->second.get();
		if (!table_info.transaction_data) {
			continue;
		}
		if (!table_info.transaction_data->RetryStateMatches(table_info)) {
			throw TransactionException("Table %s changed incompatibly while retrying commit", table_key);
		}
		table_info.RefreshFromCatalog(context);
		if (!table_info.transaction_data->RetryStateMatches(table_info)) {
			throw TransactionException("Table %s changed incompatibly while retrying commit", table_key);
		}
		table_info.transaction_data->ReplanExpiration(context, table_info);
	}
}

static bool CommitIsRetryable(bool retryable, idx_t max_retries, const CommitResult &result, idx_t attempt) {
	if (attempt >= max_retries) {
		//! We've reached the max amount of retries
		return false;
	}
	if (!retryable) {
		//! The operation isn't retryable in general
		return false;
	}
	if (!result.IsConflict()) {
		//! Only conflicts (409) are retryable
		return false;
	}
	return true;
}

// 4xx = definitive rejection (commit did not land) -> delete the orphan. 5xx / no HTTP status
// (connection error/timeout) = outcome unknown (may have landed) -> keep files. Status is in
// extra_info (HTTPException) or the message "status code (<status>)" (fallback).
static bool CommitStateUnknown(const ErrorData &error) {
	auto &extra = error.ExtraInfo();
	auto it = extra.find("status_code");
	if (it != extra.end()) {
		return it->second.empty() || it->second[0] != '4';
	}
	auto &msg = error.RawMessage();
	auto pos = msg.find("status code (");
	if (pos != string::npos) {
		auto digit = msg.find_first_of("0123456789", pos);
		if (digit != string::npos) {
			return msg[digit] != '4';
		}
	}
	return true;
}

void IcebergTransaction::Commit() {
	auto requests = CatalogRequestCount();
	if (requests == 0) {
		return;
	}
	if (requests > 1) {
		// Staging checks enforce this invariant. Fail closed before publishing if a write path missed a check.
		Rollback();
		throw TransactionException("Iceberg REST Catalog cannot commit this transaction atomically because it has "
		                           "multiple pending catalog write requests");
	}

	Connection temp_con(db);
	temp_con.BeginTransaction();
	auto &temp_con_context = temp_con.context;

	// Copy user settings from the original context so that e.g. s3_access_key_id are available
	if (!this->context.expired()) {
		temp_con_context->config = this->context.lock()->config;
	}

	try {
		DoSchemaCreates(*temp_con_context);
		DoSchemaPropertyUpdates(*temp_con_context);
		std::visit(
		    [&](auto &update) {
			    using T = std::decay_t<decltype(update)>;
			    if constexpr (std::is_same_v<T, std::monostate>) {
				    return;
			    } else if constexpr (std::is_same_v<T, IcebergTransactionAlterUpdate>) {
				    DoTableUpdates(update, *temp_con_context);
			    } else if constexpr (std::is_same_v<T, IcebergTransactionDeleteUpdate>) {
				    DoTableDeletes(update, *temp_con_context);
			    } else if constexpr (std::is_same_v<T, IcebergTransactionRenameUpdate>) {
				    DoTableRename(update, *temp_con_context);
			    }
		    },
		    transaction_update);
		DoViewDeletes(*temp_con_context);
		DoViewCreates(*temp_con_context);
		DoSchemaDeletes(*temp_con_context);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		commit_state_unknown = CommitStateUnknown(error);
		CleanupFiles();
		DropCreatedTables();
		temp_con.Rollback();
		EvictCachedTables();
		error.Throw("Failed to commit Iceberg transaction: ");
	}

	temp_con.Rollback();
}

void IcebergTransaction::DoTableUpdates(IcebergTransactionAlterUpdate &alter_update, ClientContext &context) {
	if (!alter_update.HasUpdates()) {
		return;
	}
	if (CanUseMultiTableCommit(alter_update)) {
		DoMultiTableCommitUpdates(alter_update, context);
	} else {
		DoSingleTableCommitUpdates(alter_update, context);
	}
	CleanupExpiredSnapshotFiles(alter_update, context);

	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	if (ic_catalog.attach_options.max_table_staleness_micros.IsValid()) {
		for (auto &entry : alter_update.updated_tables) {
			ic_catalog.table_request_cache.EvictIfCurrent(entry.second.get());
		}
	}
}

void IcebergTransaction::DoTableRename(IcebergTransactionRenameUpdate &rename_update, ClientContext &context) {
	auto &original_table = rename_update.table.get();
	auto &schema = original_table.schema;
	auto &table_name = original_table.name;
	auto new_name = rename_update.new_name;
	auto &new_table = rename_update.new_table.get();

	rest_api_objects::RenameTableRequest request;
	request.source._namespace.value = schema.namespace_items;
	request.source.name = table_name;
	request.destination._namespace.value = schema.namespace_items;
	request.destination.name = new_name;
	auto transaction_json = RESTObjectToJSONString(request);
	IRCAPI::CommitTableRename(context, catalog, transaction_json);

	if (catalog.attach_options.max_table_staleness_micros.IsValid()) {
		//! The shared cache must only change once the catalog rename is durable.
		catalog.table_request_cache.EvictIfCurrent(original_table);
		catalog.table_request_cache.EvictIfCurrent(new_table);
	}

	schema.tables.RenameEntry(table_name, new_name, std::move(new_table));
}

void IcebergTransaction::DoMultiTableCommitUpdates(IcebergTransactionAlterUpdate &alter_update,
                                                   ClientContext &context) {
	//! The retry policy is the tables' folded (most-lenient) config, produced by StageMultiTableCommit.
	//! It is stable across attempts (same tables), so the backoff state is created once, lazily, from
	//! the first staged request and reused for every retry.
	std::optional<IcebergRetryBackoff> backoff;
	for (idx_t attempt = 0;; attempt++) {
		auto transaction_info = StageMultiTableCommit(db, alter_update, context);
		if (transaction_info.request.table_changes.empty()) {
			alter_update.updated_tables.clear();
			return;
		}
		if (!backoff) {
			backoff.emplace(transaction_info.retry_config);
		}

		auto transaction_json = RESTObjectToJSONString(transaction_info.request);
		auto result = IRCAPI::CommitMultiTableUpdate(context, catalog, transaction_json);
		if (result.Success()) {
			return;
		}
		if (!CommitIsRetryable(transaction_info.retryable, transaction_info.retry_config.num_retries, result,
		                       attempt)) {
			result.Throw(catalog.GetBaseUrl().GetURLEncoded());
		}
		CleanupMetadataFiles(context, transaction_info.created_metadata_files);
		RefreshRetryTables(alter_update, transaction_info.table_keys, context);
		//! Back off before the next attempt to de-synchronize concurrent writers; stop if the
		//! cumulative retry budget (commit.retry.total-timeout-ms) would be exceeded.
		if (!backoff->WaitBeforeRetry(attempt)) {
			result.Throw(catalog.GetBaseUrl().GetURLEncoded());
		}
	}
}

void IcebergTransaction::DoSingleTableCommitUpdates(IcebergTransactionAlterUpdate &alter_update,
                                                    ClientContext &context) {
	D_ASSERT(catalog.supported_urls.count("POST /v1/{prefix}/namespaces/{namespace}/tables/{table}"));
	auto table_info = GetSingleUpdatedTable(alter_update);
	if (!table_info) {
		return;
	}
	auto table_key = table_info->GetTableKey();
	//! Backoff state is created once (lazily, from the first staged commit's config) and reused
	//! across retries for this single atomic request.
	std::optional<IcebergRetryBackoff> backoff;
	for (idx_t attempt = 0;; attempt++) {
		auto table_transaction_info = StageSingleTableCommit(db, *table_info, context);
		if (!backoff) {
			backoff.emplace(table_transaction_info.retry_config);
		}
		auto &table_change = table_transaction_info.request;
		D_ASSERT(table_change.identifier);
		auto &identifier = *table_change.identifier;
		auto transaction_json = ConstructTableUpdateJSON(table_change);
		auto result =
		    IRCAPI::CommitTableUpdate(context, catalog, identifier._namespace.value, identifier.name, transaction_json);
		if (result.Success()) {
			return;
		}

		const bool retryable = table_transaction_info.retryable || table_transaction_info.expiration_retryable;
		if (!CommitIsRetryable(retryable, table_transaction_info.retry_config.num_retries, result, attempt)) {
			result.Throw(catalog.GetBaseUrl().GetURLEncoded());
		}
		CleanupMetadataFiles(context, table_transaction_info.created_metadata_files);
		unordered_set<string> retry_tables;
		retry_tables.insert(table_key);
		RefreshRetryTables(alter_update, retry_tables, context);
		//! Back off before the next attempt; stop if the retry budget would be exceeded.
		if (!backoff->WaitBeforeRetry(attempt)) {
			result.Throw(catalog.GetBaseUrl().GetURLEncoded());
		}
	}
}

void IcebergTransaction::DoTableDeletes(IcebergTransactionDeleteUpdate &delete_update, ClientContext &context) {
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	auto &table = delete_update.deleted_table.get();
	auto &table_name = table.name;
	IRCAPI::CommitTableDelete(context, catalog, table.schema.namespace_items, table_name);
	// remove the load table result
	ic_catalog.table_request_cache.EvictIfCurrent(table);
	// remove the table entry from the catalog
	DropInfo drop_info;
	drop_info.type = CatalogType::TABLE_ENTRY;
	drop_info.GetQualifiedNameMutable() = Identifier(table_name);
	drop_info.if_not_found = OnEntryNotFound::RETURN_NULL;
	table.schema.DropEntry(context, drop_info, true);
}

void IcebergTransaction::DoSchemaCreates(ClientContext &context) {
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	for (auto &created_schema : created_schemas) {
		auto &schema_name = created_schema.first;
		auto namespace_identifiers = IRCAPI::ParseSchemaName(schema_name);

		rest_api_objects::CreateNamespaceRequest request;
		request._namespace.value = namespace_identifiers;
		request.properties = case_insensitive_map_t<string>();
		auto create_body = RESTObjectToJSONString(request);

		if (!IRCAPI::CommitNamespaceCreate(context, ic_catalog, schema_name, create_body)) {
			created_schemas.OnNamespaceExists(schema_name);
		}
		ic_catalog.GetSchemas().AddEntry(schema_name, created_schema.second.entry);
	}
}

void IcebergTransaction::DoSchemaDeletes(ClientContext &context) {
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	for (auto &schema_name : deleted_schemas) {
		auto namespace_identifier = IRCAPI::ParseSchemaName(schema_name);
		IRCAPI::CommitNamespaceDrop(context, ic_catalog, namespace_identifier);
		ic_catalog.GetSchemas().RemoveEntry(schema_name, true);
	}
	deleted_schemas.clear();
}

void IcebergTransaction::DoSchemaPropertyUpdates(ClientContext &context) {
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	for (auto &properties_update : this->schema_property_updates) {
		auto &namespace_identifiers = properties_update.first;
		auto &schema_property_updates = properties_update.second;
		rest_api_objects::UpdateNamespacePropertiesRequest request;
		request.removals = vector<string>();
		request.removals->assign(schema_property_updates.removals.begin(), schema_property_updates.removals.end());
		request.updates = schema_property_updates.updates;
		auto create_body = RESTObjectToJSONString(request);

		IRCAPI::CommitNamespacePropertiesUpdate(context, ic_catalog, create_body, namespace_identifiers);
	}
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

void IcebergTransaction::DoViewCreates(ClientContext &context) {
	if (created_views.empty()) {
		return;
	}
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	for (auto &view_entry : created_views) {
		auto &view_info = view_entry.second;
		auto &view_name = view_info->GetViewName().GetIdentifierName();
		// Look up the schema entry from the catalog by name
		auto &schema_entry =
		    ic_catalog.schemas
		        .GetEntry(context, IcebergCatalog::GetNamespaceKey(view_info->GetQualifiedName().SchemaPath()),
		                  OnEntryNotFound::THROW_EXCEPTION)
		        ->Cast<IcebergSchemaEntry>();

		// query may have been moved by ViewCatalogEntry::Initialize(), so use sql field or reconstruct
		string view_sql;
		if (!view_info->sql.empty()) {
			view_sql = view_info->sql;
		} else if (view_info->query) {
			view_sql = view_info->query->ToString();
		} else {
			throw InternalException("Cannot commit view '%s': no SQL representation available", view_name);
		}

		// Build the CreateViewRequest JSON body
		JSONWriter writer;
		auto root_object = writer.CreateObject();
		writer.SetRoot(root_object);

		// name
		root_object.AddString("name", view_name.c_str());

		// schema — the view's output column types
		auto schema_obj = writer.CreateObject();
		root_object.Add("schema", schema_obj);
		schema_obj.AddString("type", "struct");
		schema_obj.Add("schema-id", writer.CreateSignedInteger(0));
		auto fields_arr = writer.CreateArray();
		schema_obj.Add("fields", fields_arr);
		idx_t next_field_id = 1;
		auto column_names = view_info->names;
		for (idx_t i = 0; i < view_info->aliases.size(); i++) {
			if (!view_info->aliases[i].empty()) {
				column_names[i] = view_info->aliases[i];
			}
		}
		// Iceberg schemas require unique field names, just like a bound DuckDB view.
		QueryResult::DeduplicateColumns(column_names);
		for (idx_t i = 0; i < view_info->types.size(); i++) {
			auto &col_name = column_names[i];
			auto field = IcebergTypeHelper::CreateIcebergRestType(
			    col_name.GetIdentifierName(), view_info->types[i], false, "", Value(),
			    [&next_field_id]() { return next_field_id++; }, 2);
			fields_arr.Append(field.ToJSON(writer));
		}
		auto identifier_field_ids = writer.CreateArray();
		schema_obj.Add("identifier-field-ids", identifier_field_ids);
		(void)identifier_field_ids;

		// view-version
		auto version_obj = writer.CreateObject();
		root_object.Add("view-version", version_obj);
		version_obj.Add("version-id", writer.CreateSignedInteger(1));
		version_obj.Add("timestamp-ms",
		                writer.CreateUnsignedInteger(Timestamp::GetEpochMs(Timestamp::GetCurrentTimestamp())));
		version_obj.Add("schema-id", writer.CreateSignedInteger(0));

		// summary
		auto summary_obj = writer.CreateObject();
		version_obj.Add("summary", summary_obj);
		summary_obj.AddString("engine-name", "DuckDB");

		// default-namespace
		auto ns_arr = writer.CreateArray();
		version_obj.Add("default-namespace", ns_arr);
		for (auto &ns_item : schema_entry.namespace_items) {
			ns_arr.AppendString(ns_item);
		}

		// Omit default-catalog: unqualified references belong to this REST catalog,
		// even when another session attaches it using a different local name.

		// representations
		auto repr_arr = writer.CreateArray();
		version_obj.Add("representations", repr_arr);
		auto repr_obj = writer.CreateObject();
		repr_arr.Append(repr_obj);
		repr_obj.AddString("type", IcebergConstants::ViewSQLRepresentationType);
		repr_obj.AddString("sql", view_sql.c_str());
		repr_obj.AddString("dialect", IcebergConstants::ViewDuckDBDialect);

		// properties (empty)
		root_object.Add("properties", writer.CreateObject());

		auto json_body = writer.ToString();
		IRCAPI::CommitNewView(context, catalog, schema_entry, json_body);
	}
	created_views.clear();
}

void IcebergTransaction::DoViewDeletes(ClientContext &context) {
	for (auto &deleted_view : deleted_views) {
		auto &info = deleted_view.second;
		IRCAPI::CommitViewDelete(context, catalog, info.namespace_items, info.view_name);
	}
	deleted_views.clear();
}

void IcebergTransaction::InvalidateViewEntry(const string &view_key) {
	auto entry = views.find(view_key);
	if (entry != views.end()) {
		retired_views.push_back(std::move(entry->second));
		views.erase(entry);
	}
}

void IcebergTransaction::CleanupFiles() {
	// remove any files that were written
	if (!catalog.attach_options.remove_files_on_delete) {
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
	if (!catalog.attach_options.max_table_staleness_micros.IsValid()) {
		return;
	}
	std::visit(
	    [&](auto &update) {
		    using T = std::decay_t<decltype(update)>;
		    if constexpr (std::is_same_v<T, IcebergTransactionAlterUpdate>) {
			    for (auto &up_table : update.updated_tables) {
				    catalog.table_request_cache.EvictIfCurrent(up_table.second.get());
			    }
		    } else if constexpr (std::is_same_v<T, IcebergTransactionDeleteUpdate>) {
			    catalog.table_request_cache.EvictIfCurrent(update.deleted_table.get());
		    }
	    },
	    transaction_update);
}

void IcebergTransaction::TableCreatedInCatalog(const string &table_key, const vector<string> &namespace_items,
                                               const string &name, shared_ptr<const IcebergLoadTableResponse> created) {
	created_tables.push_back({table_key, namespace_items, name, std::move(created)});
}

//! Whether the catalog still holds the table version that the create request returned.
static bool IsCreatedVersion(const rest_api_objects::LoadTableResult &current,
                             const rest_api_objects::LoadTableResult &created) {
	if (!current.metadata_location || !created.metadata_location) {
		//! Without a metadata location, a commit by another transaction cannot be ruled out.
		return false;
	}
	if (*current.metadata_location != *created.metadata_location) {
		return false;
	}
	return current.metadata.table_uuid == created.metadata.table_uuid;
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
	for (auto &table : created_tables) {
		auto state = GetLatestTableState(table.table_key);
		if (state && state->IsAlive()) {
			catalog.table_request_cache.EvictIfCurrent(state->GetInfo());
		}
		auto table_name = IcebergLogType::Redact(temp_context, table.table_key);
		try {
			//! The table has been visible to other transactions since it was created, so it is dropped only while
			//! the catalog still holds the version that the create request returned.
			auto current = IcebergLoadTableRequest(table.namespace_items, table.name).Execute(temp_context, catalog);
			if (current.error_) {
				DUCKDB_LOG(temp_context, IcebergLogType,
				           "Iceberg Transaction Cleanup, did not drop table '%s': loading it returned %s", table_name,
				           EnumUtil::ToString(current.status_));
				continue;
			}
			if (!IsCreatedVersion(current.result_->result, table.created->result)) {
				DUCKDB_LOG(temp_context, IcebergLogType,
				           "Iceberg Transaction Cleanup, did not drop table '%s': the catalog does not report the "
				           "version this transaction created",
				           table_name);
				continue;
			}
			IRCAPI::CommitTableDelete(temp_context, catalog, table.namespace_items, table.name);
			DUCKDB_LOG(temp_context, IcebergLogType, "Iceberg Transaction Cleanup, dropped table '%s'", table_name);
		} catch (std::exception &ex) {
			DUCKDB_LOG(temp_context, IcebergLogType, "Iceberg Transaction Cleanup, failed to drop table '%s': %s",
			           table_name, ex.what());
		}
	}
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

bool IcebergTransaction::StartedBefore(timestamp_ms_t timestamp_ms) const {
	auto ctx = context.lock();
	auto transaction_start_ms = IcebergUtils::GetTransactionStartTimeMS(*ctx);
	return transaction_start_ms < timestamp_ms;
}

optional_ptr<IcebergTransactionTableState> IcebergTransaction::GetLatestTableState(const string &table_key) {
	auto it = current_table_data.find(table_key);
	if (it == current_table_data.end()) {
		return nullptr;
	}
	return it->second;
}

IcebergTransactionTableState &IcebergTransaction::SetLatestTableState(const string &table_key,
                                                                      IcebergTableStatus status) {
	auto it = current_table_data.find(table_key);
	if (it == current_table_data.end()) {
		it = current_table_data.emplace(table_key, IcebergTransactionTableState()).first;
	}
	it->second.SetStatus(status);
	return it->second;
}

IcebergTransactionTableState &IcebergTransaction::SetCatalogTableState(shared_ptr<IcebergTable> table) {
	auto table_key = table->GetTableKey();
	auto result = current_table_data.emplace(table_key, IcebergTransactionTableState(std::move(table)));
	return result.first->second;
}

IcebergTransactionTableState &
IcebergTransaction::SetTransactionTableState(const string &table_key, IcebergTable &&table, IcebergTableStatus status) {
	auto it = current_table_data.find(table_key);
	if (it == current_table_data.end()) {
		it = current_table_data.emplace(table_key, IcebergTransactionTableState(std::move(table))).first;
	} else {
		if (!it->second.IsMissing()) {
			throw InternalException("Transaction state already exists for table '%s'", table_key);
		}
		it->second = IcebergTransactionTableState(std::move(table));
	}
	it->second.SetStatus(status);
	return it->second;
}

IcebergTransactionTableState &IcebergTransaction::GetOrCreateTransactionTableState(const IcebergTable &table) {
	auto table_key = table.GetTableKey();
	auto state = GetLatestTableState(table_key);
	if (state) {
		return *state;
	}
	auto copy = table.Copy(*this);
	return SetTransactionTableState(table_key, std::move(copy), IcebergTableStatus::ALIVE);
}

IcebergTransactionAlterUpdate &IcebergTransaction::GetOrCreateAlter() {
	if (auto alter_update = GetAlterUpdate()) {
		return *alter_update;
	}
	VerifyCanAddRequest(RequestType::TABLE);
	return transaction_update.emplace<IcebergTransactionAlterUpdate>(*this);
}

IcebergTable &IcebergTransaction::DeleteTable(IcebergTable &table) {
	VerifyCanAddRequest(RequestType::TABLE);
	auto table_key = table.GetTableKey();
	auto state = GetLatestTableState(table_key);

	if (!state) {
		state = GetOrCreateTransactionTableState(table);
	}
	auto &deleted_table = state->GetOrCreateTransactionInfo(*this);
	state->SetStatus(IcebergTableStatus::DROPPED);
	transaction_update.emplace<IcebergTransactionDeleteUpdate>(*this, deleted_table);
	return state->GetInfo();
}

IcebergTable &IcebergTransaction::RenameTable(IcebergTable &table, const string &new_name) {
	VerifyCanAddRequest(RequestType::TABLE);
	auto table_key = table.GetTableKey();
	auto state = GetLatestTableState(table_key);

	if (!state) {
		state = GetOrCreateTransactionTableState(table);
	}
	state->SetStatus(IcebergTableStatus::RENAMED);
	auto &source_table = state->GetInfo();
	auto new_table = source_table.Copy();
	new_table.name = new_name;
	auto new_table_key = new_table.GetTableKey();
	auto &new_state = SetTransactionTableState(new_table_key, std::move(new_table), IcebergTableStatus::ALIVE);

	//! Create the rename update, creating the new IcebergTable in the process
	transaction_update.emplace<IcebergTransactionRenameUpdate>(*this, source_table, new_state.GetInfo(), new_name);
	return state->GetInfo();
}

void ApplyTableUpdate(unique_lock<mutex> &table_update_guard, IcebergTable &table_info,
                      IcebergTransaction &iceberg_transaction, const std::function<void(IcebergTable &)> &callback) {
	D_ASSERT(table_update_guard.owns_lock() && table_update_guard.mutex() == &iceberg_transaction.table_update_lock);
	auto &alter = iceberg_transaction.GetOrCreateAlter();
	auto &updated_table = alter.GetOrInitializeTable(table_info);
	callback(updated_table);
}

void ApplyTableUpdate(IcebergTable &table_info, IcebergTransaction &iceberg_transaction,
                      const std::function<void(IcebergTable &)> &callback) {
	//! Several operators or table functions of one statement can change tables of this transaction concurrently
	unique_lock<mutex> guard(iceberg_transaction.table_update_lock);
	ApplyTableUpdate(guard, table_info, iceberg_transaction, callback);
}

} // namespace duckdb
