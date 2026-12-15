#include "catalog/rest/transaction/iceberg_transaction_data.hpp"

#include "catalog/rest/transaction/iceberg_transaction.hpp"

#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/types/uuid.hpp"

#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/manifest/iceberg_manifest.hpp"
#include "core/metadata/snapshot/iceberg_snapshot.hpp"
#include "catalog/rest/iceberg_table_set.hpp"
#include "catalog/rest/api/table_update.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "planning/metadata_io/avro/avro_scan.hpp"
#include "planning/metadata_io/manifest/iceberg_manifest_reader.hpp"
#include "planning/metadata_io/manifest_list/iceberg_manifest_list_reader.hpp"
#include "execution/operator/iceberg_merge_delete_collector.hpp"
#include "common/iceberg_constants.hpp"

namespace duckdb {

static bool HasTableUpdate(const vector<unique_ptr<IcebergTableUpdate>> &updates, IcebergTableUpdateType type) {
	for (const auto &update : updates) {
		if (update->type == type) {
			return true;
		}
	}
	return false;
}

static void VerifyNoSnapshotExpiration(const vector<unique_ptr<IcebergTableUpdate>> &updates, const char *operation) {
	if (HasTableUpdate(updates, IcebergTableUpdateType::REMOVE_SNAPSHOTS)) {
		throw TransactionException("%s cannot be combined with snapshot expiration in the same transaction", operation);
	}
}

static void LoadMissingManifestCounts(ClientContext &context, const IcebergTableMetadata &metadata,
                                      const IcebergSnapshotScanInfo &snapshot_info,
                                      IcebergManifestListEntry &manifest_list_entry) {
	auto &counts = manifest_list_entry.GetFile().counts;
	if (counts && counts->Complete()) {
		return;
	}
	vector<IcebergManifestListEntry> manifest_files;
	manifest_files.push_back(manifest_list_entry);
	manifest_files[0].ResetManifestEntries();

	IcebergOptions options;
	auto &fs = FileSystem::GetFileSystem(context);
	auto scan = AvroScan::ScanManifest(snapshot_info, manifest_files, options, fs, "", metadata, context);
	auto reader = make_uniq<manifest_file::ManifestReader>(*scan);
	while (!reader->Finished()) {
		reader->Read();
	}
	scan->Complete();

	manifest_list_entry = std::move(manifest_files[0]);
	manifest_list_entry.GetManifest().SetCountsFromEntries(manifest_list_entry.GetManifestEntries());
}

static optional<int64_t> LoadExistingManifestList(ClientContext &context, const IcebergTableMetadata &metadata,
                                                  vector<IcebergManifestListEntry> &existing_manifest_list,
                                                  optional_ptr<const vector<IcebergManifestListEntry>> manifest_list) {
	existing_manifest_list.clear();

	auto current_snapshot = metadata.GetLatestSnapshot();
	if (!current_snapshot) {
		return {};
	}
	optional<int64_t> base_snapshot_id = current_snapshot->snapshot_id;
	if (current_snapshot->root_manifest) {
		return base_snapshot_id;
	}

	IcebergSnapshotScanInfo snapshot_info;
	snapshot_info.snapshot = current_snapshot;
	snapshot_info.schema_id = metadata.GetCurrentSchemaId();

	if (manifest_list) {
		existing_manifest_list = *manifest_list;
	} else {
		IcebergManifestList::LoadManifestFiles(snapshot_info, metadata, context, existing_manifest_list);
	}
	for (auto &manifest_list_entry : existing_manifest_list) {
		LoadMissingManifestCounts(context, metadata, snapshot_info, manifest_list_entry);
	}

	if (metadata.iceberg_version < 3) {
		return base_snapshot_id;
	}

	//! Validate committed identities without assigning provisional IDs to upgraded manifests.
	for (auto &manifest_list_entry : existing_manifest_list) {
		auto &manifest_file = manifest_list_entry.GetManifest();
		if (manifest_file.content != IcebergManifestContentType::DATA) {
			continue;
		}
		if (!manifest_file.first_row_id && current_snapshot->first_row_id) {
			throw InvalidConfigurationException(
			    "Table is corrupted, snapshot has 'first-row-id' but not all 'manifest_file' "
			    "entries have a 'first_row_id'");
		}
	}
	return base_snapshot_id;
}

IcebergTransactionData::IcebergTransactionData(IcebergTransaction &transaction, const IcebergTable &table_info)
    : transaction(transaction), table_info(table_info) {
	initial_table_uuid = table_info.GetMetadata().table_uuid;
	initial_format_version = table_info.GetMetadata().iceberg_version;
	initial_schema_id = table_info.GetMetadata().GetCurrentSchemaId();
	initial_snapshot_id = table_info.GetMetadata().current_snapshot_id;
	initial_last_column_id = table_info.GetMetadata().last_column_id;
	if (table_info.GetMetadata().HasLastPartitionId()) {
		initial_last_partition_field_id = table_info.GetMetadata().GetLastPartitionFieldId();
	} else {
		//! V1 can omit last-partition-id. Infer it from all specs before this transaction adds any fields.
		initial_last_partition_field_id = NumericCast<int32_t>(table_info.GetNextPartitionFieldId() - 1);
	}
	initial_default_spec_id = table_info.GetMetadata().default_spec_id;
	if (table_info.GetMetadata().HasSortOrder()) {
		initial_default_sort_order_id = table_info.GetMetadata().default_sort_order_id;
	}
}

int64_t IcebergTransactionData::GetCommitRetryCount() const {
	static constexpr const int64_t DEFAULT_RETRY_COUNT = 4;
	auto it = table_info.GetMetadata().table_properties.find("commit.retry.num-retries");
	if (it == table_info.GetMetadata().table_properties.end()) {
		return DEFAULT_RETRY_COUNT;
	}
	int64_t result;
	try {
		size_t processed = 0;
		result = std::stoll(it->second, &processed);
		if (processed != it->second.size()) {
			throw InvalidInputException(
			    "Invalid value '%s' for table property 'commit.retry.num-retries': expected an integer", it->second);
		}
	} catch (std::exception &) {
		throw InvalidInputException(
		    "Invalid value '%s' for table property 'commit.retry.num-retries': expected an integer", it->second);
	}
	if (result < 0) {
		throw InvalidInputException(
		    "Invalid value '%s' for table property 'commit.retry.num-retries': expected a non-negative integer",
		    it->second);
	}
	return result;
}

bool IcebergTransactionData::HasUpdate(IcebergTableUpdateType type) const {
	return HasTableUpdate(updates, type);
}

bool IcebergTransactionData::ContainsDelete() const {
	for (auto &update : updates) {
		if (update->type != IcebergTableUpdateType::ADD_SNAPSHOT) {
			continue;
		}
		if (update->Cast<IcebergAddSnapshot>().GetOperation() == IcebergSnapshotOperationType::DELETE) {
			return true;
		}
	}
	return false;
}

void IcebergTransactionData::VerifySnapshotExpirationAllowed() const {
	//! These updates are not all materialized in the metadata used by the expiration planner.
	if (HasTableUpdate(updates, IcebergTableUpdateType::ADD_SNAPSHOT)) {
		throw TransactionException("Snapshot expiration cannot follow data changes in the same transaction");
	}
	if (HasTableUpdate(updates, IcebergTableUpdateType::SET_SNAPSHOT_REF) || changes_refs) {
		throw TransactionException("Snapshot expiration cannot be combined with snapshot rollback or branch and tag "
		                           "changes in the same transaction");
	}
	if (HasTableUpdate(updates, IcebergTableUpdateType::SET_PROPERTIES) ||
	    HasTableUpdate(updates, IcebergTableUpdateType::REMOVE_PROPERTIES)) {
		throw TransactionException("Snapshot expiration cannot follow table property changes in the same transaction");
	}
}

bool IcebergTransactionData::IsFileInvalidated(const IcebergFileIdentity &file) const {
	lock_guard<mutex> guard(lock);
	return manifest_deletes.IsInvalidated(file);
}

bool IcebergTransactionData::HasInvalidatedFiles() const {
	lock_guard<mutex> guard(lock);
	return !manifest_deletes.IsEmpty();
}

shared_ptr<IcebergMergeDeleteCollector> IcebergTransactionData::GetMergeDeleteCollector(ClientContext &context,
                                                                                        idx_t action_count) {
	lock_guard<mutex> guard(lock);
	auto query_id = context.transaction.GetActiveQuery();
	if (!merge_delete_query_id || *merge_delete_query_id != query_id) {
		VerifyMergeDeletesComplete();
		merge_delete_collector = make_shared_ptr<IcebergMergeDeleteCollector>(action_count);
		merge_delete_query_id = query_id;
	} else if (merge_delete_collector->ActionCount() != action_count) {
		throw InternalException("MERGE delete actions disagree on their participant count");
	}
	return merge_delete_collector;
}

void IcebergTransactionData::VerifyMergeDeletesComplete() const {
	if (merge_delete_collector && !merge_delete_collector->IsComplete()) {
		throw InternalException("MERGE delete actions have not all completed");
	}
}

bool IcebergTransactionData::SupportsAppendRetry() const {
	if (!requirements.empty()) {
		return false;
	}
	//! A retry reloads the table, which points it at main again
	if (write_branch != IcebergConstants::MainBranch) {
		return false;
	}
	//! A MERGE that only inserts commits a plain append, but its WHEN NOT MATCHED rows were chosen against the
	//! snapshot it read. Re-applying them on top of a concurrent commit could insert rows that now match.
	if (contains_merge) {
		return false;
	}
	//! Likewise the files an INSERT OVERWRITE replaced, also when it only removes them (a DELETE snapshot).
	if (contains_overwrite) {
		return false;
	}
	if (updates.empty()) {
		return false;
	}
	for (auto &update : updates) {
		if (!update->IsRetryable()) {
			return false;
		}
	}
	return true;
}

bool IcebergTransactionData::RetryStateMatches(const IcebergTable &table) const {
	if (table.GetMetadata().table_uuid != initial_table_uuid) {
		return false;
	}
	if (table.GetMetadata().GetCurrentSchemaId() != initial_schema_id) {
		return false;
	}
	if (table.GetMetadata().default_spec_id != initial_default_spec_id) {
		return false;
	}
	if (table.GetMetadata().HasSortOrder() != initial_default_sort_order_id.IsValid()) {
		return false;
	}
	if (table.GetMetadata().HasSortOrder() &&
	    table.GetMetadata().default_sort_order_id.GetIndex() != initial_default_sort_order_id.GetIndex()) {
		return false;
	}
	return true;
}

void IcebergTransactionData::CacheExistingManifestList(
    ClientContext &context, lock_guard<mutex> &guard, const IcebergTableMetadata &metadata,
    optional_ptr<const vector<IcebergManifestListEntry>> manifest_list) {
	if (!alters.empty()) {
		return;
	}
	base_snapshot_id = LoadExistingManifestList(context, metadata, existing_manifest_list, manifest_list);
	scan_sequence_number = IcebergSnapshot::NextSequenceNumber(metadata.last_sequence_number);
}

void IcebergTransactionData::AddSnapshot(ClientContext &context, IcebergSnapshotOperationType operation,
                                         vector<IcebergManifestEntry> &&data_files,
                                         IcebergManifestDeletes &&altered_manifests, bool merge_action) {
	//! Serialize snapshot operations so transaction scans retain their insertion order.
	lock_guard<mutex> guard(lock);
	VerifyNoSnapshotExpiration(updates, "Data changes");

	auto &table_metadata = table_info.GetMetadata();
	CacheExistingManifestList(context, guard, table_metadata);

	IcebergManifestContentType manifest_content_type;
	switch (operation) {
	case IcebergSnapshotOperationType::APPEND:
	case IcebergSnapshotOperationType::REPLACE:
	case IcebergSnapshotOperationType::OVERWRITE:
		//! This helper currently writes DATA manifest entries; REPLACE itself is not limited to data files.
		manifest_content_type = IcebergManifestContentType::DATA;
		break;
	default:
		throw NotImplementedException("Snapshot operation type %d does not write data manifests",
		                              static_cast<uint8_t>(operation));
	};

	auto manifest_metadata = IcebergManifestMetadata::FromTableMetadata(table_metadata, manifest_content_type);
	auto add_snapshot = make_uniq<IcebergAddSnapshot>(table_info, operation);
	//! A REPLACE may only remove fully deleted input files, without adding any data files.
	if (!data_files.empty()) {
		add_snapshot->AddPendingManifest(IcebergPendingManifest(manifest_metadata, std::move(data_files)));
	}
	// make sure we are still inserting into the current schema
	if (table_metadata.current_snapshot_id) {
		TableAddAssertCurrentSchemaId();
	}
	AddSnapshotUpdate(context, std::move(add_snapshot), std::move(altered_manifests), merge_action);
}

void IcebergTransactionData::AddPendingDeleteManifests(IcebergAddSnapshot &add_snapshot,
                                                       partitioned_manifest_entry_map_t &&delete_files) {
	auto &table_metadata = table_info.GetMetadata();
	//! One manifest per partition spec: a manifest declares a single spec, and the entries it holds carry
	//! partition values in that spec.
	for (auto &entry : delete_files) {
		auto manifest_metadata =
		    IcebergManifestMetadata::FromTableMetadata(table_metadata, IcebergManifestContentType::DELETE, entry.first);
		add_snapshot.AddPendingManifest(IcebergPendingManifest(manifest_metadata, std::move(entry.second)));
	}
}

void IcebergTransactionData::VerifyCanAddSnapshot() const {
	VerifyNoSnapshotExpiration(updates, "Data changes");
	if (rolls_back || sets_main_ref) {
		throw InvalidInputException("Cannot change table \"%s\" after rolling it back in the same transaction",
		                            table_info.name);
	}
	if (has_maintenance_rewrite) {
		throw InvalidInputException("Cannot change table \"%s\" after rewriting its data files in the same transaction",
		                            table_info.name);
	}
}

void IcebergTransactionData::AddSnapshotUpdate(ClientContext &context, unique_ptr<IcebergAddSnapshot> add_snapshot,
                                               IcebergManifestDeletes &&altered_manifests, bool merge_action) {
	VerifyCanAddSnapshot();
	contains_merge |= merge_action;
	// All action sinks share this execution's query ID; a later statement gets a different ID.
	auto query_id = context.transaction.GetActiveQuery();
	if (merge_action && merge_query_id && *merge_query_id == query_id) {
		// Keeping one alter gives every action the same transaction-local sequence number.
		auto &snapshot = alters[merge_alter_index].get();
		snapshot.Merge(*add_snapshot);
		// Invalidation versions must identify the shared snapshot that removes these files.
		auto versioned_deletes = manifest_deletes.AtVersion(merge_alter_index);
		if (versioned_deletes.Merge(std::move(altered_manifests))) {
			snapshot.SetManifestDeletes(std::move(versioned_deletes));
		}
		return;
	}

	auto versioned_deletes = manifest_deletes.AtVersion(alters.size());
	if (versioned_deletes.Merge(std::move(altered_manifests))) {
		add_snapshot->SetManifestDeletes(std::move(versioned_deletes));
	}
	if (merge_action) {
		// The first action that writes files establishes the snapshot, regardless of finalization order.
		merge_query_id = query_id;
		merge_alter_index = alters.size();
	}
	alters.push_back(*add_snapshot);
	updates.push_back(std::move(add_snapshot));
	has_pending_v3_snapshot |= table_info.GetMetadata().iceberg_version >= 3;
}

void IcebergTransactionData::AddDeleteSnapshot(ClientContext &context, partitioned_manifest_entry_map_t &&delete_files,
                                               IcebergManifestDeletes &&altered_manifests, bool merge_action,
                                               unordered_set<string> updated_leaves) {
	//! Serialize snapshot operations so transaction scans retain their insertion order.
	lock_guard<mutex> guard(lock);
	VerifyNoSnapshotExpiration(updates, "Data changes");

	auto &table_metadata = table_info.GetMetadata();
	CacheExistingManifestList(context, guard, table_metadata);

	auto add_snapshot = make_uniq<IcebergAddSnapshot>(table_info, IcebergSnapshotOperationType::DELETE);
	add_snapshot->updated_leaves = std::move(updated_leaves);
	AddPendingDeleteManifests(*add_snapshot, std::move(delete_files));
	// make sure we are still inserting into the current schema
	if (table_metadata.current_snapshot_id) {
		TableAddAssertCurrentSchemaId();
	}
	AddSnapshotUpdate(context, std::move(add_snapshot), std::move(altered_manifests), merge_action);
}

void IcebergTransactionData::AddOverwriteSnapshot(ClientContext &context, vector<IcebergManifestEntry> &&data_files,
                                                  IcebergManifestDeletes &&replaced_files, bool replace_partitions,
                                                  optional_ptr<const vector<IcebergManifestListEntry>> manifest_list) {
	//! Serialize snapshot operations so transaction scans retain their insertion order.
	lock_guard<mutex> guard(lock);
	VerifyNoSnapshotExpiration(updates, "Data changes");

	auto &table_metadata = table_info.GetMetadata();
	CacheExistingManifestList(context, guard, table_metadata, manifest_list);

	//! Without written rows the snapshot only removes files, which is a DELETE.
	auto operation =
	    data_files.empty() ? IcebergSnapshotOperationType::DELETE : IcebergSnapshotOperationType::OVERWRITE;
	auto add_snapshot = make_uniq<IcebergAddSnapshot>(table_info, operation);
	if (!data_files.empty()) {
		auto manifest_metadata =
		    IcebergManifestMetadata::FromTableMetadata(table_metadata, IcebergManifestContentType::DATA);
		add_snapshot->AddPendingManifest(IcebergPendingManifest(manifest_metadata, std::move(data_files)));
	}
	// make sure we are still inserting into the current schema
	if (table_metadata.current_snapshot_id) {
		TableAddAssertCurrentSchemaId();
	}
	if (replace_partitions) {
		//! The summary property with which Iceberg marks the snapshot of a ReplacePartitions operation
		add_snapshot->SetSummaryProperty("replace-partitions", "true");
	}
	contains_overwrite = true;
	AddSnapshotUpdate(context, std::move(add_snapshot), std::move(replaced_files), false);
}

void IcebergTransactionData::AddUpdateSnapshot(ClientContext &context, partitioned_manifest_entry_map_t &&delete_files,
                                               vector<IcebergManifestEntry> &&data_files,
                                               IcebergManifestDeletes &&altered_manifests, bool merge_action) {
	//! Serialize snapshot operations so transaction scans retain their insertion order.
	lock_guard<mutex> guard(lock);
	VerifyNoSnapshotExpiration(updates, "Data changes");

	auto &table_metadata = table_info.GetMetadata();

	CacheExistingManifestList(context, guard, table_metadata);

	auto data_manifest_metadata =
	    IcebergManifestMetadata::FromTableMetadata(table_metadata, IcebergManifestContentType::DATA);

	auto add_snapshot = make_uniq<IcebergAddSnapshot>(table_info);
	AddPendingDeleteManifests(*add_snapshot, std::move(delete_files));
	add_snapshot->AddPendingManifest(IcebergPendingManifest(data_manifest_metadata, std::move(data_files)));
	AddSnapshotUpdate(context, std::move(add_snapshot), std::move(altered_manifests), merge_action);
}

void IcebergTransactionData::TableAddSchema(int32_t schema_id) {
	if (!has_assert_create && !initial_last_column_id.IsValid()) {
		throw InvalidConfigurationException(
		    "Cannot add a schema to table '%s': Iceberg metadata is missing 'last-column-id'", table_info.name);
	}
	auto &schema = table_info.GetMetadata().GetSchemaFromId(schema_id);
	auto add_schema_update = make_uniq<AddSchemaUpdate>(schema.Copy(), table_info.GetMetadata().last_column_id);
	updates.push_back(std::move(add_schema_update));
	TableSetCurrentSchema(schema_id);
}

void IcebergTransactionData::TableSetCurrentSchema(int32_t schema_id) {
	// Later specs and sort orders are validated against the schema current at this point in the transaction.
	updates.push_back(make_uniq<SetCurrentSchema>(schema_id));
}

void IcebergTransactionData::TableAssignUUID() {
	updates.push_back(make_uniq<AssignUUIDUpdate>(table_info.GetMetadata().table_uuid));
}

void IcebergTransactionData::TableAddAssertCreate() {
	has_assert_create = true;
	requirements.push_back(make_uniq<AssertCreateRequirement>());
	auto alter_update = transaction.GetAlterUpdate();
	D_ASSERT(alter_update);
	transaction.VerifyAlterUpdateAtomicity(*alter_update);
}

void IcebergTransactionData::TableAddAssertUUID() {
	requirements.push_back(make_uniq<AssertTableUUIDRequirement>(table_info.GetMetadata().table_uuid));
}

void IcebergTransactionData::TableAddAssertCurrentSchemaId() {
	assert_schema_id = true;
}

void IcebergTransactionData::TableAddUpradeFormatVersion() {
	updates.push_back(make_uniq<UpgradeFormatVersion>(table_info.GetMetadata().iceberg_version));
}

void IcebergTransactionData::TableAddPartitionSpec() {
	updates.push_back(make_uniq<AddPartitionSpec>(table_info.GetMetadata().GetLatestPartitionSpec()));
}

void IcebergTransactionData::TableAddSortOrder() {
	updates.push_back(make_uniq<AddSortOrder>(table_info.GetMetadata().GetLatestSortOrder()));
}

void IcebergTransactionData::TableSetDefaultSortOrder() {
	D_ASSERT(table_info.GetMetadata().HasSortOrder());
	updates.push_back(make_uniq<SetDefaultSortOrder>(table_info.GetMetadata().GetLatestSortOrder().sort_order_id));
}

void IcebergTransactionData::TableSetDefaultSpec() {
	updates.push_back(make_uniq<SetDefaultSpec>(table_info.GetMetadata().default_spec_id));
}

void IcebergTransactionData::TableReplaceContents(IcebergTableMetadata &metadata) {
	lock_guard<mutex> guard(lock);
	//! Earlier snapshot updates would be replayed at commit, restoring the contents being replaced.
	if (!alters.empty() || rolls_back) {
		throw InvalidInputException("Cannot replace table \"%s\": it was already changed in this transaction",
		                            table_info.name);
	}
	replaces_table = true;
	assert_schema_id = true;
	metadata.current_snapshot_id.reset();
	if (metadata.refs) {
		metadata.refs->additional_properties.erase(IcebergConstants::MainBranch);
	}
	existing_manifest_list.clear();
	base_snapshot_id.reset();
	updates.push_back(make_uniq<RemoveSnapshotRef>(IcebergConstants::MainBranch));
}

void IcebergTransactionData::TableSetProperties(const case_insensitive_map_t<string> &properties) {
	VerifyNoSnapshotExpiration(updates, "Table property changes");
	if (properties.count("encryption.key-id")) {
		throw NotImplementedException("Iceberg table encryption is not supported (encryption.key-id is set)");
	}
	updates.push_back(make_uniq<SetProperties>(properties));
}

void IcebergTransactionData::TableRemoveProperties(const vector<string> &properties) {
	VerifyNoSnapshotExpiration(updates, "Table property changes");
	updates.push_back(make_uniq<RemoveProperties>(properties));
}

void IcebergTransactionData::TableRemoveSnapshots(const vector<int64_t> &snapshot_ids, bool clean_expired_files_p) {
	if (!expired_snapshots.empty() && clean_expired_files != clean_expired_files_p) {
		throw InvalidInputException("iceberg_expire_snapshots: 'clean_expired_files' must match the earlier call in "
		                            "this transaction");
	}
	clean_expired_files = clean_expired_files_p;
	//! The transaction's metadata loses these snapshots below; the cleanup needs their manifest lists.
	auto &snapshots = table_info.GetMetadata().snapshots;
	for (auto snapshot_id : snapshot_ids) {
		auto entry = snapshots.find(snapshot_id);
		if (entry != snapshots.end()) {
			expired_snapshots.push_back(entry->second);
		}
	}
	for (auto &update : updates) {
		if (update->type == IcebergTableUpdateType::REMOVE_SNAPSHOTS) {
			update->Cast<RemoveSnapshots>().AddSnapshotIds(snapshot_ids);
			return;
		}
	}
	updates.push_back(make_uniq<RemoveSnapshots>(snapshot_ids));
	//! The plan depends on where the refs point. This cannot detect a concurrently created ref or retention-only
	//! policy changes.
	const auto &metadata = table_info.GetMetadata();
	AssertRefUnchanged(metadata, IcebergConstants::MainBranch);
	if (metadata.refs) {
		for (auto &entry : metadata.refs->additional_properties) {
			AssertRefUnchanged(metadata, entry.first);
		}
	}
}

void IcebergTransactionData::TableExpireRefs(IcebergTableMetadata &metadata, const vector<string> &ref_names) {
	for (auto &ref_name : ref_names) {
		AssertRefUnchanged(metadata, ref_name);
		updates.push_back(make_uniq<RemoveSnapshotRef>(ref_name));
		metadata.refs->additional_properties.erase(ref_name);
	}
}

void IcebergTransactionData::TableSetLocation() {
	updates.push_back(make_uniq<SetLocation>(table_info.GetMetadata().location));
}

void IcebergTransactionData::TableRollbackToSnapshot(int64_t snapshot_id) {
	VerifyNoSnapshotExpiration(updates, "Snapshot rollback");
	//! The commit points main at the last snapshot the transaction adds, which would undo the rollback
	if (!alters.empty() || rolls_back || sets_main_ref || write_branch != IcebergConstants::MainBranch) {
		throw InvalidInputException("Cannot roll back table \"%s\": it was already changed in this transaction",
		                            table_info.name);
	}
	auto &metadata = table_info.GetMetadata();
	auto target = metadata.FindSnapshotByIdInternal(snapshot_id);
	if (!target) {
		throw InvalidInputException("Cannot roll back to unknown snapshot id: %lld", snapshot_id);
	}

	auto current = metadata.GetLatestSnapshot();
	if (!current) {
		throw InvalidInputException("Cannot roll back table with no current snapshot");
	}
	auto current_snapshot_id = current->snapshot_id;
	if (!metadata.IsAncestorOf(snapshot_id, current_snapshot_id)) {
		throw InvalidInputException("Cannot roll back to snapshot, not an ancestor of the current state: %lld",
		                            snapshot_id);
	}

	// Optimistic concurrency: require main still points at the snapshot we observed.
	requirements.push_back(make_uniq<AssertRefSnapshotId>(current_snapshot_id));
	updates.push_back(make_uniq<SetSnapshotRef>(snapshot_id));
	rolls_back = true;

	// Iceberg intentionally does not roll current-schema-id back with the snapshot;
	// schema evolution stays forward-only. See https://github.com/apache/iceberg/issues/5591
}

void IcebergTransactionData::PrepareRefChange(const IcebergTableMetadata &metadata, const string &ref_name) {
	VerifyNoSnapshotExpiration(updates, "Branch and tag changes");
	//! The transaction's metadata points at the written branch instead of main
	if (write_branch != IcebergConstants::MainBranch) {
		throw InvalidInputException(
		    "Cannot change the branches and tags of table \"%s\" after writing to branch %s in the same transaction",
		    table_info.name, write_branch);
	}
	if (ref_name == IcebergConstants::MainBranch) {
		//! The commit points main at the last snapshot the transaction adds, which would undo the change
		if (!alters.empty() || rolls_back) {
			throw InvalidInputException(
			    "Cannot change the main branch of table \"%s\": it was already changed in this transaction",
			    table_info.name);
		}
		sets_main_ref = true;
	}
	changes_refs = true;
	AssertRefUnchanged(metadata, ref_name);
}

void IcebergTransactionData::AssertRefUnchanged(const IcebergTableMetadata &metadata, const string &ref_name) {
	if (!asserted_refs.insert(ref_name).second) {
		return;
	}
	optional<int64_t> snapshot_id;
	auto ref = metadata.FindRef(ref_name);
	if (ref) {
		snapshot_id = ref->snapshot_id;
	} else if (ref_name == IcebergConstants::MainBranch && !metadata.refs && metadata.current_snapshot_id) {
		snapshot_id = *metadata.current_snapshot_id;
	}
	requirements.push_back(make_uniq<AssertRefSnapshotId>(snapshot_id, ref_name));
}

void IcebergTransactionData::TableSetRef(IcebergTableMetadata &metadata, const string &ref_name,
                                         rest_api_objects::SnapshotReference ref) {
	PrepareRefChange(metadata, ref_name);
	if (ref_name == IcebergConstants::MainBranch) {
		metadata.current_snapshot_id = ref.snapshot_id;
	}
	if (!metadata.refs) {
		metadata.refs.emplace();
	}
	updates.push_back(make_uniq<SetSnapshotRef>(ref_name, ref.Copy()));
	metadata.refs->additional_properties[ref_name] = std::move(ref);
}

void IcebergTransactionData::TableRemoveRef(IcebergTableMetadata &metadata, const string &ref_name) {
	if (ref_name == IcebergConstants::MainBranch) {
		throw InternalException("The main branch can't be removed");
	}
	PrepareRefChange(metadata, ref_name);
	updates.push_back(make_uniq<RemoveSnapshotRef>(ref_name));
	metadata.refs->additional_properties.erase(ref_name);
}

void IcebergTransactionData::SetWriteBranch(IcebergTableMetadata &metadata, const string &branch) {
	if (branch == write_branch) {
		return;
	}
	//! One commit moves one branch of a table: the changes build on each other
	if (write_branch != IcebergConstants::MainBranch || !alters.empty()) {
		throw InvalidInputException(
		    "Cannot write to branch %s of table \"%s\": branch %s was already changed in this transaction", branch,
		    table_info.name, write_branch);
	}
	if (rolls_back || sets_main_ref) {
		throw InvalidInputException(
		    "Cannot write to branch %s of table \"%s\" after moving its main branch in the same transaction", branch,
		    table_info.name);
	}
	VerifyNoSnapshotExpiration(updates, "Data changes");
	auto ref = metadata.FindRef(branch);
	if (!ref) {
		throw InvalidInputException("Cannot use branch (does not exist): %s", branch);
	}
	if (ref->type != IcebergConstants::RefTypeBranch) {
		throw InvalidInputException("%s is a tag, not a branch. Tags cannot be targets for producing snapshots",
		                            branch);
	}
	metadata.current_snapshot_id = ref->snapshot_id;
	write_branch = branch;
}

void IcebergTransactionData::CreateBranchWithEmptySnapshot(ClientContext &context, IcebergTableMetadata &metadata,
                                                           const string &branch,
                                                           rest_api_objects::SnapshotReference ref) {
	D_ASSERT(!metadata.current_snapshot_id && !metadata.FindRef(branch));
	//! Asserts that the branch does not exist yet
	PrepareRefChange(metadata, branch);
	if (!alters.empty()) {
		throw InvalidInputException(
		    "Cannot create branch %s of table \"%s\": the table was already changed in this transaction", branch,
		    table_info.name);
	}
	write_branch = branch;
	new_write_branch_ref = std::move(ref);
	AddSnapshot(context, IcebergSnapshotOperationType::APPEND, {}, IcebergManifestDeletes(), false);
}

} // namespace duckdb
