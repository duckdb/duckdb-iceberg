#include "catalog/metastore/iceberg_metastore_commit_run.hpp"

#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/logging/logger.hpp"

#include "catalog/metastore/iceberg_metastore_backend.hpp"
#include "catalog/transaction/iceberg_client_commit.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "iceberg_logging.hpp"
#include "maintenance/expire_snapshots_cleanup.hpp"

namespace duckdb {

namespace {

//! Failures that are certain not to have changed the metastore: a rejected requirement, a conflict, a missing or
//! existing entry, an unsupported operation. Anything else (a lost response, a server error) may have been applied.
bool IsDefinitiveFailure(const ErrorData &error) {
	switch (error.Type()) {
	case ExceptionType::TRANSACTION:
	case ExceptionType::CATALOG:
	case ExceptionType::CONSTRAINT:
	case ExceptionType::NOT_IMPLEMENTED:
	case ExceptionType::INVALID_INPUT:
	case ExceptionType::INVALID_CONFIGURATION:
	case ExceptionType::BINDER:
	case ExceptionType::PERMISSION:
		return true;
	default:
		return false;
	}
}

//! Test hook: 'lose_response' fails after an entry change (or Finish) succeeded, 'unreachable' also fails the check
//! of what was applied
string InjectedFault(ClientContext &context) {
	Value setting;
	if (context.TryGetCurrentSetting(IcebergMetastoreBackend::FAULT_SETTING, setting) && !setting.IsNull()) {
		return setting.ToString();
	}
	return string();
}

//! Removes the directories under 'directory' that are empty, and 'directory' if it is then empty. Returns whether
//! it was removed.
bool RemoveEmptyDirectories(FileSystem &fs, const string &directory) {
	bool empty = true;
	vector<string> subdirectories;
	fs.ListFiles(directory, [&](const string &name, bool is_directory) {
		if (is_directory) {
			subdirectories.push_back(name);
		} else {
			empty = false;
		}
	});
	for (auto &subdirectory : subdirectories) {
		if (!RemoveEmptyDirectories(fs, fs.JoinPath(directory, subdirectory))) {
			empty = false;
		}
	}
	if (empty) {
		fs.RemoveDirectory(directory);
	}
	return empty;
}

//! Purges a dropped table: like Iceberg's CatalogUtil.dropTableData, removes the files its metadata references
//! rather than its directory, which another table may share (a renamed table keeps its location, and a location can
//! be given explicitly). Only files under 'purge_location' are removed, and then the directories under it that are
//! left empty.
void PurgeTableFiles(ClientContext &context, const IcebergTableMetadata &metadata, const string &metadata_location,
                     const string &purge_location) {
	auto &fs = FileSystem::GetFileSystem(context);
	auto root = purge_location;
	StringUtil::RTrim(root, "/");
	const auto prefix = root + "/";
	idx_t removed = 0;
	for (auto &path : PlanTableFiles(context, metadata, metadata_location)) {
		if (!StringUtil::StartsWith(path, prefix)) {
			continue;
		}
		try {
			removed += fs.TryRemoveFile(path);
		} catch (std::exception &ex) {
			DUCKDB_LOG(context, IcebergLogType, "Could not purge file '%s' of dropped table: %s", path, ex.what());
		}
	}
	DUCKDB_LOG(context, IcebergLogType, "Purged %llu file(s) of dropped table at '%s'", static_cast<uint64_t>(removed),
	           root);
	if (!FileSystem::IsRemoteFile(root) && fs.DirectoryExists(root)) {
		RemoveEmptyDirectories(fs, root);
	}
}

} // namespace

IcebergMetastoreCommitRun::IcebergMetastoreCommitRun(IcebergMetastoreBackend &backend, ClientContext &context,
                                                     IcebergCommitPlan &plan)
    : backend(backend), metastore(backend.GetMetastore()), context(context), plan(plan) {
}

void IcebergMetastoreCommitRun::Run() {
	const bool table_updates = plan.changes.table_change == IcebergTableChangeKind::UPDATE && plan.HasTableUpdates();
	bool attempted = false;
	try {
		if (table_updates) {
			IcebergCommitRetryLoop::Run(context, plan, [&](IcebergStagedCommit &staged) {
				attempted = true;
				return Attempt(&staged);
			});
		}
		if (!attempted) {
			// Nothing to stage: the namespace changes, or the drop or rename, are one attempt
			auto error = Attempt(nullptr);
			if (error) {
				error->Throw();
			}
		}
	} catch (...) {
		// The retry loop removes the files of the attempts it retries, the files of the last one are removed here
		if (!outcome_unknown) {
			plan.RemoveWrittenFiles(context, failed_attempt_files);
		}
		throw;
	}
	for (auto &action : on_commit) {
		action();
	}
	if (table_updates) {
		plan.OnTablesUpdated(context);
	}
}

optional<IcebergCatalogError> IcebergMetastoreCommitRun::Attempt(optional_ptr<IcebergStagedCommit> staged) {
	written_files.clear();
	failed_attempt_files.clear();
	on_commit.clear();
	attempted_entries.clear();
	if (staged) {
		// From here the table changes may be published: the retry loop must keep the staged files on an exception
		plan.TableUpdatePublished().reset();
	}
	auto commit = metastore.BeginCommit(context);
	try {
		CreateNamespaces(*commit);
		// A namespace is recreated before tables are created in it, but after a table in it is dropped
		const bool drops_table = plan.changes.table_change == IcebergTableChangeKind::DROP;
		if (!drops_table) {
			RecreateNamespaces(*commit);
		}
		switch (plan.changes.table_change) {
		case IcebergTableChangeKind::NONE:
			break;
		case IcebergTableChangeKind::UPDATE:
			if (staged) {
				CommitTables(*commit, *staged);
			}
			break;
		case IcebergTableChangeKind::DROP:
			DropTable(*commit);
			break;
		case IcebergTableChangeKind::RENAME:
			RenameTable(*commit);
			break;
		}
		if (drops_table) {
			RecreateNamespaces(*commit);
		}
		// After the recreates, which start without properties
		UpdateNamespaceProperties(*commit);
		DropNamespaces(*commit);
		FinishAttempt(*commit);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		commit->Abort();
		if (commit->HasPublished()) {
			// The change may be visible: keep every file it may reference, and don't retry it
			outcome_unknown = true;
			plan.MarkOutcomeUnknown();
			throw;
		}
		failed_attempt_files = written_files;
		if (staged) {
			// The retry loop removes the files of an attempt before it retries
			staged->written_files.insert(staged->written_files.end(), written_files.begin(), written_files.end());
			failed_attempt_files = staged->written_files;
		}
		if (error.Type() == ExceptionType::TRANSACTION) {
			// A requirement that no longer holds, or a concurrent change to the same entry: nothing was published
			DUCKDB_LOG(context, IcebergLogType, "Iceberg %s commit attempt conflicts: %s", metastore.Name(),
			           error.RawMessage());
			return IcebergCatalogError(IcebergCatalogStatus::CONFLICT, std::move(error));
		}
		throw;
	}
	return nullopt;
}

//===--------------------------------------------------------------------===//
// Outcome
//===--------------------------------------------------------------------===//

IcebergMetastoreCommitRun::EntryState IcebergMetastoreCommitRun::ReconcileEntry(const AttemptedEntry &entry) {
	if (InjectedFault(context) == "unreachable") {
		throw IOException("Injected fault: the metastore is unreachable");
	}
	auto current = metastore.LookupMetadataLocation(context, entry.id, entry.kind);
	if (current == entry.new_location) {
		return EntryState::APPLIED;
	}
	if (current == entry.base_location) {
		return EntryState::NOT_APPLIED;
	}
	return EntryState::UNKNOWN;
}

void IcebergMetastoreCommitRun::ThrowOutcomeUnknown(IcebergMetastoreCommit &commit, const ErrorData &error,
                                                    const string &what) {
	commit.MarkPublished();
	throw IOException("Iceberg %s commit state unknown: %s failed with \"%s\", and whether it was applied could not "
	                  "be determined. The files the commit wrote are kept.",
	                  metastore.Name(), what, error.RawMessage());
}

void IcebergMetastoreCommitRun::OnEntryChanged(IcebergMetastoreCommit &commit) {
	if (!commit.IsAtomic()) {
		commit.MarkPublished();
	}
}

void IcebergMetastoreCommitRun::PublishEntry(IcebergMetastoreCommit &commit, AttemptedEntry entry,
                                             const std::function<void()> &change) {
	attempted_entries.push_back(entry);
	try {
		change();
		if (!commit.IsAtomic() && !InjectedFault(context).empty()) {
			throw IOException("Injected fault: the response to the change of %s was lost", entry.id.ToString());
		}
	} catch (std::exception &ex) {
		ErrorData error(ex);
		// A metastore with transactions publishes nothing before Finish
		if (commit.IsAtomic() || IsDefinitiveFailure(error)) {
			throw;
		}
		EntryState state;
		try {
			state = ReconcileEntry(entry);
		} catch (std::exception &) {
			state = EntryState::UNKNOWN;
		}
		if (state == EntryState::NOT_APPLIED) {
			throw;
		}
		if (state == EntryState::UNKNOWN) {
			ThrowOutcomeUnknown(commit, error, "the change of " + entry.id.ToString());
		}
		DUCKDB_LOG(context, IcebergLogType, "Iceberg %s change of %s was applied although it reported \"%s\"",
		           metastore.Name(), entry.id.ToString(), error.RawMessage());
	}
	OnEntryChanged(commit);
}

void IcebergMetastoreCommitRun::FinishAttempt(IcebergMetastoreCommit &commit) {
	try {
		commit.Finish();
		if (commit.IsAtomic() && !InjectedFault(context).empty()) {
			throw IOException("Injected fault: the response to the commit was lost");
		}
	} catch (std::exception &ex) {
		ErrorData error(ex);
		// A metastore without transactions published its changes as they were made
		if (!commit.IsAtomic() || IsDefinitiveFailure(error)) {
			throw;
		}
		// The database may have committed although the client saw an error (e.g. a lost connection)
		if (attempted_entries.empty()) {
			ThrowOutcomeUnknown(commit, error, "the commit");
		}
		idx_t applied = 0;
		idx_t not_applied = 0;
		try {
			for (auto &entry : attempted_entries) {
				auto state = ReconcileEntry(entry);
				applied += state == EntryState::APPLIED;
				not_applied += state == EntryState::NOT_APPLIED;
			}
		} catch (std::exception &) {
			ThrowOutcomeUnknown(commit, error, "the commit");
		}
		if (not_applied == attempted_entries.size()) {
			throw;
		}
		if (applied != attempted_entries.size()) {
			ThrowOutcomeUnknown(commit, error, "the commit");
		}
		DUCKDB_LOG(context, IcebergLogType, "Iceberg %s commit was applied although it reported \"%s\"",
		           metastore.Name(), error.RawMessage());
	}
}

//===--------------------------------------------------------------------===//
// Namespaces
//===--------------------------------------------------------------------===//

namespace {

//! The index in 'dropped' of the namespace 'ns', if the transaction drops it
optional_idx FindNamespace(const vector<IcebergNamespace> &dropped, const IcebergNamespace &ns) {
	for (idx_t i = 0; i < dropped.size(); i++) {
		if (dropped[i].levels == ns.levels) {
			return i;
		}
	}
	return optional_idx();
}

} // namespace

void IcebergMetastoreCommitRun::CreateNamespaces(IcebergMetastoreCommit &commit) {
	auto namespaces = plan.CreatedNamespaces();
	auto dropped = plan.DroppedNamespaces();
	// A namespace that exists already and conflicts with its CREATE SCHEMA fails the attempt before anything is
	// published; the schema entries are only published after the commit succeeded. A namespace the transaction
	// dropped before creating it again is recreated by RecreateNamespaces.
	vector<bool> exists;
	for (idx_t i = 0; i < namespaces.size(); i++) {
		if (FindNamespace(dropped, namespaces[i]).IsValid()) {
			exists.push_back(false);
			continue;
		}
		exists.push_back(commit.NamespaceExists(namespaces[i]));
		plan.CheckNamespaceCreate(i, exists[i]);
	}
	for (idx_t i = 0; i < namespaces.size(); i++) {
		if (FindNamespace(dropped, namespaces[i]).IsValid()) {
			continue;
		}
		const bool already_existed = exists[i];
		if (!already_existed) {
			commit.CreateNamespace(namespaces[i]);
		}
		on_commit.push_back([this, i, already_existed]() { plan.OnNamespaceCreated(i, already_existed); });
	}
}

void IcebergMetastoreCommitRun::UpdateNamespaceProperties(IcebergMetastoreCommit &commit) {
	for (auto &update : plan.NamespacePropertyUpdates()) {
		commit.UpdateNamespaceProperties(update);
	}
}

void IcebergMetastoreCommitRun::RecreateNamespaces(IcebergMetastoreCommit &commit) {
	auto namespaces = plan.CreatedNamespaces();
	auto dropped = plan.DroppedNamespaces();
	for (idx_t i = 0; i < namespaces.size(); i++) {
		auto dropped_index = FindNamespace(dropped, namespaces[i]);
		if (!dropped_index.IsValid()) {
			continue;
		}
		// The transaction dropped the namespace, then created it: it ends up existing, empty and without the
		// properties of the dropped one. Dropping it fails if it still holds tables.
		commit.DropNamespace(namespaces[i]);
		commit.CreateNamespace(namespaces[i]);
		auto drop_index = dropped_index.GetIndex();
		on_commit.push_back([this, i, drop_index]() {
			plan.OnNamespaceDropped(drop_index);
			plan.OnNamespaceCreated(i, false);
		});
	}
}

void IcebergMetastoreCommitRun::DropNamespaces(IcebergMetastoreCommit &commit) {
	auto namespaces = plan.DroppedNamespaces();
	auto created = plan.CreatedNamespaces();
	for (idx_t i = 0; i < namespaces.size(); i++) {
		if (FindNamespace(created, namespaces[i]).IsValid()) {
			// Recreated by RecreateNamespaces
			continue;
		}
		commit.DropNamespace(namespaces[i]);
		on_commit.push_back([this, i]() { plan.OnNamespaceDropped(i); });
	}
	on_commit.push_back([this]() { plan.OnNamespacesDropped(); });
}

//===--------------------------------------------------------------------===//
// Tables
//===--------------------------------------------------------------------===//

void IcebergMetastoreCommitRun::CommitTables(IcebergMetastoreCommit &commit, IcebergStagedCommit &staged) {
	for (auto &change : staged.changes) {
		const bool creates_table = IcebergClientCommit::CreatesTable(change);
		unique_ptr<IcebergTableMetadata> base;
		string base_location;
		if (creates_table && !commit.NamespaceExists(change.id.ns)) {
			// A concurrent transaction dropped the namespace after the table was staged in it. The namespaces this
			// transaction creates exist already, and a JDBC catalog would bring the namespace back with the table.
			throw CatalogException("Cannot create table %s: Namespace does not exist (it was dropped concurrently)",
			                       change.id.ToString());
		}
		if (!creates_table) {
			base_location = commit.LoadMetadataLocation(change.id, IcebergEntryKind::TABLE);
			if (base_location.empty()) {
				throw TransactionException("Table %s was dropped by a concurrent transaction", change.id.ToString());
			}
			base = make_uniq<IcebergTableMetadata>(IcebergTableMetadata::FromTableMetadata(
			    IcebergMetastoreBackend::ReadMetadataFile(context, base_location)));
		}
		auto metadata = IcebergClientCommit::Apply(base.get(), change);
		auto new_location = metastore.WriteMetadata(context, commit, change.id, metadata, base.get(), base_location);
		if (!commit.HasPublished()) {
			written_files.push_back(new_location);
		}
		auto &id = change.id;
		PublishEntry(commit, {id, IcebergEntryKind::TABLE, base_location, new_location}, [&]() {
			if (creates_table) {
				commit.CreateEntry(id, IcebergEntryKind::TABLE, new_location);
			} else {
				commit.SwapMetadataLocation(id, IcebergEntryKind::TABLE, base_location, new_location);
			}
		});
	}
}

void IcebergMetastoreCommitRun::DropTable(IcebergMetastoreCommit &commit) {
	auto id = plan.DroppedTable();
	auto base_location = commit.LoadMetadataLocation(id, IcebergEntryKind::TABLE);
	shared_ptr<IcebergTableMetadata> purged_metadata;
	string purge_location;
	if (backend.PurgeRequested() && !base_location.empty()) {
		purged_metadata = make_shared_ptr<IcebergTableMetadata>(
		    IcebergTableMetadata::FromTableMetadata(IcebergMetastoreBackend::ReadMetadataFile(context, base_location)));
		purge_location = metastore.PurgeLocation(*purged_metadata);
	}
	PublishEntry(commit, {id, IcebergEntryKind::TABLE, base_location, string()},
	             [&]() { commit.DropEntry(id, IcebergEntryKind::TABLE); });
	on_commit.push_back([this, purged_metadata, base_location, purge_location]() {
		plan.OnTableDropped(context);
		if (purge_location.empty()) {
			return;
		}
		try {
			PurgeTableFiles(context, *purged_metadata, base_location, purge_location);
		} catch (std::exception &ex) {
			DUCKDB_LOG(context, IcebergLogType, "Could not purge the files of dropped table at '%s': %s",
			           purge_location, ex.what());
		}
	});
}

void IcebergMetastoreCommitRun::RenameTable(IcebergMetastoreCommit &commit) {
	auto id = plan.RenamedTable();
	commit.RenameEntry(id, IcebergEntryKind::TABLE, plan.NewTableName());
	OnEntryChanged(commit);
	on_commit.push_back([this]() { plan.OnTableRenamed(); });
}

} // namespace duckdb
