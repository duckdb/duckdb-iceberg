//===----------------------------------------------------------------------===//
//                         DuckDB
//
// catalog/transaction/iceberg_commit_plan.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/unordered_set.hpp"

#include "catalog/iceberg_catalog_types.hpp"
#include "catalog/transaction/iceberg_retry.hpp"

namespace duckdb {

class IcebergTransaction;

//! One commit attempt of one or more tables, staged against their current metadata
struct IcebergStagedCommit {
	vector<IcebergTableChange> changes;
	unordered_set<IcebergEntryId, IcebergEntryIdHash> table_ids;
	//! The manifests and manifest lists this attempt wrote
	vector<string> written_files;
	bool retryable = false;
	IcebergRetryConfig retry_config;
};

//! A table a backend published ahead of the commit, and the generation it published
struct IcebergCreatedTableRecord {
	IcebergEntryId id;
	shared_ptr<const IcebergLoadedTable> created;
};

//! What a transaction publishes at commit, as a backend sees it. The plan reads the transaction; the backend calls
//! the On...() methods after it published a change, so the catalog's in-memory state (schema set, table sets, the
//! backend's caches) follows. Staging writes the manifests and manifest lists of an attempt and returns the spec's
//! requirements and updates; it is independent of how the backend publishes them.
class IcebergCommitPlan {
public:
	IcebergCommitPlan(IcebergTransaction &transaction, const IcebergCommitChanges &changes);

	const IcebergCommitChanges changes;

public:
	//===--------------------------------------------------------------------===//
	// Namespaces
	//===--------------------------------------------------------------------===//
	vector<IcebergNamespace> CreatedNamespaces() const;
	//! Throws if the namespace at 'index' of CreatedNamespaces existing already conflicts with its CREATE SCHEMA (no
	//! IF NOT EXISTS). A backend that can check before it publishes anything calls this first, so the commit fails as a
	//! whole.
	void CheckNamespaceCreate(idx_t index, bool already_exists) const;
	//! The namespace at 'index' of CreatedNamespaces was created, or existed already
	void OnNamespaceCreated(idx_t index, bool already_existed);
	vector<IcebergNamespacePropertyUpdate> NamespacePropertyUpdates() const;
	vector<IcebergNamespace> DroppedNamespaces() const;
	void OnNamespaceDropped(idx_t index);
	void OnNamespacesDropped();

	//===--------------------------------------------------------------------===//
	// Tables
	//===--------------------------------------------------------------------===//
	//! Whether there is a table with changes to commit (UPDATE)
	bool HasTableUpdates() const;
	//! A table replacement removes a current snapshot without writing its successor.
	bool ReplacesTableWithoutNewSnapshot() const;
	//! Stages one attempt of every updated table. Returns false if there is nothing to commit (UPDATE)
	bool StageTables(ClientContext &context, IcebergStagedCommit &staged);
	//! The updated tables were published: removes the files of the snapshots they expired
	void OnTablesUpdated(ClientContext &context);
	//! The dropped table (DROP)
	IcebergEntryId DroppedTable() const;
	void OnTableDropped(ClientContext &context);
	//! The renamed table and its new name (RENAME)
	IcebergEntryId RenamedTable() const;
	string NewTableName() const;
	void OnTableRenamed();
	//! The tables the backend published ahead of the commit, which an abort drops
	const vector<IcebergCreatedTableRecord> &CreatedTables() const;

	//===--------------------------------------------------------------------===//
	// Views
	//===--------------------------------------------------------------------===//
	vector<IcebergEntryId> DroppedViews() const;
	void OnViewsDropped();
	vector<IcebergNewView> CreatedViews() const;
	void OnViewsCreated();

	//===--------------------------------------------------------------------===//
	// Retries and the outcome
	//===--------------------------------------------------------------------===//
	//! Removes the files of a definitely failed attempt, if the backend allows deleting written files
	void RemoveWrittenFiles(ClientContext &context, const vector<string> &paths);
	//! False during staging or after rejection, unknown during submission, true after acceptance.
	optional<bool> &TableUpdatePublished();
	//! Reloads the tables of a conflicting attempt, before they are staged again
	void RefreshForRetry(ClientContext &context, const unordered_set<IcebergEntryId, IcebergEntryIdHash> &table_ids);
	//! The changes may have been published: keep the written files and the created tables
	void MarkOutcomeUnknown();

private:
	//! A schema the transaction creates or drops, and the namespace it is in the catalog
	struct PlannedNamespace {
		string schema_name;
		IcebergNamespace ns;
	};
	static vector<IcebergNamespace> Namespaces(const vector<PlannedNamespace> &planned);

private:
	IcebergTransaction &transaction;
	vector<PlannedNamespace> created_namespaces;
	vector<PlannedNamespace> dropped_namespaces;
};

//! Retries a commit whose attempts fail with a CONFLICT, which the spec defines as "nothing was published": up to
//! 'commit.retry.num-retries' times, within 'commit.retry.total-timeout-ms', and only if every staged change can be
//! rebased. Each attempt is staged again, against the reloaded tables. Shared by every backend.
class IcebergCommitRetryLoop {
public:
	//! Prepare the request, reset plan.TableUpdatePublished() immediately before sending, and return any error.
	using PublishFunction = std::function<optional<IcebergCatalogError>(IcebergStagedCommit &staged)>;

	static void Run(ClientContext &context, IcebergCommitPlan &plan, const PublishFunction &publish);
};

} // namespace duckdb
