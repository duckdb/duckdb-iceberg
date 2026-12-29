//===----------------------------------------------------------------------===//
//                         DuckDB
//
// catalog/metastore/iceberg_metastore_commit_run.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "catalog/metastore/iceberg_metastore.hpp"
#include "catalog/transaction/iceberg_commit_plan.hpp"

namespace duckdb {

class IcebergMetastoreBackend;

//! The commit sequence of a metastore catalog. Each attempt begins an IcebergMetastoreCommit and then:
//! 1. creates namespaces and updates their properties;
//! 2. for each updated table: loads its current metadata location from the metastore (the base), applies the staged
//!    change client-side (IcebergClientCommit checks the requirements against the base), writes the next metadata
//!    file, and swaps the entry's location from the base to it (compare-and-swap), or creates the entry;
//!    or drops or renames the one table of the transaction;
//! 3. drops namespaces;
//! 4. finishes the attempt.
//! A conflict (a requirement or a swap that no longer holds) retries the attempt with IcebergCommitRetryLoop, unless a
//! change of the attempt may be visible already. A failure without a definite outcome is reconciled by reading the
//! entries back; if that can't tell, the outcome is unknown and the written files are kept.
class IcebergMetastoreCommitRun {
public:
	IcebergMetastoreCommitRun(IcebergMetastoreBackend &backend, ClientContext &context, IcebergCommitPlan &plan);

public:
	void Run();

private:
	//! A table change of the current attempt, to check what was applied after an error without a definite outcome
	struct AttemptedEntry {
		IcebergEntryId id;
		IcebergEntryKind kind;
		//! Empty for a create
		string base_location;
		//! Empty for a drop
		string new_location;
	};
	enum class EntryState : uint8_t { APPLIED, NOT_APPLIED, UNKNOWN };

	//! One attempt; 'staged' holds the table updates, if the transaction has any. Returns the error of a conflict
	//! that nothing of was published, throws on any other failure
	optional<IcebergCatalogError> Attempt(optional_ptr<IcebergStagedCommit> staged);
	void CreateNamespaces(IcebergMetastoreCommit &commit);
	void UpdateNamespaceProperties(IcebergMetastoreCommit &commit);
	void CommitTables(IcebergMetastoreCommit &commit, IcebergStagedCommit &staged);
	void DropTable(IcebergMetastoreCommit &commit);
	void RenameTable(IcebergMetastoreCommit &commit);
	//! Drops, then creates, the namespaces the transaction dropped and created again
	void RecreateNamespaces(IcebergMetastoreCommit &commit);
	void DropNamespaces(IcebergMetastoreCommit &commit);
	//! Runs 'change' of an entry. If it fails without a definite outcome, a metastore without transactions is asked
	//! whether the change was applied: if so the change succeeded, if that can't be determined the outcome is unknown
	void PublishEntry(IcebergMetastoreCommit &commit, AttemptedEntry entry, const std::function<void()> &change);
	//! Finishes the attempt. If a metastore with transactions fails to confirm the commit (e.g. a lost connection),
	//! its entries are read back to tell a commit from a rollback
	void FinishAttempt(IcebergMetastoreCommit &commit);
	EntryState ReconcileEntry(const AttemptedEntry &entry);
	[[noreturn]] void ThrowOutcomeUnknown(IcebergMetastoreCommit &commit, const ErrorData &error,
	                                      optional_ptr<const IcebergEntryId> entry);
	//! Marks the attempt published after an entry change of a metastore without transactions
	void OnEntryChanged(IcebergMetastoreCommit &commit);

private:
	IcebergMetastoreBackend &backend;
	IcebergMetastore &metastore;
	ClientContext &context;
	IcebergCommitPlan &plan;
	//! The metadata files the current attempt wrote
	vector<string> written_files;
	//! The files of the last failed attempt, removed when the commit fails definitely
	vector<string> failed_attempt_files;
	//! Updates of the in-memory catalog state, applied once the attempt is published
	vector<std::function<void()>> on_commit;
	//! The table changes of the current attempt
	vector<AttemptedEntry> attempted_entries;
	//! A change may have been published
	bool outcome_unknown = false;
};

} // namespace duckdb
