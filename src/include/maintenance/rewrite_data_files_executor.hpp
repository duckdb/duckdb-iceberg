#pragma once

#include "maintenance/rewrite_data_files_planner.hpp"

namespace duckdb {

struct IcebergTable;
struct IcebergTransactionData;

//! Validate that the currently loaded table snapshot still matches the frozen
//! rewrite plan. Empty-table plans require the table to remain snapshot-less.
void ValidateRewriteSnapshot(const RewritePlan &plan, const IcebergTable &table_info, const string &phase);
//! The same check for any maintenance rewrite that planned from 'starting_snapshot_id' (-1: no snapshot).
void ValidateRewriteSnapshot(int64_t starting_snapshot_id, const IcebergTable &table_info, const string &phase,
                             const char *function_name);

//! Maintenance plans from committed metadata and cannot follow pending table changes.
//! Check both at bind time and again before staging the replacement snapshot. With 'allow_format_upgrade', a pending
//! format-version upgrade is not a change: the rewrite follows it.
void ValidateRewriteTransaction(const IcebergTransactionData &transaction_data, const char *function_name,
                                bool allow_format_upgrade);
//! ValidateRewriteTransaction at bind time, on the changes this transaction has staged for the table, if any.
void ThrowIfTableHasPendingChanges(ClientContext &context, const IcebergTable &table_info, const char *function_name,
                                   bool allow_format_upgrade);

//! Check the output row count against the selected files and applicable deletes before staging a rewrite.
void ValidateRewrittenRowCount(const RewritePlan &plan, const vector<IcebergManifestEntry> &new_entries);

} // namespace duckdb
