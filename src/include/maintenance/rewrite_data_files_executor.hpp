#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

struct IcebergManifestEntry;
struct IcebergTable;
struct IcebergTransactionData;
struct RewritePlan;

//! The write layout must remain compatible and only appends may follow the planned snapshot.
//! Empty-table plans require the table to remain snapshot-less.
void ValidateRewriteSnapshot(const RewritePlan &plan, const IcebergTable &table_info, const string &phase);

//! Maintenance plans from committed metadata and cannot follow pending table changes.
//! Check both at bind time and again before staging the replacement snapshot.
void ValidateRewriteTransaction(const IcebergTransactionData &transaction_data);

//! Check the output row count against the selected files and applicable deletes before staging a rewrite.
void ValidateRewrittenRowCount(const RewritePlan &plan, const vector<IcebergManifestEntry> &new_entries);

} // namespace duckdb
