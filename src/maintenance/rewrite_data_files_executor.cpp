#include "maintenance/rewrite_data_files_executor.hpp"

#include "duckdb/common/exception.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"

namespace duckdb {

void ValidateRewriteSnapshot(int64_t starting_snapshot_id, const IcebergTable &table_info, const string &phase,
                             const char *function_name) {
	auto snapshot = table_info.GetMetadata().GetLatestSnapshot();
	if (starting_snapshot_id < 0) {
		if (snapshot) {
			throw CatalogException("%s: table snapshot changed after planning an empty rewrite during %s",
			                       function_name, phase);
		}
		return;
	}
	if (!snapshot || snapshot->snapshot_id != starting_snapshot_id) {
		throw CatalogException("%s: table snapshot changed between planning (%lld) and %s (%s)", function_name,
		                       starting_snapshot_id, phase, snapshot ? std::to_string(snapshot->snapshot_id) : "none");
	}
}

void ValidateRewriteSnapshot(const RewritePlan &plan, const IcebergTable &table_info, const string &phase) {
	ValidateRewriteSnapshot(plan.starting_snapshot_id, table_info, phase, "iceberg_rewrite_data_files");
}

void ValidateRewriteTransaction(const IcebergTransactionData &transaction_data, const char *function_name,
                                bool allow_format_upgrade) {
	bool pending = !transaction_data.alters.empty();
	for (auto &update : transaction_data.updates) {
		//! A format upgrade is the one change a data file rewrite already follows.
		pending |= !allow_format_upgrade || update->type != IcebergTableUpdateType::UPGRADE_FORMAT_VERSION;
	}
	if (pending) {
		throw NotImplementedException("%s: table '%s' has uncommitted changes in this transaction; commit them first",
		                              function_name, transaction_data.table_info.name);
	}
}

void ThrowIfTableHasPendingChanges(ClientContext &context, const IcebergTable &table_info, const char *function_name,
                                   bool allow_format_upgrade) {
	auto &transaction = IcebergTransaction::Get(context, table_info.catalog);
	auto state = transaction.GetLatestTableState(table_info.GetTableKey());
	if (!state || state->IsMissing() || !state->GetInfo().transaction_data) {
		return;
	}
	ValidateRewriteTransaction(*state->GetInfo().transaction_data, function_name, allow_format_upgrade);
}

void ValidateRewrittenRowCount(const RewritePlan &plan, const vector<IcebergManifestEntry> &new_entries) {
	int64_t written = 0;
	for (auto &entry : new_entries) {
		written += entry.data_file.record_count;
	}
	auto selected = plan.selected_record_count;
	auto at_least = plan.max_deleted_rows ? selected - *plan.max_deleted_rows : int64_t(0);
	if (written > selected || written < at_least) {
		throw CatalogException("iceberg_rewrite_data_files: the rewritten files hold %lld rows, but the %llu files "
		                       "selected hold %lld rows before deletes and at least %lld after them, so the rewrite "
		                       "would change the table's data; nothing was committed",
		                       written, plan.selected_candidates.size(), selected, MaxValue<int64_t>(at_least, 0));
	}
}

} // namespace duckdb
