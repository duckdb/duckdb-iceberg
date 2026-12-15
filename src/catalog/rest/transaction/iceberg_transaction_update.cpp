#include "catalog/rest/transaction/iceberg_transaction_update.hpp"
#include "common/iceberg_constants.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"

namespace duckdb {

IcebergTransactionAlterUpdate::IcebergTransactionAlterUpdate(IcebergTransaction &transaction)
    : transaction(transaction) {
}
IcebergTransactionAlterUpdate::~IcebergTransactionAlterUpdate() {
}

IcebergTable &IcebergTransactionAlterUpdate::GetOrInitializeTable(ClientContext &context, const IcebergTable &table,
                                                                  int32_t max_version) {
	auto table_id = table.GetEntryId();
	auto it = updated_tables.find(table_id);
	if (it == updated_tables.end()) {
		auto state = transaction.GetLatestTableState(table_id);
		auto &transaction_state = state ? *state : transaction.GetOrCreateTransactionTableState(context, table);
		auto &updated_table = transaction_state.GetOrCreateTransactionInfo(context);
		it = updated_tables.emplace(table_id, updated_table).first;
		transaction.VerifyAlterUpdateAtomicity(*this);
	}
	auto &result = it->second.get();
	result.GetMetadata().RequireWritableVersion(max_version);
	transaction.SetLatestTableState(table_id, IcebergTableStatus::ALIVE);
	return result;
}

IcebergTable &IcebergTransactionAlterUpdate::GetOrInitializeWriteTable(ClientContext &context,
                                                                       const IcebergTableSchemaVersion &entry,
                                                                       int32_t max_version) {
	entry.VerifyWriteTarget();
	auto &table = GetOrInitializeTable(context, entry.table_info, max_version);
	string branch = entry.selector && entry.selector->IsBranch() ? entry.selector->value : IcebergConstants::MainBranch;
	if (branch == IcebergConstants::MainBranch && !table.transaction_data) {
		return table;
	}
	auto &transaction_data = table.GetOrCreateTransactionData(transaction);
	if (transaction_data.write_branch != branch) {
		transaction_data.SetWriteBranch(table.GetMetadataMutable(), branch);
	}
	return table;
}

bool IcebergTransactionAlterUpdate::HasUpdates() const {
	for (auto &it : updated_tables) {
		auto &table = it.second.get();
		if (table.HasTransactionUpdates()) {
			return true;
		}
	}
	return false;
}

IcebergTable &IcebergTransactionAlterUpdate::CreateTable(const IcebergEntryId &table_id, IcebergTable &&table) {
	auto &state = transaction.SetTransactionTableState(table_id, std::move(table), IcebergTableStatus::ALIVE);
	auto &created_table = state.GetInfo();
	auto emplace_res = updated_tables.emplace(table_id, created_table);
	if (!emplace_res.second) {
		throw InternalException("Table %s was already created somehow?", table_id.ToString());
	}
	transaction.VerifyAlterUpdateAtomicity(*this);
	return created_table;
}

IcebergTransactionDeleteUpdate::IcebergTransactionDeleteUpdate(IcebergTransaction &transaction, IcebergTable &table)
    : transaction(transaction), deleted_table(table) {
}
IcebergTransactionDeleteUpdate::~IcebergTransactionDeleteUpdate() {
}

IcebergTransactionRenameUpdate::IcebergTransactionRenameUpdate(IcebergTransaction &transaction, IcebergTable &table,
                                                               IcebergTable &new_table, const string &new_name)
    : transaction(transaction), table(table), new_table(new_table), new_name(new_name) {
}
IcebergTransactionRenameUpdate::~IcebergTransactionRenameUpdate() {
}

} // namespace duckdb
