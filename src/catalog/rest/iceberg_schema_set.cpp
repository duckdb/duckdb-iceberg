#include "catalog/rest/iceberg_schema_set.hpp"

#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/catalog/catalog.hpp"

#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/iceberg_request_executor.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"

namespace duckdb {

IcebergSchemaSet::IcebergSchemaSet(Catalog &catalog) : catalog(catalog) {
}

optional_ptr<CatalogEntry> IcebergSchemaSet::GetEntry(ClientContext &context, const string &name,
                                                      OnEntryNotFound if_not_found, bool list_if_unpinned) {
	annotated_lock_guard<annotated_mutex> l(entry_lock);
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);

	if (name.empty()) {
		return nullptr;
	}

	// Transaction-local creations take precedence over catalog entries with the same name, and over a drop of the
	// schema earlier in the transaction: the schema was dropped and created again.
	auto created_schema = iceberg_transaction.created_schemas.GetEntry(name);
	if (created_schema) {
		return created_schema.get();
	}

	// If the schema was deleted in this transaction, treat it as non-existent
	if (iceberg_transaction.deleted_schemas.count(name)) {
		if (if_not_found == OnEntryNotFound::RETURN_NULL) {
			return nullptr;
		}
		throw CatalogException("Schema '%s' does not exist", name);
	}

	// Maintenance needs the namespace components reported by the catalog unless this transaction already has them.
	if (list_if_unpinned && !iceberg_transaction.schemas.count(name)) {
		LoadEntriesInternal(context);
	}

	// Track explicit lookups even when a discovery scan already pinned the schema.
	auto verify_existence = iceberg_transaction.looked_up_entries.insert(name).second;
	// Return an entry already referenced by this transaction directly.
	auto transaction_entry = iceberg_transaction.schemas.find(name);
	if (transaction_entry != iceberg_transaction.schemas.end()) {
		if (transaction_entry->second->DoesExist()) {
			return transaction_entry->second.get();
		}
		return nullptr;
	}

	auto entry = entries.find(name);
	if (entry != entries.end()) {
		iceberg_transaction.schemas.emplace(name, entry->second);
		if (entry->second->DoesExist()) {
			return entry->second.get();
		}
		return nullptr;
	}
	if (!verify_existence) {
		if (if_not_found == OnEntryNotFound::RETURN_NULL) {
			return nullptr;
		}
		throw CatalogException("Iceberg namespace by the name of '%s' does not exist", name);
	}
	if (entry == entries.end()) {
		auto default_schema = ic_catalog.GetDefaultSchema();
		auto lookup_name = Identifier(name);
		if (lookup_name == default_schema) {
			// Verify the default schema does exist
			auto &backend = ic_catalog.GetBackend();
			if (!backend.NamespaceExists(context, backend.ParseNamespace(name))) {
				if (if_not_found == OnEntryNotFound::RETURN_NULL) {
					return nullptr;
				}
				if (lookup_name == default_schema) {
					throw CatalogException(
					    "default namespace '%s' does not exist in this Iceberg catalog - create it, or attach "
					    "with DEFAULT_SCHEMA '<namespace>'",
					    name);
				}
				throw CatalogException("Iceberg namespace by the name of '%s' does not exist", name);
			}
		}
		// assume schema exists to avoid extra roundtrip
		auto schema_entry = MakeEntryInternal(iceberg_transaction, ic_catalog.GetBackend().ParseNamespace(name).levels);
		auto inserted_entry = CreateEntryInternal(std::move(schema_entry));
		iceberg_transaction.schemas.emplace(name, inserted_entry);
		return inserted_entry.get();
	}
	iceberg_transaction.schemas.emplace(name, entry->second);
	return entry->second.get();
}

void IcebergSchemaSet::Scan(ClientContext &context, const std::function<void(CatalogEntry &)> &callback) {
	auto schema_entries = GetEntries(context);
	for (auto &entry : schema_entries) {
		callback(*entry);
	}
}

vector<shared_ptr<IcebergSchemaEntry>> IcebergSchemaSet::GetEntries(ClientContext &context) {
	annotated_lock_guard<annotated_mutex> l(entry_lock);
	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);
	LoadEntriesInternal(context);
	vector<shared_ptr<IcebergSchemaEntry>> result;
	result.reserve(entries.size() + iceberg_transaction.created_schemas.Size());
	for (auto &entry : entries) {
		if (iceberg_transaction.deleted_schemas.count(entry.first) ||
		    iceberg_transaction.created_schemas.Contains(entry.first)) {
			continue;
		}
		auto transaction_entry = iceberg_transaction.schemas.find(entry.first);
		if (transaction_entry == iceberg_transaction.schemas.end()) {
			transaction_entry = iceberg_transaction.schemas.emplace(entry.first, entry.second).first;
		}
		if (transaction_entry->second->DoesExist()) {
			result.push_back(transaction_entry->second);
		}
	}
	for (auto &created_schema : iceberg_transaction.created_schemas) {
		result.push_back(created_schema.second.entry);
	}
	return result;
}

void IcebergSchemaSet::AddEntry(const string &name, shared_ptr<IcebergSchemaEntry> entry) {
	D_ASSERT(entry);
	annotated_lock_guard<annotated_mutex> l(entry_lock);
	entries[name] = std::move(entry);
}

void IcebergSchemaSet::RemoveEntry(const string &name, bool dropped) {
	annotated_lock_guard<annotated_mutex> l(entry_lock);
	entries.erase(name);
	if (dropped) {
		namespace_oids.erase(name);
	}
}

shared_ptr<IcebergSchemaEntry> IcebergSchemaSet::MakeEntry(ClientContext &context, vector<string> namespace_items) {
	annotated_lock_guard<annotated_mutex> l(entry_lock);
	return MakeEntryInternal(IcebergTransaction::Get(context, catalog), std::move(namespace_items));
}

shared_ptr<IcebergSchemaEntry> IcebergSchemaSet::MakeEntryInternal(IcebergTransaction &transaction,
                                                                   vector<string> namespace_items) {
	CreateSchemaInfo info;
	info.internal = false;
	shared_ptr<IcebergSchemaEntry> parent;
	// a namespace is named by its last level and reaches the other levels through its parent
	Identifier name(namespace_items.back());
	if (namespace_items.size() > 1) {
		vector<string> parent_items(namespace_items.begin(), namespace_items.end() - 1);
		auto parent_key = StringUtil::Join(parent_items, IcebergSchemaEntry::NAMESPACE_DELIMITER);
		parent = transaction.created_schemas.GetSharedEntry(parent_key);
		if (!parent) {
			auto transaction_parent = transaction.schemas.find(parent_key);
			auto catalog_parent = entries.find(parent_key);
			if (transaction_parent != transaction.schemas.end()) {
				parent = transaction_parent->second;
			} else if (catalog_parent != entries.end()) {
				parent = catalog_parent->second;
			} else {
				parent = MakeEntryInternal(transaction, std::move(parent_items));
			}
		}
	}
	info.SetQualifiedName(QualifiedName(info.GetQualifiedName().Catalog(), name, info.GetQualifiedName().Name()));
	// Rolled-back schema creates and their implicit ancestors need no permanent reservation.
	if (namespace_oids.size() >= next_oid_cleanup) {
		for (auto it = namespace_oids.begin(); it != namespace_oids.end();) {
			if (it->second.expired()) {
				it = namespace_oids.erase(it);
			} else {
				++it;
			}
		}
		next_oid_cleanup = MaxValue<idx_t>(64, namespace_oids.size() * 2);
	}
	auto &namespace_oid = namespace_oids[StringUtil::Join(namespace_items, IcebergSchemaEntry::NAMESPACE_DELIMITER)];
	return make_shared_ptr<IcebergSchemaEntry>(catalog, info, std::move(namespace_items), std::move(parent),
	                                           namespace_oid);
}

void IcebergSchemaSet::LoadEntriesInternal(ClientContext &context) {
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	auto &iceberg_transaction = IcebergTransaction::Get(context, catalog);
	bool schema_listed = iceberg_transaction.called_list_schemas;
	if (schema_listed) {
		return;
	}
	// The local executor drains on scope exit; the task retains its result storage until it finishes.
	IcebergRequestExecutor executor(context, ic_catalog.GetBackend());
	auto result = executor.Schedule(IcebergListNamespacesOp {IcebergNamespace()});
	auto schemas = executor.WaitAndTakeResult(*result);
	if (context.IsInterrupted()) {
		throw InterruptException();
	}
	ApplyListResult(iceberg_transaction, std::move(schemas));
	iceberg_transaction.called_list_schemas = true;
}

void IcebergSchemaSet::ApplyListResult(IcebergTransaction &transaction, vector<IcebergNamespace> schemas) {
	// parents first, so that a nested namespace links to the entry of its parent
	std::stable_sort(schemas.begin(), schemas.end(), [](const IcebergNamespace &lhs, const IcebergNamespace &rhs) {
		return lhs.levels.size() < rhs.levels.size();
	});
	for (auto &schema : schemas) {
		if (schema.levels.empty() ||
		    std::any_of(schema.levels.begin(), schema.levels.end(), [](const string &item) { return item.empty(); })) {
			throw InvalidConfigurationException("Iceberg catalog returned an empty namespace name");
		}
		CreateEntryInternal(MakeEntryInternal(transaction, std::move(schema.levels)));
	}
}

shared_ptr<IcebergSchemaEntry> IcebergSchemaSet::CreateEntryInternal(shared_ptr<IcebergSchemaEntry> entry) {
	auto name = entry->GetNamespaceKey();
	if (name.empty()) {
		throw InternalException("IcebergSchemaSet::CreateEntry called with empty name");
	}
	auto existing_entry = entries.find(name);
	if (existing_entry == entries.end()) {
		return entries.emplace(name, std::move(entry)).first->second;
	}
	if (!existing_entry->second->DoesExist()) {
		existing_entry->second = std::move(entry);
	}
	return existing_entry->second;
}

} // namespace duckdb
