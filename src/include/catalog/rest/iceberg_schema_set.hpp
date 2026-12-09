
#pragma once

#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/thread_annotation.hpp"
#include "duckdb/common/vector.hpp"

#include "catalog/iceberg_catalog_types.hpp"
#include "catalog/rest/api/catalog_api.hpp"
#include "catalog_entry/schema/iceberg_schema_entry.hpp"

namespace duckdb {
struct CreateSchemaInfo;

class IcebergSchemaSet {
public:
	explicit IcebergSchemaSet(Catalog &catalog);

public:
	optional_ptr<CatalogEntry> GetEntry(ClientContext &context, const string &name, OnEntryNotFound if_not_found,
	                                    bool list_if_unpinned = false);
	void Scan(ClientContext &context, const std::function<void(CatalogEntry &)> &callback);
	vector<shared_ptr<IcebergSchemaEntry>> GetEntries(ClientContext &context);
	//! Create an entry for the given namespace without adding it to the set
	shared_ptr<IcebergSchemaEntry> MakeEntry(ClientContext &context, vector<string> namespace_items);
	void AddEntry(const string &name, shared_ptr<IcebergSchemaEntry> entry);
	void RemoveEntry(const string &name, bool dropped);

protected:
	void LoadEntriesInternal(ClientContext &context) DUCKDB_REQUIRES(entry_lock);
	shared_ptr<IcebergSchemaEntry> MakeEntryInternal(IcebergTransaction &transaction, vector<string> namespace_items)
	    DUCKDB_REQUIRES(entry_lock);
	shared_ptr<IcebergSchemaEntry> CreateEntryInternal(shared_ptr<IcebergSchemaEntry> entry)
	    DUCKDB_REQUIRES(entry_lock);

public:
	Catalog &catalog;

private:
	void ApplyListResult(IcebergTransaction &transaction, vector<IcebergNamespace> schemas) DUCKDB_REQUIRES(entry_lock);
	annotated_mutex entry_lock;
	unordered_map<string, shared_ptr<IcebergSchemaEntry>> entries DUCKDB_GUARDED_BY(entry_lock);
	//! Includes implicit ancestors without making them visible in a listing or sharing uncommitted schema contents.
	unordered_map<string, weak_ptr<const idx_t>> namespace_oids DUCKDB_GUARDED_BY(entry_lock);
	idx_t next_oid_cleanup DUCKDB_GUARDED_BY(entry_lock) = 64;
};

} // namespace duckdb
