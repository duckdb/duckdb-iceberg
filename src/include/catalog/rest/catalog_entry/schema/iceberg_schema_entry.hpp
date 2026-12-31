
#pragma once

#include "catalog/iceberg_entry_id.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/enums/on_entry_not_found.hpp"
#include "duckdb/common/string_util.hpp"

#include "catalog/rest/api/catalog_api.hpp"
#include "catalog/rest/iceberg_table_set.hpp"

namespace duckdb {
class IcebergTransaction;
struct IRCAPISchema;

class IcebergSchemaEntry : public SchemaCatalogEntry {
public:
	IcebergSchemaEntry(Catalog &catalog, CreateSchemaInfo &info, vector<string> namespace_items,
	                   shared_ptr<IcebergSchemaEntry> parent, weak_ptr<const idx_t> &namespace_oid);
	~IcebergSchemaEntry() override;

	//! The levels of the namespace this schema represents
	vector<string> namespace_items;

public:
	//! Fold the name, check columns/constraints and resolve conflicts without staging a create or replacement.
	//! This does not validate table properties or reserve the name. False means IGNORE_ON_CONFLICT.
	//! CreateTable repeats these checks before staging changes.
	bool CheckCreateTable(CatalogTransaction &transaction, ClientContext &context, BoundCreateTableInfo &info,
	                      optional_ptr<IcebergTable> &replacement_table);
	optional_ptr<CatalogEntry> CreateTable(CatalogTransaction transaction, BoundCreateTableInfo &info) override;
	optional_ptr<CatalogEntry> CreateTable(CatalogTransaction &transaction, ClientContext &context,
	                                       BoundCreateTableInfo &info);
	optional_ptr<CatalogEntry> CreateFunction(CatalogTransaction transaction, CreateFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
	                                       TableCatalogEntry &table) override;
	optional_ptr<CatalogEntry> CreateView(CatalogTransaction transaction, CreateViewInfo &info) override;
	optional_ptr<CatalogEntry> CreateSequence(CatalogTransaction transaction, CreateSequenceInfo &info) override;
	optional_ptr<CatalogEntry> CreateTableFunction(CatalogTransaction transaction,
	                                               CreateTableFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateCopyFunction(CatalogTransaction transaction,
	                                              CreateCopyFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreatePragmaFunction(CatalogTransaction transaction,
	                                                CreatePragmaFunctionInfo &info) override;
	optional_ptr<CatalogEntry> CreateCollation(CatalogTransaction transaction, CreateCollationInfo &info) override;
	optional_ptr<CatalogEntry> CreateType(CatalogTransaction transaction, CreateTypeInfo &info) override;
	void Alter(CatalogTransaction transaction, AlterInfo &info) override;
	//! Move a column or struct field of 'table' among its siblings (iceberg_move_column). Returns the schema id that
	//! was current before the move and the one that is current after it
	pair<int32_t, int32_t> MoveColumn(ClientContext &context, IcebergTableSchemaVersion &table,
	                                  const vector<Identifier> &column_path, IcebergColumnMove move,
	                                  const vector<Identifier> &reference_path);
	void Scan(ClientContext &context, CatalogType type, const std::function<void(CatalogEntry &)> &callback) override;
	void Scan(ClientContext &context, SchemaScanInfo &info) override;
	void Scan(CatalogType type, const std::function<void(CatalogEntry &)> &callback) override;
	void DropEntry(ClientContext &context, DropInfo &info) override;
	void DropEntry(ClientContext &context, DropInfo &info, bool delete_entry = false);
	optional_ptr<CatalogEntry> LookupEntry(CatalogTransaction transaction, const EntryLookupInfo &lookup_info) override;
	bool HandleCreateConflict(CatalogTransaction &transaction, CatalogType catalog_type, const string &entry_name,
	                          OnCreateConflict on_conflict, optional_ptr<IcebergTable> &replacement_table);
	bool DoesExist() const {
		return exists;
	}
	//! Delimiter between namespace levels in a DuckDB schema name.
	static constexpr char NAMESPACE_DELIMITER[] = ".";
	//! The levels joined with '.': the key of this namespace in the schema set and in transaction state
	string GetNamespaceKey() const {
		return StringUtil::Join(namespace_items, NAMESPACE_DELIMITER);
	}

	IcebergEntryId GetEntryId(const string &name) const {
		return {namespace_items, name};
	}

private:
	IcebergTableSet &GetCatalogSet(CatalogType type);
	// does the schema actually exist? default is true, but this is set to false
	// when a verify schema request is made.
	bool exists;
	//! Keeps the parent namespace's entry alive
	shared_ptr<IcebergSchemaEntry> parent;
	//! Transaction-local entries and implicit ancestors share only their DuckDB object identifier.
	shared_ptr<const idx_t> namespace_oid;

public:
	IcebergTableSet tables;
};

//! 'is_alter' is false when the schema is that of a replacement of the table (CREATE OR REPLACE): an ALTER is verified
//! against the table's partition spec, sort order and identifier fields, and moves the schema-dependent properties
void IntroduceNewSchema(ClientContext &context, IcebergTable &updated_table, IcebergTransactionData &transaction_data,
                        shared_ptr<IcebergTableSchema> new_schema, bool is_alter = true);

} // namespace duckdb
