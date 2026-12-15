#pragma once

#include <variant>

#include "duckdb/common/constants.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"

namespace duckdb {

class IcebergTransaction;

//! Update a table with a regular alter
struct IcebergTransactionAlterUpdate {
public:
	IcebergTransactionAlterUpdate(IcebergTransaction &transaction);
	~IcebergTransactionAlterUpdate();

public:
	IcebergTable &CreateTable(const IcebergEntryId &table_id, IcebergTable &&table);
	IcebergTable &GetOrInitializeTable(ClientContext &context, const IcebergTable &table,
	                                   int32_t max_version = MAX_ICEBERG_WRITE_VERSION);
	//! GetOrInitializeTable for a data change of 'entry'. For Spark's 't.branch_x', the changes commit to branch 'x'.
	IcebergTable &GetOrInitializeWriteTable(ClientContext &context, const IcebergTableSchemaVersion &entry,
	                                        int32_t max_version = MAX_ICEBERG_WRITE_VERSION);
	bool HasUpdates() const;

public:
	IcebergTransaction &transaction;
	//! All the tables touched in this atomic block
	unordered_map<IcebergEntryId, reference<IcebergTable>, IcebergEntryIdHash> updated_tables;
	//! False while staging or after rejection, unknown during submission, true once accepted.
	optional<bool> published;
};

//! Drop a table
struct IcebergTransactionDeleteUpdate {
public:
	IcebergTransactionDeleteUpdate(IcebergTransaction &transaction, IcebergTable &table);
	~IcebergTransactionDeleteUpdate();

public:
	IcebergTransaction &transaction;
	reference<IcebergTable> deleted_table;
};

//! Rename a table
struct IcebergTransactionRenameUpdate {
public:
	IcebergTransactionRenameUpdate(IcebergTransaction &transaction, IcebergTable &table, IcebergTable &new_table,
	                               const string &new_name);
	~IcebergTransactionRenameUpdate();

public:
	IcebergTransaction &transaction;
	reference<IcebergTable> table;
	reference<IcebergTable> new_table;
	string new_name;
};

using IcebergTransactionUpdate = std::variant<std::monostate, IcebergTransactionAlterUpdate,
                                              IcebergTransactionDeleteUpdate, IcebergTransactionRenameUpdate>;

} // namespace duckdb
