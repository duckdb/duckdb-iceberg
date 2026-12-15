
#pragma once

#include "catalog/rest/catalog_entry/table/iceberg_table_selector.hpp"

#include "catalog/rest/api/catalog_api.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "planning/snapshot/iceberg_snapshot_lookup.hpp"

namespace duckdb {

struct IcebergTable;

class IcebergTableSchemaVersion : public TableCatalogEntry {
public:
	IcebergTableSchemaVersion(IcebergTable &table_info, Catalog &catalog, SchemaCatalogEntry &schema,
	                          CreateTableInfo &info, optional_idx schema_id);

	static virtual_column_map_t VirtualColumns(int32_t iceberg_version);
	virtual_column_map_t GetVirtualColumns() const override;
	vector<column_t> GetRowIdColumns() const override;

public:
	const ColumnList &GetColumns() const override;

	unique_ptr<BaseStatistics> GetStatistics(ClientContext &context, column_t column_id) override;
	void PrepareIcebergScanFromEntry(ClientContext &context) const;
	TableFunction GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) override;
	TableFunction GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data,
	                              const EntryLookupInfo &lookup) override;
	TableStorageInfo GetStorageInfo(ClientContext &context) override;

	LogicalType GetExpectedTypeForInsert(const ColumnDefinition &column) const override;
	unique_ptr<Expression> GetDefaultExpressionForColumn(ClientContext &context, const LogicalType &input_type,
	                                                     const LogicalType &result_type, ColumnBinding binding,
	                                                     const Expression &constant_value) const override;

	void BindUpdateConstraints(Binder &binder, LogicalGet &get, LogicalProjection &proj, LogicalUpdate &update,
	                           ClientContext &context) override;

protected:
	ColumnList columns;

public:
	IcebergTable &table_info;
	//! 'schema_id' used to create the entry, or invalid if this is a dummy
	optional_idx schema_id;
	//! For an entry of a Spark selector such as 't.branch_x': the selector and the snapshot it reads
	optional<IcebergTableSelector> selector;
	optional<IcebergSnapshotLookup> ref_lookup;

	//! The snapshot a scan of this entry reads: the entry's ref, the AT clause or the current snapshot
	IcebergSnapshotLookup GetSnapshotLookup(optional_ptr<BoundAtClause> at) const;
	//! Throws if this entry can't be the target of a write, such as a tag
	void VerifyWriteTarget() const;
	//! The name that binds this entry, with its selector
	QualifiedName GetLookupName() const;
};

} // namespace duckdb
