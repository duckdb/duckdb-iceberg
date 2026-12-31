#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/parser/column_definition.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"

#include "rest_catalog/objects/struct_field.hpp"
#include "rest_catalog/objects/primitive_type.hpp"
#include "rest_catalog/objects/type.hpp"
#include "rest_catalog/objects/primitive_type_value.hpp"

namespace duckdb {

struct IcebergColumnDefinition {
public:
	static unique_ptr<IcebergColumnDefinition> ParseStructField(const rest_api_objects::StructField &field);

public:
	//! `unsupported`, if given, is set when the type is valid Iceberg but DuckDB can't read or write it (see below)
	static LogicalType ParsePrimitiveType(const rest_api_objects::PrimitiveType &type,
	                                      optional<string> *unsupported = nullptr);
	static optional<LogicalType> TryParsePrimitiveTypeString(const string &type_str,
	                                                         optional<string> *unsupported = nullptr);
	static LogicalType ParsePrimitiveTypeString(const string &type_str, optional<string> *unsupported = nullptr);
	static Value ParsePrimitiveValue(const LogicalType &type,
	                                 const rest_api_objects::PrimitiveTypeValue &primitive_value);
	bool IsIcebergPrimitiveType() const;
	//! The Iceberg type string of a primitive field: the catalog's own text when there is one
	string IcebergPrimitiveTypeString() const;
	//! This field, or the first field nested in it, that DuckDB can't read or write. `path` gets its path from this
	//! field, e.g. `s.h`.
	optional_ptr<const IcebergColumnDefinition> FindUnsupported(string &path) const;
	//! For a field DuckDB made, not the catalog: write its types in DuckDB's spelling
	void ClearCatalogTypes();

	unique_ptr<IcebergColumnDefinition> Copy() const;
	bool Equals(const IcebergColumnDefinition &other) const;
	void SetWriteDefault(const Value &default_value, idx_t iceberg_version);

public:
	void AddChild(unique_ptr<IcebergColumnDefinition> &&child);
	void RemoveChild(const string &name);
	optional_ptr<const IcebergColumnDefinition> GetChild(const string &name) const;
	optional_ptr<const IcebergColumnDefinition> GetChild(idx_t index) const;
	const vector<unique_ptr<IcebergColumnDefinition>> &GetChildren() const;
	idx_t GetChildCount() const;
	void RewriteType();
	//! Move the child at index 'from' so that it ends up at index 'to'
	void MoveChild(idx_t from, idx_t to);
	//! Move the field at index 'from' of 'fields' so that it ends up at index 'to'
	static void MoveField(vector<unique_ptr<IcebergColumnDefinition>> &fields, idx_t from, idx_t to);

public:
	Value GetInitialDefault() const;

private:
	static LogicalType ParseGeometryType(const string &type_str, optional<string> *unsupported);
	static LogicalType ParseGeographyType(const string &type_str, optional<string> *unsupported);

public:
	int32_t id;
	optional<string> doc;
	string name;
	LogicalType type;
	unique_ptr<Value> initial_default;
	unique_ptr<Value> write_default;
	bool required;
	//! GEOMETRY and GEOGRAPHY: the type string as the catalog has it. Schema changes write it back unchanged, since
	//! DuckDB may spell the CRS differently, or not know it at all (see `unsupported`).
	optional<string> catalog_type;
	//! Why DuckDB can't read or write this field, e.g. a CRS DuckDB's parser rejects. The table still loads; only the
	//! statements that read or write this field are refused.
	optional<string> unsupported;

private:
	optional_ptr<IcebergColumnDefinition> parent;
	vector<unique_ptr<IcebergColumnDefinition>> children;
};

} // namespace duckdb
