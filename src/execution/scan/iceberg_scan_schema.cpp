#include "execution/scan/iceberg_scan_schema.hpp"
#include "core/metadata/schema/iceberg_column_definition.hpp"
#include "common/iceberg_default.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/function/scalar/struct_functions.hpp"

namespace duckdb {

MultiFileColumnDefinition GetMultiFileColumnDefinition(const IcebergColumnDefinition &field) {
	MultiFileColumnDefinition column(field.name, field.type);
	column.default_expression = ConstantExpression::FromValue(field.GetInitialDefault());
	column.identifier = Value::INTEGER(field.id);
	for (auto &child : field.GetChildren()) {
		column.children.push_back(GetMultiFileColumnDefinition(*child));
	}
	if (field.type.id() == LogicalTypeId::MAP) {
		column.children[0].default_expression.reset();
	}
	return column;
}

//! The field DuckDB can't read that the scan selects in `column` (through `index`); `path` gets its path
static optional_ptr<const IcebergColumnDefinition> SelectedUnsupported(const IcebergColumnDefinition &column,
                                                                       const ColumnIndex &index, string &path) {
	string found_path;
	auto found = column.FindUnsupported(found_path);
	if (!found) {
		return nullptr;
	}
	if (column.unsupported || !index.HasChildren() || column.type.id() != LogicalTypeId::STRUCT) {
		path = found_path;
		return found;
	}
	auto &children = column.GetChildren();
	for (auto &child_index : index.GetChildIndexes()) {
		for (idx_t i = 0; i < children.size(); i++) {
			auto &child = *children[i];
			const bool selected = child_index.HasPrimaryIndex() ? child_index.GetPrimaryIndex() == i
			                                                    : child.name == child_index.GetFieldName();
			if (!selected) {
				continue;
			}
			auto result = SelectedUnsupported(child, child_index, path);
			if (result) {
				path = column.name + "." + path;
				return result;
			}
		}
	}
	return nullptr;
}

void ThrowIfScanReadsUnsupported(const vector<unique_ptr<IcebergColumnDefinition>> &columns,
                                 const vector<ColumnIndex> &column_ids) {
	for (auto &column_id : column_ids) {
		if (column_id.IsVirtualColumn() || column_id.GetPrimaryIndex() >= columns.size()) {
			continue;
		}
		string path;
		auto field = SelectedUnsupported(*columns[column_id.GetPrimaryIndex()], column_id, path);
		if (field) {
			throw NotImplementedException("Reading field \"%s\" is not supported: %s", path, *field->unsupported);
		}
	}
}

} // namespace duckdb
