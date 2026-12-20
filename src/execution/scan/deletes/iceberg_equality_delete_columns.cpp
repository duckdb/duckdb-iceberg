#include "execution/scan/iceberg_scan_schema.hpp"
#include "execution/scan/deletes/iceberg_equality_delete_columns.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"

namespace duckdb {

static void ForEachFieldIdRecursive(const vector<MultiFileColumnDefinition> &columns,
                                    const std::function<void(int32_t, const IcebergColumnPath &)> &callback,
                                    IcebergColumnPath &path) {
	for (idx_t column_idx = 0; column_idx < columns.size(); column_idx++) {
		auto &column = columns[column_idx];
		path.push_back(column_idx);
		if (!column.identifier.IsNull()) {
			callback(column.GetIdentifierFieldId(), path);
		}
		ForEachFieldIdRecursive(column.children, callback, path);
		path.pop_back();
	}
}

void IcebergEqualityDeleteColumns::ForEachFieldId(
    const vector<MultiFileColumnDefinition> &columns,
    const std::function<void(int32_t field_id, const IcebergColumnPath &path)> &callback) {
	IcebergColumnPath path;
	ForEachFieldIdRecursive(columns, callback, path);
}

bool IcebergEqualityDeleteColumns::TryGetStructFieldPath(const IcebergTableMetadataSchemas &schemas,
                                                         const IcebergColumnDefinition &field, IcebergFieldPath &path) {
	//! The schema 'field' comes from: the field's type and the fields above it can differ between schemas
	optional_ptr<const IcebergTableSchema> field_schema;
	schemas.ForEachSchema([&](const IcebergTableSchema &schema) {
		if (!field_schema && schema.TryGetColumnByFieldId(NumericCast<idx_t>(field.id)).get() == &field) {
			field_schema = schema;
		}
	});
	if (!field_schema) {
		throw InternalException("Field id %d is not in any table schema", field.id);
	}
	auto column_index = *field_schema->TryGetColumnIndexByFieldId(NumericCast<idx_t>(field.id));
	path.clear();
	path.push_back(*field_schema->columns[column_index.GetPrimaryIndex()]);
	for (auto &child_index : column_index.GetChildIndexes()) {
		auto &parent = path.back().get();
		if (parent.type.id() != LogicalTypeId::STRUCT) {
			return false;
		}
		path.push_back(*parent.GetChild(child_index.GetPrimaryIndex()));
	}
	return true;
}

void IcebergEqualityDeleteColumns::AddField(vector<MultiFileColumnDefinition> &columns, const IcebergFieldPath &path) {
	reference<vector<MultiFileColumnDefinition>> current_columns(columns);
	for (idx_t depth = 0; depth < path.size(); depth++) {
		auto &field = path[depth].get();
		optional_ptr<MultiFileColumnDefinition> column;
		for (auto &existing : current_columns.get()) {
			if (existing.GetIdentifierFieldId() == field.id) {
				column = existing;
				break;
			}
		}
		if (!column) {
			auto new_column = depth + 1 == path.size() ? GetMultiFileColumnDefinition(field)
			                                           : MultiFileColumnDefinition(field.name, field.type);
			//! The names of fields dropped and added again can repeat, the field ids can't
			new_column.name = Identifier(StringUtil::Format("r%d", field.id));
			new_column.identifier = Value::INTEGER(field.id);
			current_columns.get().push_back(std::move(new_column));
			column = current_columns.get().back();
		}
		current_columns = column->children;
	}
}

void IcebergEqualityDeleteColumns::FinalizeColumn(MultiFileColumnDefinition &column) {
	if (column.type.id() == LogicalTypeId::STRUCT) {
		child_list_t<LogicalType> child_types;
		for (auto &child : column.children) {
			FinalizeColumn(child);
			child_types.emplace_back(child.name, child.type);
		}
		column.type = LogicalType::STRUCT(std::move(child_types));
	}
	column.default_expression = ConstantExpression::FromValue(Value(column.type));
}

} // namespace duckdb
