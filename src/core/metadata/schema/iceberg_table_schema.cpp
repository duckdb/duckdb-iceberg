#include "core/metadata/schema/iceberg_table_schema.hpp"

#include "catalog/rest/api/iceberg_create_table_request.hpp"
#include "duckdb/common/exception.hpp"
#include "common/iceberg_utils.hpp"
#include "rest_catalog/objects/list.hpp"
#include "catalog/rest/api/iceberg_type.hpp"

namespace duckdb {

namespace {

static Value GetFieldIdValue(const IcebergColumnDefinition &column) {
	auto column_value = Value::BIGINT(column.id);
	if (!column.GetChildCount()) {
		return column_value;
	}
	child_list_t<Value> values;
	values.emplace_back("__duckdb_field_id", std::move(column_value));
	for (idx_t i = 0; i < column.GetChildCount(); i++) {
		auto child = column.GetChild(i);
		values.emplace_back(child->name, GetFieldIdValue(*child));
	}
	return Value::STRUCT(std::move(values));
}

static void ValidateIdentifierField(const IcebergTableSchema &schema, int32_t field_id) {
	auto index = schema.TryGetColumnIndexByFieldId(static_cast<idx_t>(field_id));
	if (!index) {
		throw InvalidConfigurationException("Iceberg identifier field %d does not exist in schema %d", field_id,
		                                    schema.schema_id);
	}
	optional_ptr<const IcebergColumnDefinition> field = schema.columns[index->GetPrimaryIndex()].get();
	for (auto &child_index : index->GetChildIndexes()) {
		if (!field->required || field->type.id() != LogicalTypeId::STRUCT) {
			throw InvalidConfigurationException("Iceberg identifier field %d has ancestor '%s' (field %d), "
			                                    "which must be a required struct",
			                                    field_id, field->name, field->id);
		}
		field = field->GetChild(child_index.GetPrimaryIndex());
	}
	if (!field->required) {
		throw InvalidConfigurationException("Iceberg identifier field %d ('%s') must be required", field_id,
		                                    field->name);
	}
	auto &type = field->type;
	if (type.IsNested() || type.id() == LogicalTypeId::FLOAT || type.id() == LogicalTypeId::DOUBLE ||
	    type.id() == LogicalTypeId::SQLNULL) {
		throw InvalidConfigurationException("Iceberg identifier field %d ('%s') cannot have type %s", field_id,
		                                    field->name, type.ToString());
	}
}

} // namespace

shared_ptr<IcebergTableSchema> IcebergTableSchema::ParseSchema(const rest_api_objects::Schema &schema) {
	auto res = make_shared_ptr<IcebergTableSchema>();
	if (!schema.object_1.schema_id || *schema.object_1.schema_id < 0) {
		throw InvalidConfigurationException("Iceberg schema must have a non-negative 'schema-id'");
	}
	res->schema_id = *schema.object_1.schema_id;
	for (auto &field : schema.struct_type.fields) {
		res->columns.push_back(IcebergColumnDefinition::ParseStructField(*field));
	}
	if (auto &identifier_field_ids = schema.object_1.identifier_field_ids) {
		res->identifier_field_ids = *identifier_field_ids;
	}
	// Reject duplicate IDs before any reader or writer can build an ambiguous field mapping.
	res->GetSourceIdMap();
	for (auto field_id : res->identifier_field_ids) {
		ValidateIdentifierField(*res, field_id);
	}
	return res;
}

static int32_t MaxFieldId(const vector<unique_ptr<IcebergColumnDefinition>> &columns) {
	int32_t result = 0;
	for (auto &column : columns) {
		result = MaxValue(result, column->id);
		result = MaxValue(result, MaxFieldId(column->GetChildren()));
	}
	return result;
}

int32_t IcebergTableSchema::GetMaxFieldId() const {
	return MaxFieldId(columns);
}

rest_api_objects::Schema IcebergTableSchema::ToRESTObject() const {
	JSONWriter writer;
	auto root_object = writer.CreateObject();
	writer.SetRoot(root_object);
	IcebergCreateTableRequest::PopulateSchema(writer, root_object, *this);
	auto schema_json = writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);

	auto parsed_doc = JSONDocument::Parse(schema_json.c_str(), schema_json.size());
	return rest_api_objects::Schema::FromJSON(parsed_doc->GetRoot());
}

void IcebergTableSchema::PopulateSourceIdMap(unordered_map<uint64_t, ColumnIndex> &source_to_column_id,
                                             const vector<unique_ptr<IcebergColumnDefinition>> &columns,
                                             optional_ptr<ColumnIndex> parent) {
	for (idx_t i = 0; i < columns.size(); i++) {
		auto &column = columns[i];

		ColumnIndex new_index;
		if (parent) {
			auto primary = parent->GetPrimaryIndex();
			auto child_indexes = parent->GetChildIndexes();
			child_indexes.push_back(ColumnIndex(i));
			new_index = ColumnIndex(primary, child_indexes);
		} else {
			new_index = ColumnIndex(i);
		}

		PopulateSourceIdMap(source_to_column_id, column->GetChildren(), new_index);
		if (!source_to_column_id.emplace(static_cast<uint64_t>(column->id), std::move(new_index)).second) {
			throw InvalidConfigurationException("Duplicate field id %d in Iceberg schema", column->id);
		}
	}
}

const IcebergColumnDefinition &
IcebergTableSchema::GetFromColumnIndex(const vector<unique_ptr<IcebergColumnDefinition>> &columns,
                                       const ColumnIndex &column_index, idx_t depth) {
	auto &child_indexes = column_index.GetChildIndexes();
	auto &selected_index = depth ? child_indexes[depth - 1] : column_index;

	auto index = selected_index.GetPrimaryIndex();
	if (index >= columns.size()) {
		throw InvalidConfigurationException("ColumnIndex out of bounds for columns (index %d, 'columns' size: %d)",
		                                    index, columns.size());
	}
	auto &column = columns[index];
	if (depth == child_indexes.size()) {
		return *column;
	}
	if (!column->GetChildCount()) {
		throw InvalidConfigurationException(
		    "Expected column to have children, ColumnIndex has a depth of %d, we reached only %d",
		    column_index.ChildIndexCount(), depth);
	}
	return GetFromColumnIndex(column->GetChildren(), column_index, depth + 1);
}

const unordered_map<uint64_t, ColumnIndex> &IcebergTableSchema::GetSourceIdMap() const {
	lock_guard<mutex> guard(source_id_map_lock);
	if (!source_id_map_populated) {
		PopulateSourceIdMap(source_to_column_id, columns, nullptr);
		source_id_map_populated = true;
	}
	return source_to_column_id;
}

optional<ColumnIndex> IcebergTableSchema::TryGetColumnIndexByFieldId(idx_t field_id) const {
	auto &source_to_column_id = GetSourceIdMap();
	auto it = source_to_column_id.find(field_id);
	if (it == source_to_column_id.end()) {
		return std::nullopt;
	}
	return it->second;
}

optional_ptr<const IcebergColumnDefinition> IcebergTableSchema::TryGetColumnByFieldId(idx_t field_id) const {
	auto column_index = TryGetColumnIndexByFieldId(field_id);
	if (!column_index) {
		return nullptr;
	}
	return GetFromColumnIndex(columns, *column_index, 0);
}

const IcebergColumnDefinition &IcebergTableSchema::GetColumnByFieldId(idx_t field_id) const {
	auto column = TryGetColumnByFieldId(field_id);
	if (!column) {
		throw InvalidInputException("Field id %d does not exist in schema with id %d", field_id, schema_id);
	}
	return *column;
}

static void CollectFullNames(const IcebergColumnDefinition &column, const string &parent_name,
                             vector<pair<int32_t, string>> &result) {
	auto full_name = parent_name.empty() ? column.name : parent_name + "." + column.name;
	result.emplace_back(column.id, full_name);
	for (auto &child : column.GetChildren()) {
		CollectFullNames(*child, full_name, result);
	}
}

vector<pair<int32_t, string>> IcebergTableSchema::GetFullNames() const {
	vector<pair<int32_t, string>> result;
	for (auto &column : columns) {
		CollectFullNames(*column, string(), result);
	}
	return result;
}

string IcebergTableSchema::GetFullColumnName(idx_t field_id) const {
	for (auto &field : GetFullNames()) {
		if (static_cast<idx_t>(field.first) == field_id) {
			return field.second;
		}
	}
	throw InvalidInputException("Field id %d does not exist in schema with id %d", field_id, schema_id);
}

static constexpr const char *ROW_ID_NAME = "_row_id";
static constexpr const char *SEQUENCE_NUMBER_NAME = "_last_updated_sequence_number";

static void VerifyRowLineageNames(optional_ptr<const IcebergColumnDefinition> row_id,
                                  optional_ptr<const IcebergColumnDefinition> sequence_number) {
	if (row_id && sequence_number) {
		throw BinderException("Table columns \"%s\" and \"%s\" conflict with Iceberg row lineage columns. "
		                      "Rename them with ALTER TABLE ... RENAME COLUMN.",
		                      row_id->name, sequence_number->name);
	}
	auto conflict = row_id ? row_id : sequence_number;
	if (conflict) {
		throw BinderException("Table column \"%s\" conflicts with an Iceberg row lineage column. "
		                      "Rename it with ALTER TABLE ... RENAME COLUMN \"%s\" TO ...",
		                      conflict->name, conflict->name);
	}
}

void IcebergTableSchema::VerifyRowLineageRead(const vector<ColumnIndex> &column_ids) const {
	optional_ptr<const IcebergColumnDefinition> row_id, sequence_number;
	for (auto &column_id : column_ids) {
		auto index = column_id.GetPrimaryIndex();
		if (index >= columns.size()) {
			continue;
		}
		// The schema gives the stored name even when SQL supplies a column alias.
		auto &column = *columns[index];
		if (StringUtil::CIEquals(column.name, ROW_ID_NAME)) {
			row_id = column;
		} else if (StringUtil::CIEquals(column.name, SEQUENCE_NUMBER_NAME)) {
			sequence_number = column;
		}
	}
	VerifyRowLineageNames(row_id, sequence_number);
}

void IcebergTableSchema::VerifyRowLineageWrite(bool writes_row_id, bool writes_sequence_number) const {
	auto row_id = writes_row_id ? GetFromPath({ROW_ID_NAME}, nullptr) : nullptr;
	auto sequence_number = writes_sequence_number ? GetFromPath({SEQUENCE_NUMBER_NAME}, nullptr) : nullptr;
	VerifyRowLineageNames(row_id, sequence_number);
}

optional_ptr<const IcebergColumnDefinition>
IcebergTableSchema::GetFromPath(const vector<Identifier> &path, optional_ptr<optional_idx> name_offset) const {
	D_ASSERT(!path.empty());

	optional_ptr<const IcebergColumnDefinition> result;
	for (idx_t i = 0; i < columns.size(); i++) {
		auto &column = *columns[i];
		if (column.name != path[0]) {
			continue;
		}
		result = column;
	}
	if (!result) {
		return nullptr;
	}
	reference<const IcebergColumnDefinition> res(*result);
	for (idx_t i = 1; i < path.size(); i++) {
		auto &column = res.get();
		if (column.type.id() == LogicalTypeId::VARIANT) {
			if (name_offset) {
				*name_offset = i;
				return column;
			}
			throw InvalidInputException(
			    "Column path %s points to child of variant column %s - but no name_offset is provided",
			    StringUtil::Join(IdentifiersToStrings(path), "."), res.get().name);
		}
		auto next_child = column.GetChild(path[i].GetIdentifierName());
		if (!next_child) {
			return nullptr;
		}
		res = *next_child;
	}
	return res.get();
}

optional_ptr<IcebergColumnDefinition> IcebergTableSchema::GetMutableFromPath(const vector<Identifier> &path,
                                                                             optional_ptr<optional_idx> names_offset) {
	auto res = GetFromPath(path, names_offset);
	if (!res) {
		return nullptr;
	}
	InvalidateSourceIdMap();
	auto &col = *res;
	return const_cast<IcebergColumnDefinition &>(col);
}

void IcebergTableSchema::InvalidateSourceIdMap() {
	lock_guard<mutex> guard(source_id_map_lock);
	source_to_column_id.clear();
	source_id_map_populated = false;
}

shared_ptr<IcebergTableSchema> IcebergTableSchema::Copy() const {
	auto res = make_shared_ptr<IcebergTableSchema>();
	res->schema_id = schema_id;
	res->last_column_id = last_column_id;
	res->identifier_field_ids = identifier_field_ids;
	for (auto &column : columns) {
		res->columns.push_back(column->Copy());
	}
	return res;
}

shared_ptr<IcebergTableSchema> IcebergTableSchema::RemoveColumn(const string &name, optional_idx &column_id) const {
	auto res = make_shared_ptr<IcebergTableSchema>();
	res->schema_id = schema_id;
	res->last_column_id = last_column_id;
	res->identifier_field_ids = identifier_field_ids;
	for (auto &column : columns) {
		if (column->name == name) {
			column_id = column->id;
			continue;
		}
		res->columns.push_back(column->Copy());
	}
	return res;
}

//! The position of 'field' in 'fields'. Fields are matched on their field id, so 'field' can come from another copy of
//! the schema
static optional_idx FieldIndex(const vector<unique_ptr<IcebergColumnDefinition>> &fields,
                               const IcebergColumnDefinition &field) {
	for (idx_t i = 0; i < fields.size(); i++) {
		if (fields[i]->id == field.id) {
			return i;
		}
	}
	return optional_idx();
}

void IcebergTableSchema::MoveColumn(const vector<Identifier> &path, IcebergColumnMove move,
                                    const vector<Identifier> &reference_path) {
	auto path_name = StringUtil::Join(IdentifiersToStrings(path), ".");
	auto column = GetFromPath(path, nullptr);
	if (!column) {
		throw InvalidInputException("Cannot move missing column: %s", path_name);
	}
	optional_ptr<const IcebergColumnDefinition> reference;
	if (move != IcebergColumnMove::FIRST) {
		auto direction = move == IcebergColumnMove::BEFORE ? "before" : "after";
		reference = GetFromPath(reference_path, nullptr);
		if (!reference) {
			throw InvalidInputException("Cannot move %s %s missing column: %s", path_name, direction,
			                            StringUtil::Join(IdentifiersToStrings(reference_path), "."));
		}
		if (reference->id == column->id) {
			throw InvalidInputException("Cannot move %s %s itself", path_name, direction);
		}
	}

	//! The siblings of the column: the fields of the struct that holds it, or the columns of the table
	optional_ptr<IcebergColumnDefinition> parent;
	if (path.size() > 1) {
		parent = GetMutableFromPath(vector<Identifier>(path.begin(), path.end() - 1), nullptr);
		if (parent->type.id() != LogicalTypeId::STRUCT) {
			throw InvalidInputException("Cannot move %s: its parent is not a struct (type: %s)", path_name,
			                            parent->type.ToString());
		}
	}
	auto &siblings = parent ? parent->GetChildren() : columns;
	auto from = FieldIndex(siblings, *column).GetIndex();
	idx_t to = 0;
	if (reference) {
		auto reference_index = FieldIndex(siblings, *reference);
		if (!reference_index.IsValid()) {
			throw InvalidInputException("Cannot move %s to a different struct", path_name);
		}
		//! Where the reference stands once the column is taken out
		auto position = reference_index.GetIndex() > from ? reference_index.GetIndex() - 1 : reference_index.GetIndex();
		to = move == IcebergColumnMove::BEFORE ? position : position + 1;
	}
	if (parent) {
		parent->MoveChild(from, to);
	} else {
		IcebergColumnDefinition::MoveField(columns, from, to);
	}
	InvalidateSourceIdMap();
}

const LogicalType &IcebergTableSchema::GetColumnTypeFromFieldId(idx_t field_id) const {
	return GetColumnByFieldId(field_id).type;
}

void IcebergTableSchema::GetColumnNamesAndTypes(vector<string> &names, vector<LogicalType> &types) const {
	names.reserve(columns.size());
	types.reserve(columns.size());
	for (auto &column_p : columns) {
		auto &column = *column_p;
		names.push_back(column.name);
		types.push_back(column.type);
	}
}

void IcebergTableSchema::GetFieldIdValues(child_list_t<Value> &values) const {
	for (auto &column : columns) {
		values.emplace_back(column->name, GetFieldIdValue(*column));
	}
}

Value IcebergTableSchema::GetFieldIds() const {
	child_list_t<Value> values;
	GetFieldIdValues(values);
	return Value::STRUCT(std::move(values));
}

bool IcebergTableSchema::Equals(const IcebergTableSchema &other) const {
	if (columns.size() != other.columns.size()) {
		return false;
	}
	for (idx_t i = 0; i < columns.size(); i++) {
		auto &a = *columns[i];
		auto &b = *other.columns[i];

		if (!a.Equals(b)) {
			return false;
		}
	}
	if (identifier_field_ids.size() != other.identifier_field_ids.size()) {
		return false;
	}
	for (idx_t i = 0; i < identifier_field_ids.size(); i++) {
		if (identifier_field_ids[i] != other.identifier_field_ids[i]) {
			return false;
		}
	}

	return true;
}

} // namespace duckdb
