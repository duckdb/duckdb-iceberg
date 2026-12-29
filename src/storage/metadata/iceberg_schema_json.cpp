#include "storage/metadata/iceberg_schema_json.hpp"
#include "common/iceberg_type.hpp"
#include "common/iceberg_constants.hpp"
#include "common/iceberg_decimal.hpp"
#include "common/iceberg_fixed_type.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/parser/column_definition.hpp"
#include "duckdb/common/types/geometry_crs.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "rest_catalog/objects/list_type.hpp"
#include "rest_catalog/objects/map_type.hpp"
#include "rest_catalog/objects/struct_type.hpp"
#include "rest_catalog/objects/struct_field.hpp"
#include "rest_catalog/objects/type.hpp"

namespace duckdb {

static string ConvertBlobDefault(const string_t &str) {
	string result;
	result.resize(str.GetSize() * 2);
	idx_t str_idx = 0;
	auto data = str.GetData();
	auto len = str.GetSize();
	for (idx_t i = 0; i < len; i++) {
		auto byte_a = (data[i] >> 4) & 0x0F;
		auto byte_b = data[i] & 0x0F;
		D_ASSERT(byte_a >= 0 && byte_a < 16);
		D_ASSERT(byte_b >= 0 && byte_b < 16);
		// non-ascii characters are rendered as hexadecimal (e.g. \x00)
		result[str_idx++] = Blob::HEX_TABLE[byte_a];
		result[str_idx++] = Blob::HEX_TABLE[byte_b];
	}
	return result;
}

JSONMutableValue IcebergSchemaJSON::PrimitiveTypeValueToJSON(JSONWriter &writer,
                                                             const rest_api_objects::PrimitiveTypeValue &value) {
	if (value.boolean_type_value) {
		return writer.CreateBoolean(value.boolean_type_value->value);
	} else if (value.long_type_value) {
		return writer.CreateSignedInteger(value.long_type_value->value);
	} else if (value.integer_type_value) {
		return writer.CreateSignedInteger(value.integer_type_value->value);
	} else if (value.double_type_value) {
		return writer.CreateDouble(value.double_type_value->value);
	} else if (value.float_type_value) {
		return writer.CreateDouble(value.float_type_value->value);
	} else if (value.decimal_type_value) {
		auto &str = value.decimal_type_value->value;
		return writer.CreateString(str);
	} else if (value.string_type_value) {
		auto &str = value.string_type_value->value;
		return writer.CreateString(str);
	} else if (value.uuidtype_value) {
		auto &str = value.uuidtype_value->value;
		return writer.CreateString(str);
	} else if (value.date_type_value) {
		auto &str = value.date_type_value->value;
		return writer.CreateString(str);
	} else if (value.time_type_value) {
		auto &str = value.time_type_value->value;
		return writer.CreateString(str);
	} else if (value.timestamp_type_value) {
		auto &str = value.timestamp_type_value->value;
		return writer.CreateString(str);
	} else if (value.timestamp_tz_type_value) {
		auto &str = value.timestamp_tz_type_value->value;
		return writer.CreateString(str);
	} else if (value.timestamp_nano_type_value) {
		auto &str = value.timestamp_nano_type_value->value;
		return writer.CreateString(str);
	} else if (value.timestamp_tz_nano_type_value) {
		auto &str = value.timestamp_tz_nano_type_value->value;
		return writer.CreateString(str);
	} else if (value.fixed_type_value) {
		auto &str = value.fixed_type_value->value;
		return writer.CreateString(str);
	} else if (value.binary_type_value) {
		auto &str = value.binary_type_value->value;
		return writer.CreateString(str);
	} else {
		return writer.CreateNull();
	}
}

rest_api_objects::PrimitiveTypeValue IcebergSchemaJSON::PrimitiveTypeFromValue(const Value &value) {
	rest_api_objects::PrimitiveTypeValue result;

	if (value.IsNull()) {
		throw InternalException("Can't produce a PrimitiveTypeValue from NULL");
	}
	auto &type = value.type();
	switch (type.id()) {
	case LogicalTypeId::VARIANT: {
		throw NotImplementedException("DEFAULT values for VARIANT are not supported yet");
	}
	//! BooleanTypeValue
	case LogicalTypeId::BOOLEAN: {
		result.boolean_type_value = rest_api_objects::BooleanTypeValue();
		result.boolean_type_value->value = value.GetValue<bool>();
		return result;
	}
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::INTEGER: {
		result.integer_type_value = rest_api_objects::IntegerTypeValue();
		result.integer_type_value->value = value.GetValue<int32_t>();
		return result;
	}
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::BIGINT: {
		result.long_type_value = rest_api_objects::LongTypeValue();
		result.long_type_value->value = value.GetValue<int64_t>();
		return result;
	}
	case LogicalTypeId::FLOAT: {
		result.float_type_value = rest_api_objects::FloatTypeValue();
		result.float_type_value->value = value.GetValue<float>();
		return result;
	}
	case LogicalTypeId::DOUBLE: {
		result.double_type_value = rest_api_objects::DoubleTypeValue();
		result.double_type_value->value = value.GetValue<double>();
		return result;
	}
	//! DecimalTypeValue
	case LogicalTypeId::DECIMAL: {
		//! FIXME: Spec says scientific notation should be used for negative scale decimals
		result.string_type_value = rest_api_objects::StringTypeValue();
		result.string_type_value->value = value.ToString();
		return result;
	}
	//! NOTE: when parsing we can't differentiate between these, so we set string_type
	//! StringTypeValue
	//! UUIDTypeValue
	//! DateTypeValue
	//! TimeTypeValue
	case LogicalTypeId::UUID:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::VARCHAR: {
		result.string_type_value = rest_api_objects::StringTypeValue();
		result.string_type_value->value = value.ToString();
		return result;
	}
	//! TimestampTypeValue
	//! TimestampNanoTypeValue
	//! TimestampTzTypeValue
	//! TimestampTzNanoTypeValue
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS: {
		auto raw = value.ToString();
		auto splits = StringUtil::Split(raw, ' ');
		D_ASSERT(splits.size() == 2);
		auto str = StringUtil::Join(splits, "T");

		if (type.id() == LogicalTypeId::TIMESTAMP || type.id() == LogicalTypeId::TIMESTAMP_NS) {
			result.string_type_value = rest_api_objects::StringTypeValue();
			result.string_type_value->value = str;
			return result;
		}

		str += ":00";
		result.string_type_value = rest_api_objects::StringTypeValue();
		result.string_type_value->value = str;
		return result;
	}
	//! FixedTypeValue / BinaryTypeValue
	case LogicalTypeId::BLOB: {
		auto str = value.GetValueUnsafe<string_t>();
		auto blob_str = ConvertBlobDefault(str);

		if (IcebergFixedType::IsFixed(type)) {
			result.fixed_type_value = rest_api_objects::FixedTypeValue();
			result.fixed_type_value->value = blob_str;
			return result;
		}
		result.binary_type_value = rest_api_objects::BinaryTypeValue();
		result.binary_type_value->value = blob_str;
		return result;
	}
	default:
		throw NotImplementedException("DEFAULT values for nested types (like %s) not implemented", type.ToString());
	}
}

rest_api_objects::StructField IcebergSchemaJSON::CreateIcebergRestType(const string &name, const LogicalType &type,
                                                                       bool required, const string &doc,
                                                                       const Value &default_val,
                                                                       const std::function<idx_t()> &get_next_id,
                                                                       idx_t iceberg_version) {
	rest_api_objects::StructField result;
	result.id = static_cast<int32_t>(get_next_id());
	result.name = name;
	result.type = make_uniq<rest_api_objects::Type>();
	result.required = required;
	if (!doc.empty()) {
		result._doc = doc;
	}

	case_insensitive_map_t<reference<const Value>> child_defaults;
	if (!default_val.IsNull() && type.id() != LogicalTypeId::STRUCT) {
		result.initial_default = std::move(IcebergSchemaJSON::PrimitiveTypeFromValue(default_val));
		if (iceberg_version >= 3) {
			result.write_default = std::move(IcebergSchemaJSON::PrimitiveTypeFromValue(default_val));
		}
	}
	auto &rest_type = *result.type;

	switch (type.id()) {
	case LogicalTypeId::MAP: {
		rest_type.map_type = rest_api_objects::MapType();
		rest_type.map_type->type = "map";

		//! Key
		auto key_type = MapType::KeyType(type);
		auto key_field = IcebergSchemaJSON::CreateIcebergRestType("key", key_type, true, "",
		                                                          Value(), //! FIXME: extract from parent
		                                                          get_next_id, iceberg_version);
		rest_type.map_type->key_id = key_field.id;
		rest_type.map_type->key = std::move(key_field.type);

		//! Value
		auto value_type = MapType::ValueType(type);
		auto value_field = IcebergSchemaJSON::CreateIcebergRestType("value", value_type, false, "", Value(),
		                                                            get_next_id, iceberg_version);
		rest_type.map_type->value_id = value_field.id;
		rest_type.map_type->value = std::move(value_field.type);
		rest_type.map_type->value_required = value_field.required;

		return result;
	}
	case LogicalTypeId::STRUCT: {
		rest_type.struct_type = rest_api_objects::StructType();
		rest_type.struct_type->type = "struct";
		auto &children = StructType::GetChildTypes(type);

		for (idx_t i = 0; i < children.size(); i++) {
			auto &child = children[i];
			auto &child_name = child.first;
			auto &child_type = child.second;
			auto child_default = !default_val.IsNull() ? StructValue::GetChildren(default_val)[i] : Value();
			auto struct_child = make_uniq<rest_api_objects::StructField>(IcebergSchemaJSON::CreateIcebergRestType(
			    child_name.GetIdentifierName(), child_type, false, "", child_default, get_next_id, iceberg_version));
			rest_type.struct_type->fields.push_back(std::move(struct_child));
		}
		return result;
	}
	case LogicalTypeId::LIST: {
		rest_type.list_type = rest_api_objects::ListType();

		//! Element
		const auto &element_type = ListType::GetChildType(type);
		auto element_field = IcebergSchemaJSON::CreateIcebergRestType("element", element_type, false, "",
		                                                              Value(), //! FIXME: extract default from parent
		                                                              get_next_id, iceberg_version);
		rest_type.list_type->type = "list";
		rest_type.list_type->element_id = element_field.id;
		rest_type.list_type->element = std::move(element_field.type);
		rest_type.list_type->element_required = element_field.required;
		return result;
	}
	case LogicalTypeId::ARRAY: {
		throw InvalidConfigurationException("Array type not supported in Iceberg type. Please cast to LIST");
	}
	case LogicalTypeId::VARIANT:
		rest_type.variant_type.emplace();
		rest_type.variant_type->value = "variant";
		return result;
	default:
		rest_type.primitive_type = rest_api_objects::PrimitiveType();
		rest_type.primitive_type->value = IcebergTypeHelper::LogicalTypeToIcebergType(type);
		return result;
	}
}

static void AddUnnamedField(JSONWriter &writer, JSONMutableValue field_obj, const IcebergColumnDefinition &column);

static void AddNamedField(JSONWriter &writer, JSONMutableValue field_obj, const IcebergColumnDefinition &column) {
	field_obj.AddString("name", column.name);
	field_obj.Add("id", writer.CreateUnsignedInteger(column.id));
	field_obj.Add("required", writer.CreateBoolean(column.required));
	if (column.doc) {
		field_obj.AddString("doc", *column.doc);
	}

	if (column.type.id() != LogicalTypeId::VARIANT && column.type.IsNested()) {
		auto type_obj = writer.CreateObject();
		field_obj.Add("type", type_obj);
		AddUnnamedField(writer, type_obj, column);
		//! Add default as empty object: '{}'
		if (column.initial_default && !column.initial_default->IsNull()) {
			field_obj.Add("initial-default", writer.CreateObject());
		}
		if (column.write_default && !column.write_default->IsNull()) {
			field_obj.Add("write-default", writer.CreateObject());
		}
		return;
	}

	//! Write of non-struct type
	field_obj.AddString("type", IcebergTypeHelper::LogicalTypeToIcebergType(column.type));
	if (column.initial_default && !column.initial_default->IsNull()) {
		auto primitive_type_value = IcebergSchemaJSON::PrimitiveTypeFromValue(*column.initial_default);
		field_obj.Add("initial-default", IcebergSchemaJSON::PrimitiveTypeValueToJSON(writer, primitive_type_value));
	}
	if (column.write_default && !column.write_default->IsNull()) {
		auto primitive_type_value = IcebergSchemaJSON::PrimitiveTypeFromValue(*column.write_default);
		field_obj.Add("write-default", IcebergSchemaJSON::PrimitiveTypeValueToJSON(writer, primitive_type_value));
	}
}

static void AddUnnamedField(JSONWriter &writer, JSONMutableValue field_obj, const IcebergColumnDefinition &column) {
	D_ASSERT(column.type.IsNested());
	switch (column.type.id()) {
	case LogicalTypeId::STRUCT: {
		field_obj.AddString("type", "struct");
		auto nested_fields_arr = writer.CreateArray();
		field_obj.Add("fields", nested_fields_arr);
		for (idx_t i = 0; i < column.GetChildCount(); i++) {
			auto field = column.GetChild(i);
			auto nested_field_obj = writer.CreateObject();
			nested_fields_arr.Append(nested_field_obj);
			AddNamedField(writer, nested_field_obj, *field);
		}
		break;
	}
	case LogicalTypeId::LIST: {
		field_obj.AddString("type", "list");
		D_ASSERT(column.GetChildCount() == 1);
		auto list_type = column.GetChild("element");
		field_obj.Add("element-id", writer.CreateUnsignedInteger(list_type->id));
		if (list_type->IsIcebergPrimitiveType()) {
			field_obj.AddString("element", IcebergTypeHelper::LogicalTypeToIcebergType(list_type->type));
		} else {
			auto list_type_obj = writer.CreateObject();
			field_obj.Add("element", list_type_obj);
			AddUnnamedField(writer, list_type_obj, *list_type);
		}
		field_obj.Add("element-required", writer.CreateBoolean(list_type->required));
		return;
	}
	case LogicalTypeId::MAP: {
		field_obj.AddString("type", "map");
		D_ASSERT(column.GetChildCount() == 2);
		auto key_child = column.GetChild("key");
		if (key_child->IsIcebergPrimitiveType()) {
			field_obj.AddString("key", IcebergTypeHelper::LogicalTypeToIcebergType(key_child->type));
		} else {
			auto key_obj = writer.CreateObject();
			field_obj.Add("key", key_obj);
			AddUnnamedField(writer, key_obj, *key_child);
		}
		field_obj.Add("key-id", writer.CreateUnsignedInteger(key_child->id));
		auto val_child = column.GetChild("value");
		if (val_child->IsIcebergPrimitiveType()) {
			field_obj.AddString("value", IcebergTypeHelper::LogicalTypeToIcebergType(val_child->type));
		} else {
			auto val_obj = writer.CreateObject();
			field_obj.Add("value", val_obj);
			AddUnnamedField(writer, val_obj, *val_child);
		}
		field_obj.Add("value-id", writer.CreateUnsignedInteger(val_child->id));
		field_obj.Add("value-required", writer.CreateBoolean(val_child->required));
		break;
	}
	default:
		throw NotImplementedException("Unrecognized nested type %s", LogicalTypeIdToString(column.type.id()));
	}
}

void IcebergSchemaJSON::PopulateSchema(JSONWriter &writer, JSONMutableValue schema_json,
                                       const IcebergTableSchema &schema) {
	schema_json.AddString("type", "struct");
	auto fields_arr = writer.CreateArray();
	schema_json.Add("fields", fields_arr);

	for (auto &field : schema.columns) {
		auto field_obj = writer.CreateObject();
		fields_arr.Append(field_obj);
		// top level fields are always named
		AddNamedField(writer, field_obj, *field);
	}

	schema_json.Add("schema-id", writer.CreateUnsignedInteger(schema.schema_id));
	if (!schema.identifier_field_ids.empty()) {
		auto identifier_field_ids = writer.CreateArray();
		schema_json.Add("identifier-field-ids", identifier_field_ids);
		for (const auto field_id : schema.identifier_field_ids) {
			identifier_field_ids.Append(writer.CreateSignedInteger(field_id));
		}
	}
}

namespace {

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

rest_api_objects::Schema IcebergTableSchema::ToRESTObject() const {
	JSONWriter writer;
	auto root_object = writer.CreateObject();
	writer.SetRoot(root_object);
	IcebergSchemaJSON::PopulateSchema(writer, root_object, *this);
	auto schema_json = writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);

	auto parsed_doc = JSONDocument::Parse(schema_json.c_str(), schema_json.size());
	return rest_api_objects::Schema::FromJSON(parsed_doc->GetRoot());
}

//! Hexadecimal values are given without the proper escape sequences, so we add them, for simplicity of conversion
static string AddEscapesToBlob(const string &hexadecimal_string) {
	string result;
	if (hexadecimal_string.size() % 2 != 0) {
		throw InvalidConfigurationException("Invalid hexadecimal default: expected an even number of digits");
	}
	for (auto c : hexadecimal_string) {
		if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'))) {
			throw InvalidConfigurationException("Invalid hexadecimal default: expected hexadecimal digits");
		}
	}
	for (idx_t i = 0; i < hexadecimal_string.size() / 2; i++) {
		result += "\\x";
		result += hexadecimal_string.substr(i * 2, 2);
	}
	return result;
}

Value IcebergColumnDefinition::ParsePrimitiveValue(const LogicalType &type,
                                                   const rest_api_objects::PrimitiveTypeValue &default_value) {
	if (default_value.null_type_value) {
		return Value(type);
	}
	if (type.IsNested() && type.id() != LogicalTypeId::STRUCT) {
		throw InvalidConfigurationException("Can't parse default value for nested type (%s)", type.ToString());
	}

	switch (type.id()) {
	case LogicalTypeId::BOOLEAN: {
		if (!default_value.boolean_type_value) {
			break;
		}
		return Value::BOOLEAN(default_value.boolean_type_value->value);
	}
	case LogicalTypeId::INTEGER: {
		if (!default_value.integer_type_value) {
			break;
		}
		return Value::INTEGER(default_value.integer_type_value->value);
	}
	case LogicalTypeId::BIGINT: {
		if (!default_value.long_type_value) {
			break;
		}
		return Value::BIGINT(default_value.long_type_value->value);
	}
	case LogicalTypeId::FLOAT: {
		if (!default_value.float_type_value) {
			break;
		}
		return Value::FLOAT(default_value.float_type_value->value);
	}
	case LogicalTypeId::DOUBLE: {
		if (!default_value.double_type_value) {
			break;
		}
		return Value::DOUBLE(default_value.double_type_value->value);
	}
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::UUID: {
		if (!default_value.string_type_value) {
			break;
		}
		string error;
		auto value = Value(default_value.string_type_value->value).DefaultTryCastAs(type, &error, true);
		if (!value) {
			throw InvalidConfigurationException("Invalid default value for %s: %s", type.ToString(), error);
		}
		return std::move(*value);
	}
	case LogicalTypeId::BLOB: {
		if (!default_value.fixed_type_value && !default_value.binary_type_value) {
			break;
		}
		auto &hex = default_value.fixed_type_value ? default_value.fixed_type_value->value
		                                           : default_value.binary_type_value->value;
		auto value = Value::BLOB(AddEscapesToBlob(hex));
		if (IcebergFixedType::IsFixed(type) &&
		    value.GetValueUnsafe<string_t>().GetSize() != NumericCast<idx_t>(IcebergFixedType::GetLength(type))) {
			throw InvalidConfigurationException("Invalid default length for %s", type.ToString());
		}
		return value.WithType(type);
	}
	default:
		throw NotImplementedException("ParsePrimitiveValue not implemented for type: %s", type.ToString());
	}
	throw InvalidConfigurationException("Invalid JSON default value for %s", type.ToString());
}

static rest_api_objects::StructField
CreateStructField(const string &name, int32_t field_id, bool required, const rest_api_objects::Type &iceberg_type,
                  const optional<string> &doc = std::nullopt,
                  const optional<rest_api_objects::PrimitiveTypeValue> &initial_default = std::nullopt,
                  const optional<rest_api_objects::PrimitiveTypeValue> &write_default = std::nullopt) {
	rest_api_objects::StructField result;
	result.id = field_id;
	result.name = name;
	result.type = make_uniq<rest_api_objects::Type>(iceberg_type.Copy());
	result.required = required;
	result._doc = doc;
	if (initial_default) {
		result.initial_default = initial_default->Copy();
	}
	if (write_default) {
		result.write_default = write_default->Copy();
	}
	return result;
}

unique_ptr<IcebergColumnDefinition>
IcebergColumnDefinition::ParseStructField(const rest_api_objects::StructField &field) {
	if (field.id <= 0) {
		throw InvalidConfigurationException("Invalid field id %d for column '%s'", field.id, field.name);
	}
	auto res = make_uniq<IcebergColumnDefinition>();
	res->id = field.id;
	res->required = field.required;
	res->name = field.name;
	if (field._doc) {
		res->doc = *field._doc;
	}

	auto &type = *field.type;
	if (type.variant_type) {
		res->type = LogicalType::VARIANT();
	} else if (type.primitive_type) {
		res->type = ParsePrimitiveType(*type.primitive_type);
		if (field.required && res->type.id() == LogicalTypeId::SQLNULL) {
			throw InvalidConfigurationException("Iceberg field '%s' of type unknown must be optional", field.name);
		}
	} else if (type.struct_type) {
		auto &struct_type = *type.struct_type;
		child_list_t<LogicalType> struct_children;
		for (auto &field_p : struct_type.fields) {
			auto &child_field = *field_p;
			auto child = ParseStructField(child_field);
			struct_children.emplace_back(child->name, child->type);
			res->AddChild(std::move(child));
		}
		res->type = LogicalType::STRUCT(std::move(struct_children));
	} else if (type.list_type) {
		auto &list_type = *type.list_type;
		auto child_field =
		    CreateStructField("element", list_type.element_id, list_type.element_required, *list_type.element);
		auto child = ParseStructField(child_field);
		res->type = LogicalType::LIST(child->type);
		res->AddChild(std::move(child));
	} else if (type.map_type) {
		auto &map_type = *type.map_type;
		auto key_field = CreateStructField("key", map_type.key_id, true, *map_type.key);
		auto value_field = CreateStructField("value", map_type.value_id, map_type.value_required, *map_type.value);

		auto key = ParseStructField(key_field);
		auto value = ParseStructField(value_field);
		res->type = LogicalType::MAP(key->type, value->type);
		res->AddChild(std::move(key));
		res->AddChild(std::move(value));
	} else {
		throw InvalidConfigurationException("Encountered an invalid type in JSON schema");
	}

	if (field.initial_default) {
		res->initial_default = make_uniq<Value>(ParsePrimitiveValue(res->type, *field.initial_default));
	}
	if (field.write_default) {
		res->write_default = make_uniq<Value>(ParsePrimitiveValue(res->type, *field.write_default));
	}

	return res;
}

} // namespace duckdb
