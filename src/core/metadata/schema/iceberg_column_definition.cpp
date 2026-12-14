#include "core/metadata/schema/iceberg_column_definition.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "common/iceberg_constants.hpp"
#include "common/iceberg_decimal.hpp"
#include "duckdb/common/value_operations/value_operations.hpp"
#include "duckdb/parser/column_definition.hpp"
#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/function/scalar/struct_functions.hpp"
#include "common/iceberg_default.hpp"
#include "common/iceberg_fixed_type.hpp"
#include "common/iceberg_geography_type.hpp"

namespace duckdb {

// https://iceberg.apache.org/spec/#schemas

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

LogicalType IcebergColumnDefinition::ParsePrimitiveType(const rest_api_objects::PrimitiveType &type) {
	auto &type_str = type.value;
	return ParsePrimitiveTypeString(type_str);
}

//! DuckDB compares CRS names exactly, but a catalog may spell one in any letter case, e.g. geometry(ogc:crs84). Use
//! DuckDB's spelling for the CRSs it ships; identifying any other CRS would need a ClientContext, so those are kept as
//! the catalog spells them.
static string DuckDBCRS(const string &crs) {
	for (auto duckdb_crs : IcebergConstants::DuckDBCoordinateSystems) {
		if (StringUtil::CIEquals(crs, duckdb_crs)) {
			return duckdb_crs;
		}
	}
	return crs;
}

//! `geography`, `geography(<crs>)` or `geography(<crs>, <algorithm>)`. An omitted CRS means OGC:CRS84 and an omitted
//! algorithm means spherical. DuckDB's GEOGRAPHY has spherical edges, so a geography with any other edge algorithm
//! keeps the placeholder type, which can't be read or written.
static LogicalType ParseGeographyType(const string &type_str) {
	string crs = IcebergConstants::DefaultGeometryCRS;
	string algorithm = IcebergConstants::DefaultGeographyAlgorithm;
	if (type_str != "geography") {
		if (!StringUtil::StartsWith(type_str, "geography(") || type_str.back() != ')') {
			throw InvalidConfigurationException("Invalid geography type format: %s", type_str);
		}
		auto parameters = type_str.substr(10, type_str.size() - 11);
		auto comma = parameters.find(',');
		crs = parameters.substr(0, comma);
		if (comma != string::npos) {
			algorithm = parameters.substr(comma + 1);
			if (algorithm.find(',') != string::npos) {
				throw InvalidConfigurationException("Invalid geography type format: %s", type_str);
			}
		}
		StringUtil::Trim(crs);
		StringUtil::Trim(algorithm);
		if (crs.empty() || algorithm.empty()) {
			throw InvalidConfigurationException("Invalid geography type format: %s", type_str);
		}
	}
	if (!StringUtil::CIEquals(algorithm, IcebergConstants::DefaultGeographyAlgorithm)) {
		return IcebergGeographyType::Get(type_str, algorithm);
	}
	return LogicalType::GEOGRAPHY(DuckDBCRS(crs));
}

LogicalType IcebergColumnDefinition::ParsePrimitiveTypeString(const string &type_str) {
	if (type_str == "boolean") {
		return LogicalType::BOOLEAN;
	}
	if (type_str == "int") {
		return LogicalType::INTEGER;
	}
	if (type_str == "long") {
		return LogicalType::BIGINT;
	}
	if (type_str == "float") {
		return LogicalType::FLOAT;
	}
	if (type_str == "double") {
		return LogicalType::DOUBLE;
	}
	if (type_str == "date") {
		return LogicalType::DATE;
	}
	if (type_str == "time") {
		return LogicalType::TIME;
	}
	if (type_str == "timestamp") {
		return LogicalType::TIMESTAMP;
	}
	if (type_str == "timestamptz") {
		return LogicalType::TIMESTAMP_TZ;
	}
	if (type_str == "timestamp_ns") {
		return LogicalType::TIMESTAMP_NS;
	}
	if (type_str == "timestamptz_ns") {
		return LogicalType::TIMESTAMP_TZ_NS;
	}
	if (type_str == "string") {
		return LogicalType::VARCHAR;
	}
	if (type_str == "uuid") {
		return LogicalType::UUID;
	}
	if (StringUtil::StartsWith(type_str, "fixed")) {
		return IcebergFixedType::Parse(type_str);
	}
	if (type_str == "binary") {
		return LogicalType::BLOB;
	}
	if (StringUtil::StartsWith(type_str, "decimal")) {
		if (!StringUtil::StartsWith(type_str, "decimal(") || type_str.size() < 10 || type_str.back() != ')') {
			throw InvalidConfigurationException("Invalid decimal type \"%s\" - expected decimal(precision, scale)",
			                                    type_str);
		}
		auto digits = StringUtil::Split(type_str.substr(8, type_str.size() - 9), ',');
		if (digits.size() != 2) {
			throw InvalidConfigurationException("Invalid decimal type \"%s\" - expected decimal(precision, scale)",
			                                    type_str);
		}
		int64_t width;
		int64_t scale;
		if (!TryCast::Operation<string_t, int64_t>(string_t(digits[0]), width, true) ||
		    !TryCast::Operation<string_t, int64_t>(string_t(digits[1]), scale, true)) {
			throw InvalidConfigurationException("Invalid decimal type \"%s\" - precision and scale must be numbers",
			                                    type_str);
		}
		if (width < 1 || width > NumericCast<int64_t>(IcebergDecimal::MAX_PRECISION) || scale < 0 || scale > width) {
			throw InvalidConfigurationException(
			    "Invalid decimal type \"%s\" - precision must be between 1 and %d and scale between 0 and the "
			    "precision",
			    type_str, IcebergDecimal::MAX_PRECISION);
		}
		return LogicalType::DECIMAL(NumericCast<uint8_t>(width), NumericCast<uint8_t>(scale));
	}
	if (type_str == "variant") {
		return LogicalType::VARIANT();
	}
	if (type_str == "unknown") {
		return LogicalType::SQLNULL;
	}
	if (StringUtil::StartsWith(type_str, "geometry")) {
		// Geometry is an Iceberg v3 type stored as WKB binary in parquet.
		// The type string may include a CRS parameter: geometry(<crs>)
		if (type_str == "geometry") {
			// An omitted Iceberg CRS means OGC:CRS84, not DuckDB's unspecified CRS.
			return LogicalType::GEOMETRY(IcebergConstants::DefaultGeometryCRS);
		}
		if (type_str.size() > 9 && type_str[8] == '(' && type_str.back() == ')') {
			return LogicalType::GEOMETRY(DuckDBCRS(type_str.substr(9, type_str.size() - 10)));
		}
		throw InvalidConfigurationException("Invalid geometry type format: %s", type_str);
	}
	if (StringUtil::StartsWith(type_str, "geography")) {
		return ParseGeographyType(type_str);
	}
	throw InvalidConfigurationException("Unrecognized primitive type: %s", type_str);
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

bool IcebergColumnDefinition::IsIcebergPrimitiveType() const {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::DATE:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::UUID:
	case LogicalTypeId::BLOB:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::VARIANT:
	case LogicalTypeId::GEOMETRY:
	case LogicalTypeId::GEOGRAPHY:
	case LogicalTypeId::SQLNULL:
		return true;
	default:
		return false;
	}
}

unique_ptr<IcebergColumnDefinition> IcebergColumnDefinition::Copy() const {
	auto res = make_uniq<IcebergColumnDefinition>();
	res->id = id;
	res->name = name;
	res->doc = doc;
	res->type = type;
	// TODO: initial default and write default need more support here
	if (initial_default) {
		res->initial_default = make_uniq<Value>(initial_default->Copy());
	}
	if (write_default) {
		res->write_default = make_uniq<Value>(write_default->Copy());
	}
	res->required = required;
	for (auto &child : children) {
		res->AddChild(child->Copy());
	}
	return res;
}

MultiFileColumnDefinition IcebergColumnDefinition::GetMultiFileColumnDefinition() const {
	MultiFileColumnDefinition column(name, type);
	column.default_expression = ConstantExpression::FromValue(GetInitialDefault());
	column.identifier = Value::INTEGER(id);
	for (auto &child : children) {
		column.children.push_back(child->GetMultiFileColumnDefinition());
	}
	if (type.id() == LogicalTypeId::MAP) {
		column.children[0].default_expression.reset();
	}
	return column;
}

Value IcebergColumnDefinition::GetInitialDefault() const {
	Value result = initial_default ? *initial_default : Value(type);
	if (type.id() != LogicalTypeId::STRUCT || !result.IsNull() || !IcebergDefault::InterpretStructNullAsEmpty()) {
		return result;
	}
	vector<Value> child_defaults;
	child_defaults.reserve(children.size());
	for (auto &child : children) {
		child_defaults.push_back(child->GetInitialDefault());
	}
	return Value::STRUCT(type, std::move(child_defaults));
}

Value IcebergColumnDefinition::GetWriteDefault() const {
	//! An omitted write-default is null - the initial-default only applies to rows written before the field existed
	Value result = write_default ? *write_default : Value(type);
	if (type.id() != LogicalTypeId::STRUCT || !result.IsNull() || !IcebergDefault::InterpretStructNullAsEmpty()) {
		return result;
	}
	vector<Value> child_defaults;
	child_defaults.reserve(children.size());
	for (auto &child : children) {
		child_defaults.push_back(child->GetWriteDefault());
	}
	return Value::STRUCT(type, std::move(child_defaults));
}

Value IcebergColumnDefinition::GetWriteDefaultDescriptor() const {
	D_ASSERT(type.id() == LogicalTypeId::STRUCT);

	// Keep the default for every direct child. For nested STRUCT children, keep another descriptor instead of
	// eagerly materializing their children. The projection resolver can then distinguish:
	//   * an omitted nested STRUCT, which uses that child's `struct_default`; and
	//   * a supplied, non-NULL nested STRUCT, which recursively uses that child's `field_defaults`.
	child_list_t<Value> field_defaults;
	for (auto &child : children) {
		if (child->type.id() == LogicalTypeId::STRUCT) {
			field_defaults.emplace_back(child->name, child->GetWriteDefaultDescriptor());
		} else {
			field_defaults.emplace_back(child->name, child->GetWriteDefault());
		}
	}
	child_list_t<Value> descriptor;
	descriptor.emplace_back("struct_default", GetWriteDefault());
	descriptor.emplace_back("field_defaults", Value::STRUCT(std::move(field_defaults)));
	return Value::STRUCT(std::move(descriptor));
}

ColumnDefinition IcebergColumnDefinition::GetColumnDefinition() const {
	auto res = ColumnDefinition(Identifier(name), type);

	auto write_default = GetWriteDefault();
	if (IcebergGeographyType::ContainsGeography(type)) {
		// Geography fields can't be written, and a default expression would name the geography type, which isn't a
		// registered DuckDB type, so binding any INSERT or UPDATE would fail before the write is refused
	} else if (type.id() == LogicalTypeId::STRUCT) {
		// struct_extract(<descriptor>, 'struct_default') evaluates to the STRUCT's own default, and also carries
		// its fields' defaults for the projection resolver
		vector<unique_ptr<ParsedExpression>> arguments;
		arguments.push_back(ConstantExpression::FromValue(GetWriteDefaultDescriptor()));
		arguments.push_back(ConstantExpression::FromValue(Value("struct_default")));
		res.SetDefaultValue(make_uniq<FunctionExpression>(Identifier(StructExtractFun::Name), std::move(arguments)));
	} else if (!write_default.IsNull()) {
		if (type.IsNested()) {
			throw NotImplementedException("DEFAULT values for nested types are not supported yet");
		}
		res.SetDefaultValue(ConstantExpression::FromValue(write_default));
	}

	if (doc) {
		//! Surface the Iceberg field `doc` as the DuckDB column comment
		res.SetComment(Value(*doc));
	}
	return res;
}

void IcebergColumnDefinition::SetWriteDefault(const Value &default_value, idx_t iceberg_version) {
	if (iceberg_version < 3) {
		if (!default_value.IsNull()) {
			throw InvalidInputException("non-null DEFAULT values are not supported for <V3 tables");
		}
		return;
	}

	if (type.id() != LogicalTypeId::STRUCT || default_value.IsNull()) {
		write_default = make_uniq<Value>(default_value);
		return;
	}

	auto &default_children = StructValue::GetChildren(default_value);
	D_ASSERT(default_children.size() == children.size());
	write_default = make_uniq<Value>(Value(type));
	for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
		children[child_idx]->SetWriteDefault(default_children[child_idx], iceberg_version);
	}
}

static bool DefaultsAreEqual(const unique_ptr<Value> &a, const unique_ptr<Value> &b) {
	const bool a_is_null = !a || a->IsNull();
	const bool b_is_null = !b || b->IsNull();

	if (a_is_null && b_is_null) {
		return true;
	}
	if (a_is_null != b_is_null) {
		return false;
	}
	return ValueOperations::NotDistinctFrom(*a, *b);
}

void IcebergColumnDefinition::RemoveChild(const string &name) {
	auto it = std::find_if(children.begin(), children.end(), [&name](const unique_ptr<IcebergColumnDefinition> &child) {
		return StringUtil::CIEquals(child->name, name);
	});
	if (it == children.end()) {
		throw InternalException("Can't delete child by name '%s', no child by that name exists", name);
	}
	children.erase(it);
	RewriteType();
}

void IcebergColumnDefinition::AddChild(unique_ptr<IcebergColumnDefinition> &&child) {
	child->parent = this;
	children.emplace_back(std::move(child));
	RewriteType();
}

idx_t IcebergColumnDefinition::GetChildCount() const {
	return children.size();
}

void IcebergColumnDefinition::MoveChild(idx_t from, idx_t to) {
	MoveField(children, from, to);
	RewriteType();
}

void IcebergColumnDefinition::MoveField(vector<unique_ptr<IcebergColumnDefinition>> &fields, idx_t from, idx_t to) {
	auto field = std::move(fields[from]);
	fields.erase_at(from);
	fields.insert(fields.begin() + NumericCast<int64_t>(to), std::move(field));
}

void IcebergColumnDefinition::RewriteType() {
	switch (type.id()) {
	case LogicalTypeId::STRUCT: {
		child_list_t<LogicalType> struct_children;
		struct_children.reserve(children.size());
		for (auto &child : children) {
			struct_children.emplace_back(child->name, child->type);
		}
		type = LogicalType::STRUCT(std::move(struct_children));
		break;
	}
	case LogicalTypeId::LIST: {
		if (children.size() != 1) {
			return;
		}
		type = LogicalType::LIST(children[0]->type);
		break;
	}
	case LogicalTypeId::MAP: {
		if (children.size() != 2) {
			return;
		}
		type = LogicalType::MAP(children[0]->type, children[1]->type);
		break;
	}
	default:
		if (parent) {
			parent->RewriteType();
		}
		return;
	}
	if (parent) {
		parent->RewriteType();
	}
}

optional_ptr<const IcebergColumnDefinition> IcebergColumnDefinition::GetChild(const string &name) const {
	auto it = std::find_if(children.begin(), children.end(), [&name](const unique_ptr<IcebergColumnDefinition> &child) {
		return StringUtil::CIEquals(child->name, name);
	});
	if (it == children.end()) {
		return nullptr;
	}
	return (*it).get();
}

optional_ptr<const IcebergColumnDefinition> IcebergColumnDefinition::GetChild(idx_t index) const {
	if (index >= children.size()) {
		return nullptr;
	}
	return children[index].get();
}

const vector<unique_ptr<IcebergColumnDefinition>> &IcebergColumnDefinition::GetChildren() const {
	return children;
}

bool IcebergColumnDefinition::Equals(const IcebergColumnDefinition &other) const {
	if (id != other.id) {
		return false;
	}
	if (name != other.name) {
		return false;
	}
	if (type != other.type) {
		return false;
	}
	if (required != other.required) {
		return false;
	}
	if (doc != other.doc) {
		return false;
	}
	if (children.size() != other.children.size()) {
		return false;
	}
	for (idx_t i = 0; i < children.size(); i++) {
		auto &a_child = children[i];
		auto &b_child = other.children[i];
		if (!a_child->Equals(*b_child)) {
			return false;
		}
	}

	if (!DefaultsAreEqual(initial_default, other.initial_default)) {
		return false;
	}
	if (!DefaultsAreEqual(write_default, other.write_default)) {
		return false;
	}
	return true;
}

} // namespace duckdb
