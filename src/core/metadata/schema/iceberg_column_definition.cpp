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
#include "common/iceberg_type.hpp"
#include "duckdb/common/error_data.hpp"

namespace duckdb {

// https://iceberg.apache.org/spec/#schemas

LogicalType IcebergColumnDefinition::ParsePrimitiveType(const rest_api_objects::PrimitiveType &type,
                                                        optional<string> *unsupported) {
	auto &type_str = type.value;
	return ParsePrimitiveTypeString(type_str, unsupported);
}

//! A GEOMETRY or GEOGRAPHY type with this CRS. Iceberg takes any text as a CRS, but DuckDB's CRS parser rejects some,
//! e.g. `GEOGCRS[`. Such a field gets the type without a CRS and `unsupported` says why, so the table still loads.
static LogicalType SpatialType(LogicalTypeId id, const string &type_str, const string &crs,
                               optional<string> *unsupported) {
	auto duckdb_crs = IcebergTypeHelper::DuckDBCRS(crs);
	try {
		return id == LogicalTypeId::GEOMETRY ? LogicalType::GEOMETRY(duckdb_crs) : LogicalType::GEOGRAPHY(duckdb_crs);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		if (error.Type() != ExceptionType::INVALID_INPUT) {
			throw;
		}
		if (unsupported) {
			*unsupported =
			    StringUtil::Format("DuckDB can't parse the CRS of type %s: %s", type_str, error.RawMessage());
		}
		return id == LogicalTypeId::GEOMETRY ? LogicalType::GEOMETRY() : LogicalType::GEOGRAPHY();
	}
}

//! `geometry` or `geometry(<crs>)`. An omitted CRS means OGC:CRS84. As in Iceberg Java, the CRS is everything between
//! the parentheses (commas included), and it can't be empty or contain `)`.
LogicalType IcebergColumnDefinition::ParseGeometryType(const string &type_str, optional<string> *unsupported) {
	if (type_str == "geometry") {
		// An omitted Iceberg CRS means OGC:CRS84, not DuckDB's unspecified CRS.
		return LogicalType::GEOMETRY(IcebergConstants::DefaultGeometryCRS);
	}
	if (!StringUtil::StartsWith(type_str, "geometry(") || type_str.back() != ')') {
		throw InvalidConfigurationException("Invalid geometry type format: %s", type_str);
	}
	auto crs = type_str.substr(9, type_str.size() - 10);
	StringUtil::Trim(crs);
	if (crs.empty() || crs.find(')') != string::npos) {
		throw InvalidConfigurationException("Invalid geometry type format: %s", type_str);
	}
	return SpatialType(LogicalTypeId::GEOMETRY, type_str, crs, unsupported);
}

//! `geography`, `geography(<crs>)` or `geography(<crs>, <algorithm>)`. An omitted CRS means OGC:CRS84 and an omitted
//! algorithm means spherical. DuckDB's GEOGRAPHY has spherical edges, so the other edge algorithms are not supported.
LogicalType IcebergColumnDefinition::ParseGeographyType(const string &type_str, optional<string> *unsupported) {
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
		const auto name = StringUtil::Lower(algorithm);
		if (name != "vincenty" && name != "thomas" && name != "andoyer" && name != "karney") {
			throw InvalidConfigurationException("Unknown Iceberg geography edge-interpolation algorithm: %s",
			                                    algorithm);
		}
		throw NotImplementedException("Geography type %s is not supported: DuckDB only supports geography with "
		                              "spherical edges",
		                              type_str);
	}
	return SpatialType(LogicalTypeId::GEOGRAPHY, type_str, crs, unsupported);
}

LogicalType IcebergColumnDefinition::ParsePrimitiveTypeString(const string &type_str, optional<string> *unsupported) {
	auto type = TryParsePrimitiveTypeString(type_str, unsupported);
	if (!type) {
		throw InvalidConfigurationException("Unrecognized primitive type: %s", type_str);
	}
	return *type;
}

optional<LogicalType> IcebergColumnDefinition::TryParsePrimitiveTypeString(const string &type_str,
                                                                           optional<string> *unsupported) {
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
		return ParseGeometryType(type_str, unsupported);
	}
	if (StringUtil::StartsWith(type_str, "geography")) {
		return ParseGeographyType(type_str, unsupported);
	}
	return nullopt;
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

string IcebergColumnDefinition::IcebergPrimitiveTypeString() const {
	return catalog_type ? *catalog_type : IcebergTypeHelper::LogicalTypeToIcebergType(type);
}

optional_ptr<const IcebergColumnDefinition> IcebergColumnDefinition::FindUnsupported(string &path) const {
	if (unsupported) {
		path = name;
		return this;
	}
	for (auto &child : children) {
		auto result = child->FindUnsupported(path);
		if (result) {
			path = name + "." + path;
			return result;
		}
	}
	return nullptr;
}

void IcebergColumnDefinition::ClearCatalogTypes() {
	catalog_type.reset();
	for (auto &child : children) {
		child->ClearCatalogTypes();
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
	res->catalog_type = catalog_type;
	res->unsupported = unsupported;
	for (auto &child : children) {
		res->AddChild(child->Copy());
	}
	return res;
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
	// Fields DuckDB can't use all have the type without a CRS: only the catalog's type string tells them apart
	if ((unsupported || other.unsupported) && catalog_type != other.catalog_type) {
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
