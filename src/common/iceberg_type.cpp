#include "duckdb/common/string_util.hpp"
#include "common/iceberg_type.hpp"
#include "common/iceberg_constants.hpp"
#include "common/iceberg_decimal.hpp"
#include "common/iceberg_fixed_type.hpp"
#include "duckdb/common/types/geometry_crs.hpp"

namespace duckdb {

string IcebergTypeHelper::LogicalTypeToIcebergType(const LogicalType &type) {
	switch (type.id()) {
	// Iceberg has no 8- or 16-bit integers; widen them losslessly, as other engines do
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::INTEGER:
		return "int";
	case LogicalTypeId::BOOLEAN:
		return "boolean";
	case LogicalTypeId::VARCHAR: {
		if (type.IsJSONType()) {
			throw InvalidTypeException("Type JSON is not a valid Iceberg Type");
		}
		return "string";
	}
	case LogicalTypeId::DATE:
		return "date";
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::BIGINT:
		return "long";
	case LogicalTypeId::HUGEINT:
		// Iceberg has no native 128-bit integer and its widest decimal is decimal(38, 0), which does not cover
		// the full HUGEINT range (39 digits): values of 10^38 and beyond are rejected when they are written.
		return "decimal(38, 0)";
	case LogicalTypeId::FLOAT:
		return "float";
	case LogicalTypeId::DOUBLE:
		return "double";
	case LogicalTypeId::DECIMAL: {
		// Every path that turns a DuckDB type into an Iceberg type (CREATE TABLE, CTAS, ADD COLUMN, ALTER TYPE)
		// ends up here. DuckDB decimals can be wider than what Iceberg can store.
		IcebergDecimal::Verify(type);
		auto width = DecimalType::GetWidth(type);
		auto scale = DecimalType::GetScale(type);
		return StringUtil::Format("decimal(%d, %d)", width, scale);
	}
	case LogicalTypeId::UUID:
		return "uuid";
	case LogicalTypeId::BLOB:
		if (IcebergFixedType::IsFixed(type)) {
			return StringUtil::Format("fixed[%d]", IcebergFixedType::GetLength(type));
		}
		return "binary";
	case LogicalTypeId::STRUCT:
		return "struct";
	case LogicalTypeId::LIST:
		// Iceberg doesn't support fixed array lengths
		return "list";
	case LogicalTypeId::TIME:
		return "time";
	case LogicalTypeId::TIMESTAMP:
		return "timestamp";
	case LogicalTypeId::TIMESTAMP_TZ:
		return "timestamptz";
	case LogicalTypeId::TIMESTAMP_NS:
		return "timestamp_ns";
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return "timestamptz_ns";
	case LogicalTypeId::MAP:
		return "map";
	case LogicalTypeId::VARIANT: {
		return "variant";
	}
	case LogicalTypeId::GEOMETRY: {
		if (GeoType::HasCRS(type)) {
			return StringUtil::Format("geometry(%s)", GeoType::GetCRS(type).GetIdentifier());
		}
		// use default coordinate system
		return "geometry(" + StringUtil::Lower(IcebergConstants::DefaultGeometryCRS) + ")";
	}
	case LogicalTypeId::GEOGRAPHY: {
		// DuckDB's GEOGRAPHY has spherical edges. Spherical is Iceberg's default, but both the CRS and the algorithm
		// are written out, as Spark writes them
		auto crs = GeoType::HasCRS(type) ? GeoType::GetCRS(type).GetIdentifier() : IcebergConstants::DefaultGeometryCRS;
		return StringUtil::Format("geography(%s, %s)", crs, IcebergConstants::DefaultGeographyAlgorithm);
	}
	case LogicalTypeId::SQLNULL: {
		return "unknown";
	}
	default:
		throw InvalidInputException("Column type %s is not a valid Iceberg Type.", LogicalTypeIdToString(type.id()));
	}
}

string IcebergTypeHelper::DuckDBCRS(const string &crs) {
	for (auto duckdb_crs : IcebergConstants::DuckDBCoordinateSystems) {
		if (StringUtil::CIEquals(crs, duckdb_crs)) {
			return duckdb_crs;
		}
	}
	return crs;
}

bool IcebergTypeHelper::IsSpatial(const LogicalType &type) {
	return type.id() == LogicalTypeId::GEOMETRY || type.id() == LogicalTypeId::GEOGRAPHY;
}

int32_t IcebergTypeHelper::MinimumFormatVersion(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::VARIANT:
	case LogicalTypeId::GEOMETRY:
	case LogicalTypeId::GEOGRAPHY:
	case LogicalTypeId::SQLNULL:
		return 3;
	case LogicalTypeId::STRUCT: {
		int32_t result = 1;
		for (auto &child : StructType::GetChildTypes(type)) {
			result = MaxValue(result, MinimumFormatVersion(child.second));
		}
		return result;
	}
	case LogicalTypeId::LIST:
		return MinimumFormatVersion(ListType::GetChildType(type));
	case LogicalTypeId::MAP:
		return MaxValue(MinimumFormatVersion(MapType::KeyType(type)), MinimumFormatVersion(MapType::ValueType(type)));
	default:
		return 1;
	}
}

} // namespace duckdb
