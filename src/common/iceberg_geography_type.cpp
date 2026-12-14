#include "common/iceberg_geography_type.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/type_visitor.hpp"

namespace duckdb {

LogicalType IcebergGeographyType::Get(const string &iceberg_type, const string &algorithm) {
	const auto name = StringUtil::Lower(algorithm);
	if (name != "vincenty" && name != "thomas" && name != "andoyer" && name != "karney") {
		throw InvalidConfigurationException("Unknown Iceberg geography edge-interpolation algorithm: %s", algorithm);
	}
	return LogicalType(LogicalTypeId::BLOB).WithAlias(iceberg_type);
}

bool IcebergGeographyType::IsGeography(const LogicalType &type) {
	return type.id() == LogicalTypeId::BLOB && type.HasAlias() && StringUtil::StartsWith(type.GetAlias(), "geography");
}

bool IcebergGeographyType::ContainsGeography(const LogicalType &type) {
	return TypeVisitor::Contains(type, IsGeography);
}

string IcebergGeographyType::GetIcebergType(const LogicalType &type) {
	D_ASSERT(IsGeography(type));
	return type.GetAlias();
}

bool IcebergGeographyType::IsSpatial(const LogicalType &type) {
	return type.id() == LogicalTypeId::GEOMETRY || type.id() == LogicalTypeId::GEOGRAPHY;
}

} // namespace duckdb
