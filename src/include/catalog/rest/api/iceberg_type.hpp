
#pragma once

#include "rest_catalog/objects/type.hpp"
#include "duckdb/common/json_document.hpp"
#include <functional>
#include "rest_catalog/objects/primitive_type_value.hpp"

namespace duckdb {

class IcebergTypeHelper {
public:
	static rest_api_objects::StructField
	CreateIcebergRestType(const string &name, const LogicalType &type, bool required, const string &doc,
	                      const Value &default_value, const std::function<idx_t()> &get_next_id, idx_t iceberg_version);
	static string LogicalTypeToIcebergType(const LogicalType &type);
	//! DuckDB compares CRS names exactly, but a catalog may spell one in any letter case, e.g. geometry(ogc:crs84). Use
	//! DuckDB's spelling for the CRSs it ships; identifying any other CRS would need a ClientContext, so those are kept
	//! as the catalog spells them.
	static string DuckDBCRS(const string &crs);
	//! GEOMETRY or GEOGRAPHY, the types whose Iceberg bounds are a bounding box
	static bool IsSpatial(const LogicalType &type);
	//! The lowest format version whose spec allows this type, including any nested types
	static int32_t MinimumFormatVersion(const LogicalType &type);
	static rest_api_objects::PrimitiveTypeValue PrimitiveTypeFromValue(const Value &val);
	static JSONMutableValue PrimitiveTypeValueToJSON(JSONWriter &writer,
	                                                 const rest_api_objects::PrimitiveTypeValue &value);
};

} // namespace duckdb
