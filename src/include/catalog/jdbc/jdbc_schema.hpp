#pragma once

#include "catalog/jdbc/jdbc_connection.hpp"

namespace duckdb {

enum class JdbcSchemaVersion : uint8_t { AUTO = 0, V0 = 1, V1 = 2 };

class JdbcSchema {
public:
	static constexpr const char *NAMESPACE_EXISTS_KEY = "exists";
	static constexpr const char *NAMESPACE_EXISTS_VALUE = "true";

	static JdbcSchemaVersion ParseSchemaVersion(const string &value);

	//! Detect existing schema version (V0 vs V1), or initialize `iceberg_tables` and
	//! `iceberg_namespace_properties` if missing and allowed (`init_catalog_tables && !read_only`).
	static JdbcSchemaVersion DetectOrInitialize(JdbcConnection &conn, JdbcSchemaVersion requested_version,
	                                            bool init_catalog_tables, bool read_only);

	static string CreateIcebergTablesDDL(const JdbcConnection &conn, JdbcSchemaVersion version);
	static string CreateNamespacePropertiesDDL(const JdbcConnection &conn);
};

} // namespace duckdb
