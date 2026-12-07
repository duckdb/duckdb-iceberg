#include "catalog/jdbc/jdbc_schema.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

JdbcSchemaVersion JdbcSchema::ParseSchemaVersion(const string &value) {
	auto lower = StringUtil::Lower(value);
	if (lower == "auto") {
		return JdbcSchemaVersion::AUTO;
	}
	if (lower == "v0") {
		return JdbcSchemaVersion::V0;
	}
	if (lower == "v1") {
		return JdbcSchemaVersion::V1;
	}
	throw InvalidConfigurationException("Unrecognized 'schema_version' (%s), accepted options are: auto, v0, v1",
	                                    value);
}

string JdbcSchema::CreateIcebergTablesDDL(const JdbcConnection &conn, JdbcSchemaVersion version) {
	auto tbl = conn.QualifiedTable("iceberg_tables");
	if (version == JdbcSchemaVersion::V0) {
		return StringUtil::Format("CREATE TABLE IF NOT EXISTS %s ("
		                          "catalog_name VARCHAR(255) NOT NULL, "
		                          "table_namespace VARCHAR(255) NOT NULL, "
		                          "table_name VARCHAR(255) NOT NULL, "
		                          "metadata_location VARCHAR(1000), "
		                          "previous_metadata_location VARCHAR(1000), "
		                          "PRIMARY KEY (catalog_name, table_namespace, table_name))",
		                          tbl);
	}
	return StringUtil::Format("CREATE TABLE IF NOT EXISTS %s ("
	                          "catalog_name VARCHAR(255) NOT NULL, "
	                          "table_namespace VARCHAR(255) NOT NULL, "
	                          "table_name VARCHAR(255) NOT NULL, "
	                          "metadata_location VARCHAR(1000), "
	                          "previous_metadata_location VARCHAR(1000), "
	                          "iceberg_type VARCHAR(5), "
	                          "PRIMARY KEY (catalog_name, table_namespace, table_name))",
	                          tbl);
}

string JdbcSchema::CreateNamespacePropertiesDDL(const JdbcConnection &conn) {
	auto tbl = conn.QualifiedTable("iceberg_namespace_properties");
	return StringUtil::Format("CREATE TABLE IF NOT EXISTS %s ("
	                          "catalog_name VARCHAR(255) NOT NULL, "
	                          "namespace VARCHAR(255) NOT NULL, "
	                          "property_key VARCHAR(255), "
	                          "property_value VARCHAR(1000), "
	                          "PRIMARY KEY (catalog_name, namespace, property_key))",
	                          tbl);
}

JdbcSchemaVersion JdbcSchema::DetectOrInitialize(JdbcConnection &conn, JdbcSchemaVersion requested_version,
                                                 bool init_catalog_tables, bool read_only) {
	auto exists_sql = conn.Dialect().TableExistsQuery(conn.DbAlias(), "iceberg_tables");
	auto exists_res = conn.Query(exists_sql);
	if (exists_res->HasError()) {
		throw InvalidConfigurationException("Failed to inspect JDBC catalog schema: %s", exists_res->GetError());
	}
	bool tables_exist = exists_res->RowCount() > 0 && exists_res->Collection().GetValue(0, 0).GetValue<int64_t>() > 0;

	if (!tables_exist) {
		if (read_only) {
			throw InvalidConfigurationException(
			    "JDBC catalog tables ('iceberg_tables') do not exist and cannot be initialized on a READ_ONLY attach");
		}
		if (!init_catalog_tables) {
			throw InvalidConfigurationException(
			    "JDBC catalog tables ('iceberg_tables') do not exist and INIT_CATALOG_TABLES is false");
		}
		auto target_version =
		    (requested_version == JdbcSchemaVersion::V0) ? JdbcSchemaVersion::V0 : JdbcSchemaVersion::V1;
		conn.ExecuteInTransaction([&](JdbcConnection &tx) {
			auto r1 = tx.QueryLocked(CreateIcebergTablesDDL(tx, target_version));
			if (r1->HasError()) {
				throw InvalidConfigurationException("Failed to create iceberg_tables: %s", r1->GetError());
			}
			auto r2 = tx.QueryLocked(CreateNamespacePropertiesDDL(tx));
			if (r2->HasError()) {
				throw InvalidConfigurationException("Failed to create iceberg_namespace_properties: %s",
				                                    r2->GetError());
			}
		});
		return target_version;
	}

	// Tables exist — inspect whether iceberg_type column is present.
	auto col_sql = conn.Dialect().HasIcebergTypeColumnQuery(conn.DbAlias());
	auto col_res = conn.Query(col_sql);
	if (col_res->HasError()) {
		throw InvalidConfigurationException("Failed to inspect iceberg_tables columns: %s", col_res->GetError());
	}
	bool has_iceberg_type = col_res->RowCount() > 0 && col_res->Collection().GetValue(0, 0).GetValue<int64_t>() > 0;
	auto detected = has_iceberg_type ? JdbcSchemaVersion::V1 : JdbcSchemaVersion::V0;

	if (requested_version == JdbcSchemaVersion::V1 && detected == JdbcSchemaVersion::V0) {
		throw InvalidConfigurationException(
		    "JDBC catalog database uses schema V0 (no 'iceberg_type' column in 'iceberg_tables'), "
		    "which is incompatible with requested SCHEMA_VERSION 'v1'");
	}
	if (requested_version == JdbcSchemaVersion::V0) {
		return JdbcSchemaVersion::V0;
	}

	// Ensure iceberg_namespace_properties also exists if initializing is permitted.
	auto ns_exists_res = conn.Query(conn.Dialect().TableExistsQuery(conn.DbAlias(), "iceberg_namespace_properties"));
	bool ns_exists =
	    !ns_exists_res->HasError() && ns_exists_res->RowCount() > 0 &&
	    ns_exists_res->Collection().GetValue(0, 0).GetValue<int64_t>() > 0;
	if (!ns_exists && !read_only && init_catalog_tables) {
		auto r2 = conn.Query(CreateNamespacePropertiesDDL(conn));
		if (r2->HasError()) {
			throw InvalidConfigurationException("Failed to create iceberg_namespace_properties: %s", r2->GetError());
		}
	}

	return detected;
}

} // namespace duckdb
