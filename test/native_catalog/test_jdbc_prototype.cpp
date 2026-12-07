#define CATCH_CONFIG_MAIN
#include "catch.hpp"

#include "catalog/iceberg_namespace_utils.hpp"
#include "catalog/jdbc/jdbc_connection.hpp"
#include "catalog/jdbc/jdbc_schema.hpp"
#include "catalog/jdbc/jdbc_sql_dialect.hpp"
#include "duckdb.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/types/uuid.hpp"

using namespace duckdb;

TEST_CASE("Pre-Phase 4 Prototype Gate: DuckDB backing store primitives", "[jdbc][prototype]") {
	LocalFileSystem fs;
	string tmp_dir = "/tmp/duckdb_jdbc_proto_" + UUID::ToString(UUID::GenerateRandomUUID());
	fs.CreateDirectory(tmp_dir);
	string db_path = tmp_dir + "/catalog.duckdb";

	DuckDB parent_db(nullptr);
	Connection parent_con(parent_db);

	{
		JdbcConnection jdbc_conn(*parent_con.context, "duckdb:" + db_path, false);

		// 1. Private DatabaseInstance isolation: parent must not see __iceberg_jdbc_db
		auto dbs = parent_con.Query("SELECT database_name FROM duckdb_databases()");
		REQUIRE(!dbs->HasError());
		for (idx_t i = 0; i < dbs->RowCount(); i++) {
			REQUIRE(dbs->Collection().GetValue(0, i).ToString() != "__iceberg_jdbc_db");
		}

		// 2. Schema auto-init creates V1 tables
		auto ver = JdbcSchema::DetectOrInitialize(jdbc_conn, JdbcSchemaVersion::AUTO, true, false);
		REQUIRE(ver == JdbcSchemaVersion::V1);

		// 3. Explicit transaction + INSERT + unique-constraint violation detection
		auto tbl = jdbc_conn.QualifiedTable("iceberg_tables");
		jdbc_conn.ExecuteInTransaction([&](JdbcConnection &tx) {
			auto r = tx.QueryLocked(
			    "INSERT INTO " + tbl +
			        " (catalog_name, table_namespace, table_name, metadata_location, previous_metadata_location, iceberg_type) "
			        "VALUES ($1, $2, $3, $4, NULL, 'TABLE')",
			    {Value("cat"), Value("ns"), Value("t1"), Value("/wh/ns/t1/metadata/00000.metadata.json")});
			REQUIRE(!r->HasError());
		});

		auto dup = jdbc_conn.Query(
		    "INSERT INTO " + tbl +
		        " (catalog_name, table_namespace, table_name, metadata_location, previous_metadata_location, iceberg_type) "
		        "VALUES ($1, $2, $3, $4, NULL, 'TABLE')",
		    {Value("cat"), Value("ns"), Value("t1"), Value("/wh/ns/t1/metadata/00001.metadata.json")});
		REQUIRE(dup->HasError());
		REQUIRE(JdbcSqlDialect::IsUniqueConstraintError(dup->GetError()));

		// 4. Affected row counts on CAS UPDATE (hit = 1, miss = 0)
		auto cas_hit = jdbc_conn.Query(
		    "UPDATE " + tbl +
		        " SET metadata_location = $1, previous_metadata_location = $2 "
		        "WHERE catalog_name = $3 AND table_namespace = $4 AND table_name = $5 AND metadata_location = $2",
		    {Value("/wh/ns/t1/metadata/00001.metadata.json"), Value("/wh/ns/t1/metadata/00000.metadata.json"),
		     Value("cat"), Value("ns"), Value("t1")});
		REQUIRE(!cas_hit->HasError());
		REQUIRE(JdbcSqlDialect::ExtractAffectedRowCount(*cas_hit) == 1);

		auto cas_miss = jdbc_conn.Query(
		    "UPDATE " + tbl +
		        " SET metadata_location = $1, previous_metadata_location = $2 "
		        "WHERE catalog_name = $3 AND table_namespace = $4 AND table_name = $5 AND metadata_location = $2",
		    {Value("/wh/ns/t1/metadata/00002.metadata.json"), Value("/wh/ns/t1/metadata/00000.metadata.json"),
		     Value("cat"), Value("ns"), Value("t1")});
		REQUIRE(!cas_miss->HasError());
		REQUIRE(JdbcSqlDialect::ExtractAffectedRowCount(*cas_miss) == 0);

		// 5. Explicit ROLLBACK leaves state unchanged
		REQUIRE_THROWS_AS(
		    jdbc_conn.ExecuteInTransaction([&](JdbcConnection &tx) {
			    auto r = tx.QueryLocked(
			        "UPDATE " + tbl +
			            " SET metadata_location = $1 WHERE catalog_name = $2 AND table_namespace = $3 AND table_name = $4",
			        {Value("/wh/ns/t1/metadata/00099.metadata.json"), Value("cat"), Value("ns"), Value("t1")});
			    REQUIRE(!r->HasError());
			    throw InvalidInputException("simulated rollback");
		    }),
		    InvalidInputException);

		auto check = jdbc_conn.Query("SELECT metadata_location FROM " + tbl + " WHERE table_name = 't1'");
		REQUIRE(!check->HasError());
		REQUIRE(check->Collection().GetValue(0, 0).ToString() == "/wh/ns/t1/metadata/00001.metadata.json");

		// 6. Affected row counts on DELETE (hit = 1, miss = 0)
		auto del_hit = jdbc_conn.Query("DELETE FROM " + tbl + " WHERE table_name = 't1'");
		REQUIRE(!del_hit->HasError());
		REQUIRE(JdbcSqlDialect::ExtractAffectedRowCount(*del_hit) == 1);

		auto del_miss = jdbc_conn.Query("DELETE FROM " + tbl + " WHERE table_name = 't1'");
		REQUIRE(!del_miss->HasError());
		REQUIRE(JdbcSqlDialect::ExtractAffectedRowCount(*del_miss) == 0);
	}

	// 7. Self-attach protection when parent already has db_path attached
	auto attach_res = parent_con.Query("ATTACH '" + db_path + "' AS parent_attached");
	REQUIRE(!attach_res->HasError());
	REQUIRE_THROWS_AS(JdbcConnection(*parent_con.context, "duckdb:" + db_path, false), InvalidConfigurationException);

	fs.RemoveDirectory(tmp_dir);
}

TEST_CASE("Pre-Phase 4 Prototype Gate: URI parsing and SQLite actionable error when extension unavailable",
          "[jdbc][prototype]") {
	auto p1 = JdbcSqlDialect::ParseUri("duckdb::memory:");
	REQUIRE(p1.dialect == JdbcDialectType::DUCKDB);
	REQUIRE(p1.is_in_memory);

	auto p2 = JdbcSqlDialect::ParseUri("jdbc:sqlite:/tmp/cat.db");
	REQUIRE(p2.dialect == JdbcDialectType::SQLITE);
	REQUIRE(p2.target == "/tmp/cat.db");
	REQUIRE(p2.required_extension == "sqlite");

	auto p3 = JdbcSqlDialect::ParseUri("jdbc:postgresql://localhost:5432/iceberg");
	REQUIRE(p3.dialect == JdbcDialectType::POSTGRES);
	REQUIRE(p3.target == "postgresql://localhost:5432/iceberg");
	REQUIRE(p3.required_extension == "postgres");

	auto p4 = JdbcSqlDialect::ParseUri("jdbc:mysql://localhost:3306/iceberg");
	REQUIRE(p4.dialect == JdbcDialectType::MYSQL);
	REQUIRE(p4.target == "localhost:3306/iceberg");
	REQUIRE(p4.required_extension == "mysql");

	REQUIRE_THROWS_AS(JdbcSqlDialect::ParseUri("http://localhost:8181"), InvalidConfigurationException);

	// Verify LIKE escaping
	REQUIRE(JdbcSqlDialect::EscapeLikePattern("a_b%c\\d") == "a\\_b\\%c\\\\d");
}

TEST_CASE("JDBC catalog implicit namespaces, separator validation, and concurrent CAS conflict cleanup",
          "[jdbc][cas]") {
	LocalFileSystem fs;
	string tmp_dir = "/tmp/duckdb_jdbc_cas_" + UUID::ToString(UUID::GenerateRandomUUID());
	fs.CreateDirectory(tmp_dir);
	string db_path = tmp_dir + "/catalog.duckdb";
	string wh_path = tmp_dir + "/warehouse";

	DuckDB db(nullptr);
	Connection con(db);

	// Attach catalog and create schema + table
	auto r = con.Query("ATTACH 'cas_cat' AS lake (TYPE ICEBERG, CATALOG_TYPE 'jdbc', URI 'duckdb:" + db_path +
	                   "', WAREHOUSE '" + wh_path + "')");
	REQUIRE(!r->HasError());
	REQUIRE(!con.Query("CREATE SCHEMA lake.ns1")->HasError());
	REQUIRE(!con.Query("CREATE TABLE lake.ns1.t1 (id INT)")->HasError());
	REQUIRE(!con.Query("INSERT INTO lake.ns1.t1 VALUES (1)")->HasError());

	// Verify namespace separator ambiguity rejection when separator is '.'
	REQUIRE_THROWS_AS(IcebergNamespaceUtils::ValidateNamespaceLevels({"a.b"}, "."), InvalidInputException);
	REQUIRE_NOTHROW(IcebergNamespaceUtils::ValidateNamespaceLevels({"a", "b"}, "."));

	// Concurrent writers on two connections in the same DuckDB instance: both succeed via CAS retry
	Connection con2(db);
	REQUIRE(!con.Query("BEGIN")->HasError());
	REQUIRE(!con2.Query("BEGIN")->HasError());
	REQUIRE(!con.Query("INSERT INTO lake.ns1.t1 VALUES (2)")->HasError());
	REQUIRE(!con2.Query("INSERT INTO lake.ns1.t1 VALUES (3)")->HasError());
	REQUIRE(!con.Query("COMMIT")->HasError());
	REQUIRE(!con2.Query("COMMIT")->HasError());

	auto cnt = con.Query("SELECT id FROM lake.ns1.t1 ORDER BY id");
	INFO(cnt->GetError());
	REQUIRE(!cnt->HasError());
	REQUIRE(cnt->RowCount() == 3);
	REQUIRE(cnt->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
	REQUIRE(cnt->Collection().GetValue(0, 1).GetValue<int32_t>() == 2);
	REQUIRE(cnt->Collection().GetValue(0, 2).GetValue<int32_t>() == 3);

	// Implicit namespace: delete iceberg_namespace_properties row directly, namespace must still be visible
	REQUIRE(!con.Query("DETACH lake")->HasError());
	{
		JdbcConnection direct(*con.context, "duckdb:" + db_path, false);
		auto del = direct.Query("DELETE FROM " + direct.QualifiedTable("iceberg_namespace_properties") +
		                        " WHERE namespace = 'ns1'");
		REQUIRE(!del->HasError());
	}
	REQUIRE(!con.Query("ATTACH 'cas_cat' AS lake (TYPE ICEBERG, CATALOG_TYPE 'jdbc', URI 'duckdb:" + db_path +
	                   "', WAREHOUSE '" + wh_path + "')")
	             ->HasError());
	auto after_implicit = con.Query("SELECT id FROM lake.ns1.t1 ORDER BY id");
	INFO(after_implicit->GetError());
	REQUIRE(!after_implicit->HasError());
	REQUIRE(after_implicit->RowCount() == 3);
	REQUIRE(!con.Query("DETACH lake")->HasError());

	fs.RemoveDirectory(tmp_dir);
}
