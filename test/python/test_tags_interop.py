from uuid import uuid4

import pytest

from duckdb_unittest import DuckDBUnittestRunner


def _rows(spark_con, query):
    return sorted(tuple(row) for row in spark_con.sql(query).collect())


@pytest.mark.requires_spark(">=3.5")
@pytest.mark.requires_capabilities("snapshot_refs")
def test_spark_reads_duckdb_tags(spark_con, rest_catalog, unittest_binary, unittest_test_config, print_unittest_stdin):
    table = "default.tags_from_duckdb_" + uuid4().hex
    duck_table = f"my_datalake.{table}"
    spark_con.sql(f"CREATE TABLE {table} (id INT) USING iceberg")
    try:
        spark_con.sql(f"INSERT INTO {table} VALUES (1)")
        first = rest_catalog.load_table(table).current_snapshot().snapshot_id

        with DuckDBUnittestRunner(
            unittest_binary, test_config=unittest_test_config, print_stdin=print_unittest_stdin
        ) as test:
            test.statement_ok(f"FROM iceberg_create_tag('{duck_table}', 'v1', retain := INTERVAL 30 MINUTES)")
            test.statement_ok(f"ALTER TABLE {duck_table} ADD COLUMN extra INTEGER")
            test.statement_ok(f"INSERT INTO {duck_table} VALUES (2, 20)")
            test.statement_ok(f"FROM iceberg_create_tag('{duck_table}', 'v2')")

        refs = rest_catalog.load_table(table).refs()
        assert refs["v1"].snapshot_ref_type.value == "tag"
        assert refs["v1"].snapshot_id == first
        assert refs["v1"].max_ref_age_ms == 30 * 60 * 1000
        assert refs["v2"].snapshot_ref_type.value == "tag"
        assert refs["v2"].snapshot_id == refs["main"].snapshot_id

        spark_con.sql(f"REFRESH TABLE {table}")
        # A tag reads with the schema of its snapshot
        assert _rows(spark_con, f"SELECT * FROM {table}.tag_v1") == [(1,)]
        assert _rows(spark_con, f"SELECT * FROM {table} VERSION AS OF 'v2'") == [(1, None), (2, 20)]
        assert _rows(spark_con, f"SELECT name, type, max_reference_age_in_ms FROM {table}.refs") == [
            ("main", "BRANCH", None),
            ("v1", "TAG", 30 * 60 * 1000),
            ("v2", "TAG", None),
        ]
    finally:
        spark_con.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.requires_spark(">=3.5")
@pytest.mark.requires_capabilities("snapshot_refs")
def test_duckdb_reads_and_changes_spark_tags(
    spark_con, rest_catalog, unittest_binary, unittest_test_config, print_unittest_stdin
):
    table = "default.tags_from_spark_" + uuid4().hex
    duck_table = f"my_datalake.{table}"
    spark_con.sql(f"CREATE TABLE {table} (id INT) USING iceberg")
    try:
        spark_con.sql(f"INSERT INTO {table} VALUES (1)")
        spark_con.sql(f"ALTER TABLE {table} CREATE TAG v1 RETAIN 7 DAYS")
        spark_con.sql(f"ALTER TABLE {table} CREATE BRANCH b")
        spark_con.sql(f"INSERT INTO {table}.branch_b VALUES (2)")
        spark_con.sql(f"INSERT INTO {table} VALUES (3)")
        branch_head = rest_catalog.load_table(table).refs()["b"].snapshot_id

        with DuckDBUnittestRunner(
            unittest_binary, test_config=unittest_test_config, print_stdin=print_unittest_stdin
        ) as test:
            test.query("I", f"FROM {duck_table} AT (VERSION => 'v1') ORDER BY id", [(1,)])
            test.query("I", f"FROM {duck_table} AT (VERSION => 'b') ORDER BY id", [(1,), (2,)])
            test.query(
                "TTI",
                f"SELECT name, type, max_reference_age_in_ms FROM iceberg_refs('{duck_table}') WHERE name = 'v1'",
                [("v1", "TAG", 7 * 24 * 60 * 60 * 1000)],
            )
            # A Spark branch is not a tag
            test.statement_error(f"FROM iceberg_replace_tag('{duck_table}', 'b')", "Ref b is a branch not a tag")
            test.statement_error(f"FROM iceberg_drop_tag('{duck_table}', 'b')", "Ref b is a branch not a tag")
            # Replacing moves the tag to main and keeps Spark's retention
            test.statement_ok(f"FROM iceberg_replace_tag('{duck_table}', 'v1')")
            test.query(
                "TI",
                f"SELECT type, max_reference_age_in_ms FROM iceberg_refs('{duck_table}') WHERE name = 'v1'",
                [("TAG", 7 * 24 * 60 * 60 * 1000)],
            )
            test.query("I", f"FROM {duck_table} AT (VERSION => 'v1') ORDER BY id", [(1,), (3,)])
            test.statement_ok(f"FROM iceberg_drop_tag('{duck_table}', 'v1')")
            test.statement_ok(f"FROM iceberg_create_tag('{duck_table}', 'v3')")

        refs = rest_catalog.load_table(table).refs()
        assert "v1" not in refs
        assert refs["v3"].snapshot_id == refs["main"].snapshot_id
        # DuckDB's tag commits leave Spark's branch where it was
        assert refs["b"].snapshot_ref_type.value == "branch"
        assert refs["b"].snapshot_id == branch_head
        spark_con.sql(f"REFRESH TABLE {table}")
        assert _rows(spark_con, f"SELECT id FROM {table}.tag_v3") == [(1,), (3,)]
        assert _rows(spark_con, f"SELECT id FROM {table}.branch_b") == [(1,), (2,)]
    finally:
        spark_con.sql(f"DROP TABLE IF EXISTS {table}")
