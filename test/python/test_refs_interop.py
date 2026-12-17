from uuid import uuid4

import pytest

from duckdb_unittest import DuckDBUnittestRunner


def _rows(spark_con, query):
    return sorted(tuple(row) for row in spark_con.sql(query).collect())


@pytest.mark.requires_spark(">=3.5")
@pytest.mark.requires_capabilities("snapshot_refs")
def test_spark_reads_and_fast_forwards_duckdb_refs(
    spark_con, rest_catalog, unittest_binary, unittest_test_config, print_unittest_stdin
):
    table = "default.refs_from_duckdb_" + uuid4().hex
    duck_table = f"my_datalake.{table}"
    spark_con.sql(f"CREATE TABLE {table} (id INT) USING iceberg")
    try:
        spark_con.sql(f"INSERT INTO {table} VALUES (1)")
        first = rest_catalog.load_table(table).current_snapshot().snapshot_id

        with DuckDBUnittestRunner(
            unittest_binary, test_config=unittest_test_config, print_stdin=print_unittest_stdin
        ) as test:
            test.statement_ok(f"FROM iceberg_create_tag('{duck_table}', 'v1', max_reference_age_in_ms := 1800000)")
            test.statement_ok(
                f"FROM iceberg_create_branch('{duck_table}', 'audit', max_reference_age_in_ms := 604800000, "
                "min_snapshots_to_keep := 2, max_snapshot_age_in_ms := 7200000)"
            )
            test.statement_ok(f"INSERT INTO {duck_table}.branch_audit VALUES (2)")
            test.statement_ok(f"DELETE FROM {duck_table}.branch_audit WHERE id = 1")

        refs = rest_catalog.load_table(table).refs()
        assert refs["main"].snapshot_id == first
        assert refs["v1"].snapshot_ref_type.value == "tag"
        assert refs["v1"].snapshot_id == first
        assert refs["v1"].max_ref_age_ms == 30 * 60 * 1000
        audit = refs["audit"]
        assert audit.snapshot_ref_type.value == "branch"
        assert (audit.min_snapshots_to_keep, audit.max_snapshot_age_ms, audit.max_ref_age_ms) == (
            2,
            2 * 60 * 60 * 1000,
            7 * 24 * 60 * 60 * 1000,
        )

        spark_con.sql(f"REFRESH TABLE {table}")
        assert _rows(spark_con, f"SELECT id FROM {table}") == [(1,)]
        assert _rows(spark_con, f"SELECT id FROM {table}.tag_v1") == [(1,)]
        assert _rows(spark_con, f"SELECT id FROM {table}.branch_audit") == [(2,)]

        result = spark_con.sql(
            f"CALL {spark_con.catalog.currentCatalog()}.system.fast_forward('{table}', 'main', 'audit')"
        ).collect()
        assert [(row.branch_updated, row.previous_ref, row.updated_ref) for row in result] == [
            ("main", first, audit.snapshot_id)
        ]
        with DuckDBUnittestRunner(
            unittest_binary, test_config=unittest_test_config, print_stdin=print_unittest_stdin
        ) as test:
            test.query("I", f"FROM {duck_table}", [(2,)])
    finally:
        spark_con.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.requires_spark(">=3.5")
@pytest.mark.requires_capabilities("snapshot_refs")
def test_duckdb_reads_and_fast_forwards_spark_refs(
    spark_con, rest_catalog, unittest_binary, unittest_test_config, print_unittest_stdin
):
    table = "default.refs_from_spark_" + uuid4().hex
    duck_table = f"my_datalake.{table}"
    spark_con.sql(f"CREATE TABLE {table} (id INT) USING iceberg")
    try:
        spark_con.sql(f"INSERT INTO {table} VALUES (1)")
        spark_con.sql(f"ALTER TABLE {table} CREATE TAG v1")
        spark_con.sql(f"ALTER TABLE {table} CREATE BRANCH b RETAIN 7 DAYS WITH SNAPSHOT RETENTION 2 SNAPSHOTS")
        spark_con.sql(f"INSERT INTO {table}.branch_b VALUES (2)")
        branch_head = rest_catalog.load_table(table).refs()["b"].snapshot_id

        with DuckDBUnittestRunner(
            unittest_binary, test_config=unittest_test_config, print_stdin=print_unittest_stdin
        ) as test:
            test.query("I", f"FROM {duck_table} ORDER BY id", [(1,)])
            test.query("I", f"FROM {duck_table}.tag_v1 ORDER BY id", [(1,)])
            test.query("I", f"FROM {duck_table}.branch_b ORDER BY id", [(1,), (2,)])
            test.query("I", f"FROM {duck_table} AT (VERSION => 'b') ORDER BY id", [(1,), (2,)])
            test.query(
                "TII",
                f"SELECT name, type, min_snapshots_to_keep FROM iceberg_refs('{duck_table}') WHERE name = 'b'",
                [("b", "BRANCH", 2)],
            )
            test.statement_ok(f"INSERT INTO {duck_table}.branch_b VALUES (3)")
            test.statement_ok(f"FROM iceberg_fast_forward('{duck_table}', 'main', 'b')")
            test.query("I", f"FROM {duck_table} ORDER BY id", [(1,), (2,), (3,)])

        updated = rest_catalog.load_table(table)
        assert updated.refs()["main"].snapshot_id == updated.refs()["b"].snapshot_id
        assert updated.current_snapshot().parent_snapshot_id == branch_head
        spark_con.sql(f"REFRESH TABLE {table}")
        assert _rows(spark_con, f"SELECT id FROM {table}") == [(1,), (2,), (3,)]
    finally:
        spark_con.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.requires_spark(">=3.5")
@pytest.mark.requires_capabilities("snapshot_refs")
def test_spark_writes_duckdb_branch_of_empty_table(
    spark_con, rest_catalog, unittest_binary, unittest_test_config, print_unittest_stdin
):
    table = "default.refs_empty_" + uuid4().hex
    duck_table = f"my_datalake.{table}"
    spark_con.sql(f"CREATE TABLE {table} (id INT) USING iceberg")
    try:
        with DuckDBUnittestRunner(
            unittest_binary, test_config=unittest_test_config, print_stdin=print_unittest_stdin
        ) as test:
            test.statement_ok(f"FROM iceberg_create_branch('{duck_table}', 'audit')")

        loaded = rest_catalog.load_table(table)
        assert loaded.current_snapshot() is None
        assert list(loaded.refs()) == ["audit"]
        (empty,) = loaded.snapshots()
        assert empty.parent_snapshot_id is None
        assert empty.summary.operation.value == "append"

        spark_con.sql(f"REFRESH TABLE {table}")
        assert _rows(spark_con, f"SELECT id FROM {table}.branch_audit") == []
        spark_con.sql(f"INSERT INTO {table}.branch_audit VALUES (1)")
        with DuckDBUnittestRunner(
            unittest_binary, test_config=unittest_test_config, print_stdin=print_unittest_stdin
        ) as test:
            test.query("I", f"FROM {duck_table}.branch_audit", [(1,)])
            test.query("I", f"SELECT count(*) FROM {duck_table}", [(0,)])
    finally:
        spark_con.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.requires_capabilities("snapshot_refs")
def test_snapshot_id_tag_selector_is_read_only(
    rest_catalog, unittest_binary, unittest_test_config, print_unittest_stdin
):
    table = "default.refs_selectors_" + uuid4().hex
    duck_table = f"my_datalake.{table}"
    with DuckDBUnittestRunner(
        unittest_binary, test_config=unittest_test_config, print_stdin=print_unittest_stdin
    ) as test:
        test.statement_ok(f"CREATE TABLE {duck_table} (i INTEGER)")
        test.statement_ok(f"INSERT INTO {duck_table} VALUES (1)")
    try:
        # As Spark, 't.tag_N' reads VERSION AS OF 'N', which is snapshot N when no ref is named N
        selector = f"tag_{rest_catalog.load_table(table).current_snapshot().snapshot_id}"
        with DuckDBUnittestRunner(
            unittest_binary, test_config=unittest_test_config, print_stdin=print_unittest_stdin
        ) as test:
            test.query("I", f"FROM {duck_table}.{selector}", [(1,)])
            for statement in [
                f"INSERT INTO {duck_table}.{selector} VALUES (2)",
                f"DELETE FROM {duck_table}.{selector}",
                f"UPDATE {duck_table}.{selector} SET i = 2",
            ]:
                test.statement_error(statement, f"{selector}\": only a branch can be written")
            test.query("I", f"FROM {duck_table}", [(1,)])
    finally:
        rest_catalog.drop_table(table)
