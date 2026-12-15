from uuid import uuid4

import pytest

from duckdb_unittest import DuckDBUnittestRunner
from scripts.data_generators.tests.v4_fixture.reference_leaf import reference_writer


@pytest.mark.requires_spark(">=4.1")
@pytest.mark.requires_capabilities("format_v4")
def test_v4_root_append(spark_con, unittest_binary, unittest_test_config, print_unittest_stdin):
    table = f"default.root_append_{uuid4().hex}"
    duck_table = f"my_datalake.{table}"
    projection = "id, _row_id, _last_updated_sequence_number"
    rows = [(10, 0, 1), (20, 1, 1), (30, 2, 2), (40, 3, 3), (50, 4, 4), (60, 5, 5)]

    def duckdb():
        return DuckDBUnittestRunner(unittest_binary, test_config=unittest_test_config, print_stdin=print_unittest_stdin)

    try:
        with duckdb() as test:
            test.statement_ok("SET iceberg_root_manifest_max_inlined_data_files = 2")
            test.statement_ok(f"CREATE TABLE {duck_table} (id INT) WITH ('format-version'=4)")
            test.statement_ok(f"INSERT INTO {duck_table} VALUES (10), (20)")
            test.statement_ok(f"INSERT INTO {duck_table} VALUES (30)")
            test.statement_ok(f"INSERT INTO {duck_table} VALUES (40)")

        # Append to a root written by the other engine in both directions. Spark changes the partition spec
        # and includes typed content statistics in its root.
        spark_con.sql(f"ALTER TABLE {table} ADD PARTITION FIELD id")
        spark_con.sql(f"INSERT INTO {table} VALUES (50)")
        with duckdb() as test:
            # Move Spark's direct file (including typed stats) into a DuckDB leaf.
            test.statement_ok("SET iceberg_root_manifest_max_inlined_data_files = 0")
            test.statement_ok(f"INSERT INTO {duck_table} VALUES (60)")

        spark_con.catalog.refreshTable(table)
        snapshots = spark_con.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at").collect()
        assert len(snapshots) == 5
        jtable = spark_con.sparkContext._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark_con._jsparkSession, f"{spark_con.catalog.currentCatalog()}.{table}"
        )
        with reference_writer(spark_con, jtable) as reader:
            leaves = list(reader.readRoot(jtable.currentSnapshot()))
            assert sorted(f.recordCount() for f in leaves) == [2, 3]
            assert all(
                f.contentType().name() == "DATA_MANIFEST" and f.manifestInfo().formatVersion() == 4 for f in leaves
            )
        with duckdb() as test:
            for sequence, snapshot in enumerate(snapshots, start=1):
                expected = rows[: sequence + 1]
                test.query(
                    "III",
                    f"SELECT {projection} FROM {duck_table} AT (VERSION => {snapshot.snapshot_id}) ORDER BY id",
                    expected,
                )
                sql = f"SELECT {projection} FROM {table} VERSION AS OF {snapshot.snapshot_id} ORDER BY id"
                assert [tuple(row) for row in spark_con.sql(sql).collect()] == expected
    finally:
        spark_con.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.requires_spark(">=4.1")
@pytest.mark.requires_capabilities("format_v4")
def test_v4_upgrade_with_delete_manifest(spark_con, unittest_binary, unittest_test_config, print_unittest_stdin):
    table = f"default.root_upgrade_{uuid4().hex}"
    duck_table = f"my_datalake.{table}"
    projection = "id, _row_id, _last_updated_sequence_number"
    history = [[(1, 0, 1), (2, 1, 1)], [(2, 1, 1)], [(2, 1, 1), (3, 2, 3)], [(2, 1, 1), (3, 2, 3), (4, 3, 4)]]
    try:
        with DuckDBUnittestRunner(
            unittest_binary, test_config=unittest_test_config, print_stdin=print_unittest_stdin
        ) as test:
            test.statement_ok(f"CREATE TABLE {duck_table} (id INT) WITH ('format-version'=3)")
            test.statement_ok(f"INSERT INTO {duck_table} VALUES (1), (2)")
            test.statement_ok(f"DELETE FROM {duck_table} WHERE id=1")
            test.statement_ok(f"ALTER TABLE {duck_table} SET ('format-version'=4)")
            test.statement_ok(f"INSERT INTO {duck_table} VALUES (3)")
            test.statement_ok(f"INSERT INTO {duck_table} VALUES (4)")

        jvm = spark_con.sparkContext._jvm
        jtable = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark_con._jsparkSession, f"{spark_con.catalog.currentCatalog()}.{table}"
        )
        snapshots = sorted(jtable.snapshots(), key=lambda snapshot: snapshot.sequenceNumber())
        assert len(snapshots) == 4
        with DuckDBUnittestRunner(
            unittest_binary, test_config=unittest_test_config, print_stdin=print_unittest_stdin
        ) as test:
            for snapshot, expected in zip(snapshots, history):
                test.query(
                    "III",
                    f"SELECT {projection} FROM {duck_table} AT (VERSION => {snapshot.snapshotId()}) ORDER BY id",
                    expected,
                )

        for snapshot, expected in zip(snapshots[:2], history):
            sql = f"SELECT {projection} FROM {table} VERSION AS OF {snapshot.snapshotId()} ORDER BY id"
            assert [tuple(row) for row in spark_con.sql(sql).collect()] == expected

        # This Spark runtime cannot plan legacy delete manifests in a V4 scan. Its reference manifest reader can
        # independently verify the original Avro references and the identities assigned in each DuckDB root.
        legacy = {m.path() for m in snapshots[1].allManifests(jtable.io())}
        assert len(legacy) == 2
        with reference_writer(spark_con, jtable) as reader:
            for snapshot in snapshots[2:]:
                files = list(reader.readRoot(snapshot))
                manifests = [f for f in files if f.fileFormat().name() == "AVRO"]
                assert {f.location() for f in manifests} == legacy
                assert {f.contentType().name() for f in manifests} == {"DATA_MANIFEST", "DELETE_MANIFEST"}
                direct = [f.tracking() for f in files if f.contentType().name() == "DATA"]
                identities = [
                    (t.firstRowId(), t.dataSequenceNumber(), t.fileSequenceNumber(), t.snapshotId()) for t in direct
                ]
                assert sorted(identities) == [
                    (s - 1, s, s, snapshots[s - 1].snapshotId()) for s in range(3, snapshot.sequenceNumber() + 1)
                ]
    finally:
        spark_con.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.requires_spark(">=4.1")
@pytest.mark.requires_capabilities("format_v4")
def test_append_to_masked_reference_root(spark_con, unittest_binary, unittest_test_config, print_unittest_stdin):
    table = f"default.masked_append_{uuid4().hex}"
    duck_table = f"my_datalake.{table}"
    try:
        # Build the same two-file Avro child as the reference_upgrade fixture. The Java helper masks one
        # physical position in it and moves the direct data file into a Parquet leaf.
        spark_con.sql(f"CREATE TABLE {table} (id INT) USING iceberg TBLPROPERTIES ('format-version'='3')")
        spark_con.sql(f"INSERT INTO {table} SELECT CAST((id + 1) * 10 AS INT) FROM range(0, 2, 1, 2)")
        spark_con.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('format-version'='4')")
        spark_con.sql(f"INSERT INTO {table} VALUES (30)")

        jvm = spark_con.sparkContext._jvm
        jtable = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark_con._jsparkSession, f"{spark_con.catalog.currentCatalog()}.{table}"
        )
        with reference_writer(spark_con, jtable) as writer:
            writer.maskUpgradedManifest()
        jtable.refresh()
        next_row_id = jtable.operations().current().nextRowId()

        with DuckDBUnittestRunner(
            unittest_binary, test_config=unittest_test_config, print_stdin=print_unittest_stdin
        ) as test:
            test.statement_ok(
                f"CREATE TEMP TABLE before_append AS SELECT id, _row_id, _last_updated_sequence_number FROM {duck_table}"
            )
            test.query("II", "SELECT count(*), min(id) IN (10, 20) AND max(id) = 30 FROM before_append", [(2, True)])
            test.statement_ok("SET iceberg_root_manifest_max_inlined_data_files = 0")
            test.statement_ok(f"INSERT INTO {duck_table} VALUES (40)")
            test.query(
                "III",
                f"SELECT id, _row_id, _last_updated_sequence_number FROM {duck_table} EXCEPT ALL FROM before_append",
                [(40, next_row_id, 4)],
            )
            test.query(
                "III",
                f"FROM before_append EXCEPT ALL SELECT id, _row_id, _last_updated_sequence_number FROM {duck_table}",
                [],
            )
    finally:
        spark_con.sql(f"DROP TABLE IF EXISTS {table}")
