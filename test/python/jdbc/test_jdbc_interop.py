import os
import sqlite3
import subprocess
from pathlib import Path

import pytest


def _find_duckdb_cli() -> str | None:
    repo_root = Path(__file__).resolve().parents[3]
    for cfg in ("reldebug", "release", "debug"):
        candidate = repo_root / "build" / cfg / "duckdb"
        if candidate.exists():
            return str(candidate)
    return None


def _duckdb_has_sqlite_extension(cli: str) -> bool:
    proc = subprocess.run(
        [cli, "-c", "LOAD sqlite; SELECT 1;"],
        capture_output=True,
        text=True,
    )
    return proc.returncode == 0


@pytest.fixture
def duckdb_cli():
    cli = _find_duckdb_cli()
    if not cli:
        pytest.skip("DuckDB CLI binary not built")
    if not _duckdb_has_sqlite_extension(cli):
        pytest.skip("DuckDB sqlite extension is not installed/available")
    return cli


def test_pyiceberg_sql_catalog_roundtrip(tmp_path: Path, duckdb_cli: str):
    """PyIceberg SqlCatalog (SQLite) <-> DuckDB JDBC catalog round-trip."""
    pyarrow = pytest.importorskip("pyarrow")
    pyiceberg_sql = pytest.importorskip("pyiceberg.catalog.sql")

    db_path = tmp_path / "pyiceberg_cat.db"
    wh_path = tmp_path / "warehouse"
    wh_path.mkdir()

    catalog = pyiceberg_sql.SqlCatalog(
        "test_jdbc",
        **{
            "uri": f"sqlite:///{db_path}",
            "warehouse": f"file://{wh_path}",
        },
    )
    catalog.create_namespace("py_ns")
    arrow_tbl = pyarrow.table({"id": [1, 2, 3], "name": ["a", "b", "c"]})
    tbl = catalog.create_table("py_ns.items", schema=arrow_tbl.schema)
    tbl.append(arrow_tbl)

    # DuckDB reads, mutates, and creates a new table + view in the same SQLite catalog
    sql = f"""
    LOAD sqlite;
    ATTACH 'test_jdbc' AS lake (
        TYPE ICEBERG,
        CATALOG_TYPE 'jdbc',
        URI 'sqlite:{db_path}',
        WAREHOUSE '{wh_path}'
    );
    INSERT INTO lake.py_ns.items VALUES (4, 'd');
    CREATE SCHEMA lake.duck_ns;
    CREATE TABLE lake.duck_ns.created_by_duck AS SELECT 10 AS k, 'hello' AS v;
    SELECT count(*) FROM lake.py_ns.items;
    """
    proc = subprocess.run([duckdb_cli, "-csv", "-noheader", "-c", sql], capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip().splitlines()[-1] == "4"

    # PyIceberg reads back DuckDB's mutation and newly created table
    reloaded = catalog.load_table("py_ns.items").scan().to_arrow()
    assert sorted(reloaded.column("id").to_pylist()) == [1, 2, 3, 4]

    duck_tbl = catalog.load_table("duck_ns.created_by_duck").scan().to_arrow()
    assert duck_tbl.column("k").to_pylist() == [10]
    assert duck_tbl.column("v").to_pylist() == ["hello"]


@pytest.mark.requires_spark
def test_pyspark_jdbc_catalog_roundtrip_and_v3(tmp_path: Path, duckdb_cli: str):
    """PySpark JdbcCatalog (SQLite) <-> DuckDB JDBC catalog round-trip including implicit namespaces and v3."""
    pyspark_sql = pytest.importorskip("pyspark.sql")
    SparkSession = pyspark_sql.SparkSession

    db_path = tmp_path / "spark_cat.db"
    wh_path = tmp_path / "spark_wh"
    wh_path.mkdir()

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("duckdb-iceberg-jdbc-interop")
        .config("spark.sql.catalog.jdbc_cat", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.jdbc_cat.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
        .config("spark.sql.catalog.jdbc_cat.uri", f"jdbc:sqlite:{db_path}")
        .config("spark.sql.catalog.jdbc_cat.warehouse", str(wh_path))
        .getOrCreate()
    )
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS jdbc_cat.spark_ns")
        spark.sql(
            "CREATE TABLE jdbc_cat.spark_ns.v3_tbl (id INT, val STRING) "
            "USING iceberg TBLPROPERTIES ('format-version'='3')"
        )
        spark.sql("INSERT INTO jdbc_cat.spark_ns.v3_tbl VALUES (1, 'one'), (2, 'two')")

        # Create an implicit namespace by removing its iceberg_namespace_properties row
        conn = sqlite3.connect(db_path)
        conn.execute("DELETE FROM iceberg_namespace_properties WHERE namespace = 'spark_ns'")
        conn.commit()
        conn.close()

        sql = f"""
        LOAD sqlite;
        ATTACH 'jdbc_cat' AS lake (
            TYPE ICEBERG,
            CATALOG_TYPE 'jdbc',
            URI 'jdbc:sqlite:{db_path}',
            WAREHOUSE '{wh_path}'
        );
        INSERT INTO lake.spark_ns.v3_tbl VALUES (3, 'three');
        SELECT count(*) FROM lake.spark_ns.v3_tbl;
        """
        proc = subprocess.run([duckdb_cli, "-csv", "-noheader", "-c", sql], capture_output=True, text=True)
        assert proc.returncode == 0, proc.stderr
        assert proc.stdout.strip().splitlines()[-1] == "3"

        rows = sorted(spark.sql("SELECT id, val FROM jdbc_cat.spark_ns.v3_tbl").collect())
        assert [(r.id, r.val) for r in rows] == [(1, "one"), (2, "two"), (3, "three")]
    finally:
        spark.stop()
