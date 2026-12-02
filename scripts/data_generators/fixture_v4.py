"""Create a populated V4 table with the Apache Iceberg nightly writer on fixture-latest."""

from dataclasses import replace

from scripts.data_generators.connections.spark_rest import IcebergSparkRest
from scripts.data_generators.integration_config import (
    resolve_active_catalog,
    resolve_pyspark_runtime,
)


def create_table() -> None:
    resolve_active_catalog(allowed_catalogs=("fixture-latest",), purpose="V4 fixture generation")
    runtime, _ = resolve_pyspark_runtime(purpose="V4 fixture generation")

    # The regular fixture-latest generator uses Iceberg 1.11, before adaptive metadata writes.
    writer = IcebergSparkRest(
        runtime=replace(runtime, iceberg_library_version="1.13.0-SNAPSHOT"),
        package_repository="https://repository.apache.org/content/repositories/snapshots/",
    )
    try:
        spark = writer.con
        table = "demo.v4_fixture.reference_append"
        spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.v4_fixture")
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg TBLPROPERTIES ('format-version'='4')")
        spark.sql(f"INSERT INTO {table} VALUES (11), (42)")
        spark.catalog.refreshTable(table)

        jvm = spark.sparkContext._jvm
        loaded = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)
        metadata = loaded.operations().current()
        snapshot = metadata.currentSnapshot()
        root_manifest = snapshot.rootManifestLocation()
        assert metadata.formatVersion() == 4, f"Unexpected format version {metadata.formatVersion()}"
        assert root_manifest and root_manifest.endswith(".parquet"), (
            f"Expected a Parquet root manifest, got {root_manifest!r}"
        )
        assert snapshot.manifestListLocation() is None, "V4 append produced a legacy manifest list"
        rows = [row.id for row in spark.sql(f"SELECT id FROM {table} ORDER BY id").collect()]
        assert rows == [11, 42], f"Unexpected V4 rows {rows}"
        print(f"{table} verified with {jvm.org.apache.iceberg.IcebergBuild.fullVersion()}\n{root_manifest}")
    finally:
        writer.close()


if __name__ == "__main__":
    create_table()
