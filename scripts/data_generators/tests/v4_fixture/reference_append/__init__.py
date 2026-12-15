from datetime import date

from scripts.data_generators.tests.base import IcebergTest


@IcebergTest.register()
class Test(IcebergTest):
    required_format_version = 4

    def __init__(self):
        super().__init__(__file__, write_intermediates=False)

    def generate(self, con):
        super().generate(con)
        spark = con.con
        spark.catalog.refreshTable(self.qualified_name)
        jvm = spark.sparkContext._jvm
        table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark._jsparkSession, self.qualified_name
        )
        metadata = table.operations().current()
        assert metadata.formatVersion() == 4
        snapshot = metadata.currentSnapshot()
        root_manifest = snapshot.rootManifestLocation()
        assert root_manifest and root_manifest.endswith(".parquet"), (
            f"Expected a Parquet root manifest, got {root_manifest!r}"
        )
        assert snapshot.manifestListLocation() is None, "V4 append produced a legacy manifest list"
        rows = spark.sql(
            f"SELECT id, part, _row_id, _last_updated_sequence_number FROM {self.qualified_name} ORDER BY id"
        ).collect()
        assert [tuple(row) for row in rows] == [(11, None, 0, 1), (42, date(2025, 3, 17), 1, 2)]
        writer = jvm.org.apache.iceberg.IcebergBuild.fullVersion()
        print(f"{self.qualified_name} verified with {writer}\n{root_manifest}")
