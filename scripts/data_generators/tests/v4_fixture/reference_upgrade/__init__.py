from scripts.data_generators.tests.base import IcebergTest
from scripts.data_generators.tests.v4_fixture.reference_leaf import reference_writer


@IcebergTest.register()
class Test(IcebergTest):
    required_format_version = 4

    def __init__(self):
        super().__init__(__file__, write_intermediates=False)

    def generate(self, con):
        super().generate(con)
        spark = con.con
        table = spark.sparkContext._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
            spark._jsparkSession, self.qualified_name
        )
        current = table.currentSnapshot()
        previous = table.snapshot(current.parentId())
        assert current.rootManifestLocation().endswith(".parquet")
        assert previous.manifestListLocation().endswith(".avro")
        rows = spark.sql(f"SELECT id FROM {self.qualified_name} VERSION AS OF {previous.snapshotId()}").collect()
        assert sorted(row.id for row in rows) == [11, 12]
        with reference_writer(spark, table) as writer:
            writer.maskUpgradedManifest()
