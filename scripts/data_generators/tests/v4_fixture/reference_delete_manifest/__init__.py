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
        name = self.qualified_name
        table = spark.sparkContext._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
        with reference_writer(spark, table) as writer:
            # Write two equality deletes in one Avro manifest so the later root can mask just one.
            equality_manifest = writer.addEqualityDeletes(table)
            spark.catalog.refreshTable(name)
            spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('format-version'='3')")
            spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES (20,2),(21,2) t(id,part)")
            spark.sql(f"DELETE FROM {name} WHERE id=21")
            files = spark.sql(f"SELECT DISTINCT content, upper(file_format) FROM {name}.files WHERE content <> 0").collect()
            assert {tuple(row) for row in files} == {(1, "PARQUET"), (2, "PARQUET"), (1, "PUFFIN")}
            assert [row.id for row in spark.sql(f"SELECT id FROM {name} ORDER BY id").collect()] == [0, 3, 10, 20]
            spark.sql(f"ALTER TABLE {name} SET TBLPROPERTIES ('format-version'='4')")
            spark.sql(f"ALTER TABLE {name} ADD PARTITION FIELD part")
            spark.sql(f"INSERT INTO {name} VALUES (2,0)")
            table.refresh()
            writer.maskEqualityDelete(equality_manifest)
