import subprocess
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from scripts.data_generators.tests.base import IcebergTest


@contextmanager
def reference_writer(spark, table):
    # Iceberg's manifest writer is package-private. Compile against the driver
    # jar and load the helper in the same JVM package and class loader.
    jvm = spark.sparkContext._jvm
    iceberg_class = table.getClass()
    jar = iceberg_class.getProtectionDomain().getCodeSource().getLocation().toURI()
    javac = Path(jvm.java.lang.System.getProperty("java.home")) / "bin" / "javac"
    source = Path(__file__).with_name("ReferenceLeafWriter.java")
    with TemporaryDirectory() as classes:
        subprocess.run([javac, "-cp", jvm.java.io.File(jar).getPath(), "-d", classes, source], check=True)
        iceberg_class.getClassLoader().addURL(jvm.java.io.File(classes).toURI().toURL())
        yield jvm.org.apache.iceberg.ReferenceLeafWriter(table)


@IcebergTest.register()
class Test(IcebergTest):
    required_format_version = 4

    def __init__(self):
        super().__init__(__file__, write_intermediates=False)

    def generate(self, con):
        super().generate(con)
        spark = con.con
        # Stage a Spark append so the JVM writer can publish its files through leaves.
        staging = spark.newSession()
        staging.catalog.setCurrentCatalog(spark.catalog.currentCatalog())
        staging.conf.set("spark.wap.id", "stage-leaf-files")
        staging.sql(f"""
            INSERT INTO {self.qualified_name}
            SELECT part * 10 + offset, part FROM range(2052) AS parts(part)
            LATERAL VIEW explode(IF(part = 1, array(0, 1), array(0))) offsets AS offset
        """)

        jvm = spark.sparkContext._jvm
        name = f"{spark.catalog.currentCatalog()}.{self.qualified_name}"
        table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(staging._jsparkSession, name)
        table.refresh()
        assert table.currentSnapshot() is None
        (staged,) = table.snapshots()
        with reference_writer(spark, table) as writer:
            writer.publish(staged)

        spark.catalog.refreshTable(self.qualified_name)
        table.refresh()
        current = table.currentSnapshot()
        rows_sql = f"SELECT id, _row_id, _last_updated_sequence_number FROM {self.qualified_name}"
        probe = "WHERE part IN (0, 1, 17, 2049, 2050, 2051) ORDER BY id"
        previous = spark.sql(f"{rows_sql} VERSION AS OF {current.parentId()} {probe}").collect()
        assert [tuple(row) for row in previous] == [
            (0, 2053, 2), (10, 2054, 2), (11, 2055, 2), (170, 2071, 1),
            (20490, 4103, 2), (20500, 4104, 2), (20510, 4105, 2),
        ]
        rows = spark.sql(f"{rows_sql} {probe}").collect()
        assert [tuple(row) for row in rows] == [(0, 2053, 2), (170, 2071, 1), (20500, 4104, 2), (20510, 4105, 2)]
