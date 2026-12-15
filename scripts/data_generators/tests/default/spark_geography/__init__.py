from scripts.data_generators.tests.base import IcebergTest


@IcebergTest.register()
class Test(IcebergTest):
    # Needs a Spark runtime that writes geography (Spark 4.1 with Iceberg 1.12 or later, today only 4.1-nightly) and a
    # catalog config with SPARK_GEOGRAPHY_SUPPORT
    required_capabilities = frozenset({"geography"})

    def __init__(self):
        # Spark's own Parquet writer can't write geography, so the snapshots aren't copied to intermediates
        super().__init__(__file__, write_intermediates=False)

    def setup(self, con):
        # Spark 4.1 keeps the GEOGRAPHY type and the ST functions behind this setting
        con.con.conf.set("spark.sql.geospatial.enabled", "true")
