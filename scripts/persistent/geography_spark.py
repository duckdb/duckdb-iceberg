import os
import struct

import pyspark
import pyspark.sql

DATA_GENERATION_DIR = 'data/persistent'
SCRIPT_DIR = os.path.dirname(__file__)
# Spark writes geography columns from Iceberg 1.12.0 on. That runtime is not kept in this repository: download
# iceberg-spark-runtime-4.1_2.13-1.12.0.jar from Maven Central and pass its path in ICEBERG_SPARK_RUNTIME_JAR.
SPARK_RUNTIME_PATH = os.environ.get(
    'ICEBERG_SPARK_RUNTIME_JAR',
    os.path.join(SCRIPT_DIR, '..', 'data_generators', 'iceberg-spark-runtime-4.1_2.13-1.12.0.jar'),
)
# The 'owner' property of the table is the Spark user; keep the OS login out of the fixture.
# Remove data/persistent/geography_spark before regenerating: REPLACE keeps the old files.
os.environ.setdefault('SPARK_USER', 'duckdb')

conf = pyspark.SparkConf()
conf.setMaster('local[1]')
conf.set('spark.sql.catalog.iceberg_catalog', 'org.apache.iceberg.spark.SparkCatalog')
conf.set('spark.sql.catalog.iceberg_catalog.type', 'hadoop')
conf.set('spark.sql.catalog.iceberg_catalog.warehouse', DATA_GENERATION_DIR)
conf.set('spark.jars', SPARK_RUNTIME_PATH)
conf.set('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
# Spark 4.1 keeps the GEOGRAPHY type and the ST functions behind this setting
conf.set('spark.sql.geospatial.enabled', 'true')
conf.set('spark.driver.bindAddress', '127.0.0.1')
conf.set('spark.driver.host', '127.0.0.1')
conf.set('spark.ui.enabled', 'false')
spark = pyspark.sql.SparkSession.builder.config(conf=conf).getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("ERROR")
spark.sql("USE iceberg_catalog")


def point(x, y):
    return struct.pack('<BIdd', 1, 1, x, y)


def linestring(coordinates):
    wkb = struct.pack('<BII', 1, 2, len(coordinates))
    for x, y in coordinates:
        wkb += struct.pack('<dd', x, y)
    return wkb


def polygon(ring):
    wkb = struct.pack('<BIII', 1, 3, 1, len(ring))
    for x, y in ring:
        wkb += struct.pack('<dd', x, y)
    return wkb


def geography(wkb):
    # st_geogfromwkb yields SRID 0; the column's SRID is 4326
    return "st_setsrid(st_geogfromwkb(X'%s'), 4326)" % wkb.hex().upper()


spark.sql(
    """
CREATE OR REPLACE TABLE geography_spark (
    id BIGINT,
    geog GEOGRAPHY(4326),
    s STRUCT<a: INT, geog: GEOGRAPHY(4326)>
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '3'
);
"""
)

# A point, a line that crosses the antimeridian, a polygon, and a NULL
rows = [
    (1, point(-73.98, 40.75)),
    (2, linestring([(170.0, 10.0), (-170.0, 20.0)])),
    (3, polygon([(0.0, 0.0), (10.0, 0.0), (10.0, 10.0), (0.0, 10.0), (0.0, 0.0)])),
]
values = ', '.join(
    "(%d, %s, named_struct('a', %d, 'geog', %s))" % (id, geography(wkb), id * 10, geography(wkb)) for id, wkb in rows
)
spark.sql('INSERT INTO geography_spark VALUES ' + values + ', (4, NULL, NULL)')

# What Spark reads back; data/persistent/geography_spark/README.md records this output
for row in spark.sql(
    'SELECT id, hex(st_asbinary(geog)), s.a, hex(st_asbinary(s.geog)) FROM geography_spark ORDER BY id'
).collect():
    print(tuple(row))
