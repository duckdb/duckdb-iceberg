import os

import pyspark
import pyspark.sql

DATA_GENERATION_DIR = 'data/persistent'
SCRIPT_DIR = os.path.dirname(__file__)
# Spark shreds VARIANT, and writes bounds for its fields, from Iceberg 1.11.0 on
SPARK_RUNTIME_PATH = os.path.join(SCRIPT_DIR, '..', 'data_generators', 'iceberg-spark-runtime-4.1_2.13-1.11.0.jar')
# The 'owner' property of the table is the Spark user; keep the OS login out of the fixture.
# Remove data/persistent/variant_null_value before regenerating: REPLACE keeps the old files.
os.environ.setdefault('SPARK_USER', 'duckdb')

conf = pyspark.SparkConf()
conf.setMaster('local[1]')
conf.set('spark.sql.catalog.iceberg_catalog', 'org.apache.iceberg.spark.SparkCatalog')
conf.set('spark.sql.catalog.iceberg_catalog.type', 'hadoop')
conf.set('spark.sql.catalog.iceberg_catalog.warehouse', DATA_GENERATION_DIR)
conf.set('spark.jars', SPARK_RUNTIME_PATH)
conf.set('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
spark = pyspark.sql.SparkSession.builder.config(conf=conf).getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("ERROR")
spark.sql("USE iceberg_catalog")

spark.sql(
    """
CREATE OR REPLACE TABLE variant_null_value (
    id INT,
    v VARIANT
)
USING iceberg
TBLPROPERTIES (
    'format-version' = '3',
    'write.parquet.shred-variants' = 'true'
);
"""
)

# The second row holds a variant null, not a SQL NULL, so the null count of 'v' stays 0.
# 'a' is shredded, which gives the file bounds for it.
spark.sql(
    """
INSERT INTO variant_null_value
SELECT id, parse_json(j) FROM VALUES
  (1, '{"a": 1}'),
  (2, 'null'),
  (3, '{"a": 3}') AS t(id, j);
"""
)
