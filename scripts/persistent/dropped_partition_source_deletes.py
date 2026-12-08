import os

import pyspark
import pyspark.sql

DATA_GENERATION_DIR = 'data/persistent'
SCRIPT_DIR = os.path.dirname(__file__)
SPARK_RUNTIME_PATH = os.path.join(SCRIPT_DIR, '..', 'data_generators', 'iceberg-spark-runtime-4.1_2.13-1.11.0.jar')
TABLE = 'dropped_partition_source_deletes'
# The 'owner' property of the table is the Spark user; keep the OS login out of the fixture.
# Remove data/persistent/dropped_partition_source_deletes before regenerating.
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

# Only the last two metadata.json files are kept, to keep the fixture small.
spark.sql(
    f"""
CREATE TABLE {TABLE} (
    id INT,
    p STRING,
    gone STRING
)
USING iceberg
PARTITIONED BY (p, gone)
TBLPROPERTIES (
    'format-version' = '2',
    'write.delete.mode' = 'merge-on-read',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max' = '1'
);
"""
)

# Two partitions that differ only in 'gone'. One INSERT, so the first partition spec has a single data manifest
# and no later commit rewrites it.
spark.sql(f"INSERT INTO {TABLE} VALUES (1, 'x', 'g'), (2, 'x', 'g'), (3, 'x', 'g'), (11, 'x', 'h'), (12, 'x', 'h')")

# A position delete file under the first partition spec (p, gone), in (p=x, gone=g).
spark.sql(f"DELETE FROM {TABLE} WHERE id = 1")

# An equality delete file for ids 2 and 12 in (p=x, gone=g). Id 12 is in (p=x, gone=h), which the file does not
# cover. Spark SQL does not write equality deletes, so this one goes through the Iceberg API.
jvm = spark._jvm
table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, f'iceberg_catalog.{TABLE}')
schema = table.schema()
spec = table.spec()
delete_schema = schema.select(jvm.java.util.Collections.singletonList('id'))
equality_ids = sc._gateway.new_array(jvm.int, 1)
equality_ids[0] = schema.findField('id').fieldId()
partition_row = jvm.org.apache.iceberg.data.GenericRecord.create(schema)
partition_row.setField('p', 'x')
partition_row.setField('gone', 'g')
partition = jvm.org.apache.iceberg.PartitionKey(spec, schema)
partition.partition(partition_row)
output_file = table.io().newOutputFile(f'{table.location()}/data/p=x/gone=g/equality-delete.parquet')
writer = jvm.org.apache.iceberg.data.GenericAppenderFactory(
    schema, spec, equality_ids, delete_schema, None
).newEqDeleteWriter(
    jvm.org.apache.iceberg.encryption.EncryptedFiles.plainAsEncryptedOutput(output_file),
    jvm.org.apache.iceberg.FileFormat.PARQUET,
    partition,
)
for deleted_id in (2, 12):
    record = jvm.org.apache.iceberg.data.GenericRecord.create(delete_schema)
    record.setField('id', deleted_id)
    writer.write(record)
writer.close()
table.newRowDelta().addDeletes(writer.toDeleteFile()).commit()
spark.sql(f"REFRESH TABLE {TABLE}")

spark.sql(f"ALTER TABLE {TABLE} DROP PARTITION FIELD gone")
spark.sql(f"ALTER TABLE {TABLE} DROP COLUMN gone")

# The first snapshot that uses the schema without 'gone'.
spark.sql(f"INSERT INTO {TABLE} VALUES (4, 'y')")

# Expires all snapshots but the last and removes their schema, the only one that has 'gone'. The first partition
# spec stays: the data files and the delete files written under it are still live.
spark.sql(
    f"""
CALL system.expire_snapshots(
    table => '{TABLE}',
    older_than => TIMESTAMP '2100-01-01 00:00:00',
    retain_last => 1,
    clean_expired_metadata => true
)
"""
)

spark.sql(f"SELECT * FROM {TABLE} ORDER BY id").show()
