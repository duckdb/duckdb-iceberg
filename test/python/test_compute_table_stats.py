import json
import struct
import uuid
from functools import partial

import pytest

from conftest import is_active_catalog
from duckdb_unittest import DuckDBUnittestRunner
from spark_seed import SparkSeedTable


JAVA_FIXTURE_ONLY = pytest.mark.skipif(
    not is_active_catalog("fixture"),
    reason="Reads the statistics files through pyiceberg and registers them on the Java REST fixture",
)

THETA_SKETCH_BLOB_TYPE = "apache-datasketches-theta-v1"
PUFFIN_MAGIC = b"PFA1"


@pytest.fixture
def duckdb_runner(unittest_binary, unittest_test_config, print_unittest_stdin):
    return partial(
        DuckDBUnittestRunner,
        unittest_binary,
        test_config=unittest_test_config,
        print_stdin=print_unittest_stdin,
    )


def _theta_hashes(sketch):
    """The hash values a serialized compact theta sketch (serial version 3) retains, sorted."""
    preamble_longs, serial_version, family, flags = sketch[0] & 0x3F, sketch[1], sketch[2], sketch[5]
    assert (serial_version, family) == (3, 3), "not a compact theta sketch of serial version 3"
    if flags & 0x04:
        return ()
    if preamble_longs == 1:
        # A single value follows the first preamble long
        return struct.unpack_from("<q", sketch, 8)
    (count,) = struct.unpack_from("<i", sketch, 8)
    return tuple(sorted(struct.unpack_from(f"<{count}q", sketch, 8 * preamble_longs)))


def _read_sketches(table, path):
    """{field id: (ndv property, retained hashes)} for the theta sketch blobs of a Puffin statistics file."""
    with table.io.new_input(path).open() as file:
        data = file.read()
    assert data[:4] == PUFFIN_MAGIC and data[-4:] == PUFFIN_MAGIC
    payload_size, flags = struct.unpack("<iI", data[-12:-4])
    assert flags == 0, "the footer payload is compressed"
    footer = json.loads(data[-12 - payload_size : -12])

    sketches = {}
    for blob in footer["blobs"]:
        assert blob["type"] == THETA_SKETCH_BLOB_TYPE
        content = data[blob["offset"] : blob["offset"] + blob["length"]]
        codec = blob.get("compression-codec")
        if codec == "zstd":
            zstandard = pytest.importorskip("zstandard")
            content = zstandard.ZstdDecompressor().decompress(content)
        else:
            assert codec is None
        (field_id,) = blob["fields"]
        sketches[field_id] = (blob["properties"]["ndv"], _theta_hashes(content))
    return sketches


def _by_name(table, sketches):
    return {table.schema().find_field(field_id).name: sketch for field_id, sketch in sketches.items()}


def _statistics_path(table, snapshot_id):
    (entry,) = [file for file in table.metadata.statistics if file.snapshot_id == snapshot_id]
    return entry.statistics_path


TYPES_TABLE = "default.compute_table_stats_spark"
# Every column has the values of the first row twice, an empty string and an empty binary, NaN, and both zeros
TYPES_SEED = SparkSeedTable(
    TYPES_TABLE,
    f"""
    CREATE TABLE {TYPES_TABLE} (
        b BOOLEAN, i INT, l BIGINT, f FLOAT, d DOUBLE,
        dec_small DECIMAL(4, 1), dec DECIMAL(9, 2), dec_long DECIMAL(18, 3), dec_wide DECIMAL(38, 10),
        dt DATE, ts TIMESTAMP_NTZ, tstz TIMESTAMP, s STRING, bin BINARY)
    USING iceberg TBLPROPERTIES ('format-version'='2');
    INSERT INTO {TYPES_TABLE} VALUES
        (true, 1, 10, CAST(1.5 AS FLOAT), 2.5D, 1.5, 12.34, 1.001, 1234567890123456789012345678.0123456789,
         DATE '2024-01-01', TIMESTAMP_NTZ '2024-01-01 00:00:00', TIMESTAMP '2024-01-01 00:00:00+00:00', 'a', X'01'),
        (true, 1, 10, CAST(1.5 AS FLOAT), 2.5D, 1.5, 12.34, 1.001, 1234567890123456789012345678.0123456789,
         DATE '2024-01-01', TIMESTAMP_NTZ '2024-01-01 00:00:00', TIMESTAMP '2024-01-01 00:00:00+00:00', 'a', X'01'),
        (false, -1, -10, CAST('NaN' AS FLOAT), CAST('NaN' AS DOUBLE), -1.5, -12.34, -1.001,
         -1234567890123456789012345678.0123456789,
         DATE '1969-12-31', TIMESTAMP_NTZ '1969-12-31 23:59:59.999999', TIMESTAMP '1969-12-31 23:59:59.999999+00:00',
         '', X''),
        (true, 128, 4294967296, CAST(-0.0 AS FLOAT), -0.0D, 12.8, 0.00, 0.000, 0.0000000000,
         DATE '2024-02-29', TIMESTAMP_NTZ '2024-02-29 12:00:00', TIMESTAMP '2024-02-29 12:00:00+00:00', 'b', X'0203'),
        (NULL, -129, -4294967297, CAST(0.0 AS FLOAT), 0.0D, -12.9, 0.01, 123456789012345.678, -0.0000000001,
         DATE '1970-01-01', TIMESTAMP_NTZ '1970-01-01 00:00:00', TIMESTAMP '1970-01-01 00:00:00+00:00', 'ab', X'010203'),
        (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
    """,
)


@JAVA_FIXTURE_ONLY
@pytest.mark.spark_seed_tables(TYPES_SEED)
def test_sketches_match_spark(spark_con, rest_catalog, duckdb_runner):
    """The sketches of a snapshot hold the same hash values, and record the same ndv, as the ones Spark computes."""
    snapshot_id = rest_catalog.load_table(TYPES_TABLE).current_snapshot().snapshot_id
    [(spark_path,)] = spark_con.sql(
        f"CALL {spark_con.catalog.currentCatalog()}.system.compute_table_stats("
        f"table => '{TYPES_TABLE}', snapshot_id => {snapshot_id}L)"
    ).collect()
    table = rest_catalog.load_table(TYPES_TABLE)
    assert _statistics_path(table, snapshot_id) == spark_path
    spark_sketches = _by_name(table, _read_sketches(table, spark_path))

    with duckdb_runner() as test:
        test.statement_ok(
            f"SELECT * FROM iceberg_compute_table_stats('my_datalake.{TYPES_TABLE}', snapshot_id => {snapshot_id})"
        )
    table = rest_catalog.load_table(TYPES_TABLE)
    duckdb_path = _statistics_path(table, snapshot_id)
    assert duckdb_path != spark_path
    duckdb_sketches = _by_name(table, _read_sketches(table, duckdb_path))

    # The sketches are small enough to be exact: one hash per distinct value
    assert {name: len(hashes) for name, (_, hashes) in spark_sketches.items()} == {
        name: int(ndv) for name, (ndv, _) in spark_sketches.items()
    }
    assert duckdb_sketches == spark_sketches


SPEC_TABLE = "default.compute_table_stats_spec_types"


def _java_theta_hashes(spark, values):
    """The hashes Java DataSketches retains for these byte strings, with the library's defaults as Iceberg uses it."""
    theta = spark._jvm.org.apache.iceberg.shaded.org.apache.datasketches.theta
    sketch = theta.UpdateSketch.builder().build()
    for value in values:
        sketch.update(bytearray(value))
    return _theta_hashes(bytes(sketch.compact().toByteArray()))


@JAVA_FIXTURE_ONLY
@pytest.mark.requires_spark(">=4.0")
@pytest.mark.requires_capabilities("format_v3")
def test_types_spark_does_not_cover_follow_the_spec(spark_con, rest_catalog, duckdb_runner):
    """
    Spark reads a uuid as a string and cannot read time or nanosecond timestamps, so its sketches are no reference
    for these types. The values are fed as Iceberg's single-value serialization (spec, Appendix D) instead:
    hash those bytes with Java DataSketches, the library Iceberg's writer uses.
    """
    uuids = ["11111111-1111-1111-1111-111111111111", "00000000-0000-4000-8000-0000000000ff"]
    # microseconds since midnight
    times = [("01:02:03", 3723000000), ("23:59:59.999999", 86399999999)]
    fixed = [b"abc", b"\x00\xff\x7f"]
    # nanoseconds since the epoch
    timestamps = [("2024-01-01 00:00:00.000000001", 1704067200000000001), ("1969-12-31 23:59:59.999999999", -1)]

    table_name = f"my_datalake.{SPEC_TABLE}"
    if rest_catalog.table_exists(SPEC_TABLE):
        rest_catalog.drop_table(SPEC_TABLE)
    try:
        with duckdb_runner() as test:
            test.statement_ok(
                f"""CREATE TABLE {table_name} (u UUID, tm TIME, fx ICEBERG_FIXED(3), tsns TIMESTAMP_NS,
                                               tstzns TIMESTAMPTZ_NS)
                    WITH ('format-version' = '3')"""
            )
            rows = ", ".join(
                f"('{u}', TIME '{tm[0]}', from_hex('{fx.hex()}'), TIMESTAMP_NS '{ts[0]}', "
                f"TIMESTAMPTZ_NS '{ts[0]}+00')"
                for u, tm, fx, ts in zip(uuids, times, fixed, timestamps)
            )
            # Each value twice, and a row of NULLs
            test.statement_ok(f"INSERT INTO {table_name} VALUES {rows}, {rows}, (NULL, NULL, NULL, NULL, NULL)")
            test.statement_ok(f"SELECT * FROM iceberg_compute_table_stats('{table_name}')")

        table = rest_catalog.load_table(SPEC_TABLE)
        snapshot_id = table.current_snapshot().snapshot_id
        sketches = _by_name(table, _read_sketches(table, _statistics_path(table, snapshot_id)))

        expected = {
            # 16 bytes, big-endian
            "u": [uuid.UUID(value).bytes for value in uuids],
            # 8 bytes, little-endian
            "tm": [struct.pack("<q", micros) for _, micros in times],
            "fx": fixed,
            "tsns": [struct.pack("<q", nanos) for _, nanos in timestamps],
            "tstzns": [struct.pack("<q", nanos) for _, nanos in timestamps],
        }
        assert sketches == {name: ("2", _java_theta_hashes(spark_con, values)) for name, values in expected.items()}
    finally:
        if rest_catalog.table_exists(SPEC_TABLE):
            rest_catalog.drop_table(SPEC_TABLE)


READ_TABLE = "default.compute_table_stats_read_by_spark"


def _spark_distinct_counts(spark, table_name):
    """{column: distinct count} in the statistics Spark's optimizer has for a scan of the table."""
    statistics = spark.table(table_name)._jdf.queryExecution().optimizedPlan().stats()
    counts = {}
    entries = statistics.attributeStats().iterator()
    while entries.hasNext():
        entry = entries.next()
        distinct_count = entry._2().distinctCount()
        counts[entry._1().name()] = int(str(distinct_count.get())) if distinct_count.isDefined() else None
    return counts


def _java_read_sketches(spark, table_name, snapshot_id):
    """
    The statistics file of a snapshot as Iceberg's Java Puffin reader and Java DataSketches read it:
    {field id: (ndv property, estimate, retained hashes, whether the sketch estimates)}.
    """
    jvm = spark._jvm
    datasketches = jvm.org.apache.iceberg.shaded.org.apache.datasketches
    table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table_name)
    (statistics_file,) = [file for file in table.statisticsFiles() if file.snapshotId() == snapshot_id]
    # The reader finds the footer with the sizes the table metadata records for the file
    reader = (
        jvm.org.apache.iceberg.puffin.Puffin.read(table.io().newInputFile(statistics_file.path()))
        .withFileSize(statistics_file.fileSizeInBytes())
        .withFooterSize(statistics_file.fileFooterSizeInBytes())
        .build()
    )
    try:
        sketches = {}
        blobs = reader.readAll(reader.fileMetadata().blobs()).iterator()
        while blobs.hasNext():
            blob = blobs.next()
            metadata = blob.first()
            assert metadata.type() == THETA_SKETCH_BLOB_TYPE
            assert metadata.snapshotId() == snapshot_id
            assert metadata.compressionCodec() is None
            (field_id,) = metadata.inputFields()
            content = jvm.org.apache.iceberg.util.ByteBuffers.toByteArray(blob.second())
            sketch = datasketches.theta.Sketches.wrapSketch(datasketches.memory.Memory.wrap(bytearray(content)))
            sketches[field_id] = (
                metadata.properties()["ndv"],
                sketch.getEstimate(),
                sketch.getRetainedEntries(),
                sketch.isEstimationMode(),
            )
        return sketches
    finally:
        reader.close()


@JAVA_FIXTURE_ONLY
def test_spark_reads_the_statistics_duckdb_wrote(spark_con, rest_catalog, duckdb_runner):
    """
    Spark's optimizer gets the distinct counts DuckDB registered, and Iceberg's Java reader gets the sketches out of
    the statistics file: one that estimates, one that holds every value, one with a single value and an empty one.
    """
    table_name = f"my_datalake.{READ_TABLE}"
    if rest_catalog.table_exists(READ_TABLE):
        rest_catalog.drop_table(READ_TABLE)
    try:
        with duckdb_runner() as test:
            test.statement_ok(
                f"CREATE TABLE {table_name} (id BIGINT, category VARCHAR, single INTEGER, nothing DOUBLE)"
            )
            # 'id' has more values than the 4096 a sketch keeps
            test.statement_ok(
                f"INSERT INTO {table_name} SELECT range, 'category-' || (range % 100), 7, NULL FROM range(20000)"
            )
            test.statement_ok(f"SELECT * FROM iceberg_compute_table_stats('{table_name}')")

        table = rest_catalog.load_table(READ_TABLE)
        snapshot_id = table.current_snapshot().snapshot_id
        (statistics_file,) = table.metadata.statistics
        registered = {
            table.schema().find_field(blob.fields[0]).name: int(blob.properties["ndv"])
            for blob in statistics_file.blob_metadata
        }
        estimate = registered["id"]
        # About three standard errors of a sketch with 4096 entries
        assert abs(estimate - 20000) < 1000 and estimate != 20000
        assert registered == {"id": estimate, "category": 100, "single": 1, "nothing": 0}

        # Spark reports column statistics to its optimizer only with the cost-based optimizer on
        spark_con.conf.set("spark.sql.cbo.enabled", "true")
        try:
            assert _spark_distinct_counts(spark_con, READ_TABLE) == registered
        finally:
            spark_con.conf.unset("spark.sql.cbo.enabled")

        sketches = _by_name(table, _java_read_sketches(spark_con, READ_TABLE, snapshot_id))
        assert {name: (ndv, int(java_estimate)) for name, (ndv, java_estimate, _, _) in sketches.items()} == {
            name: (str(ndv), ndv) for name, ndv in registered.items()
        }
        assert {name: (retained, estimates) for name, (_, _, retained, estimates) in sketches.items()} == {
            "id": (4096, True),
            "category": (100, False),
            "single": (1, False),
            "nothing": (0, False),
        }
    finally:
        if rest_catalog.table_exists(READ_TABLE):
            rest_catalog.drop_table(READ_TABLE)
