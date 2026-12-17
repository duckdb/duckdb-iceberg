from uuid import uuid4

import pytest

from duckdb_unittest import DuckDBUnittestRunner


@pytest.mark.requires_spark(">=4.1")
@pytest.mark.requires_capabilities("format_v3", "geography")
def test_spark_geography_round_trip(spark_con, unittest_binary, unittest_test_config, print_unittest_stdin):
    # Spark 4.1 gates its spatial functions behind a session setting.
    spark = spark_con.newSession()
    spark.catalog.setCurrentCatalog(spark_con.catalog.currentCatalog())
    spark.conf.set("spark.sql.geospatial.enabled", "true")
    table = f"default.spark_geography_{uuid4().hex}"
    duck_table = f"my_datalake.{table}"

    point = "POINT (1 2)"
    line = "LINESTRING (170 0, -170 0)"
    polygon = "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))"
    point_wkb = "0101000000000000000000F03F0000000000000040"
    line_wkb = "0102000000020000000000000000406540000000000000000000000000004065C00000000000000000"
    polygon_wkb = (
        "01030000000100000005000000"
        "00000000000000000000000000000000"
        "00000000000024400000000000000000"
        "00000000000024400000000000002440"
        "00000000000000000000000000002440"
        "00000000000000000000000000000000"
    )
    spark.sql(
        f"""
        CREATE TEMPORARY VIEW shapes AS SELECT
            st_setsrid(st_geogfromwkb(X'{point_wkb}'), 4326) AS point,
            st_setsrid(st_geogfromwkb(X'{line_wkb}'), 4326) AS line,
            st_setsrid(st_geogfromwkb(X'{polygon_wkb}'), 4326) AS polygon
    """
    )
    spark.sql(
        f"""
        CREATE TABLE {table} (id INT, g GEOGRAPHY(4326), s STRUCT<label: STRING, g: GEOGRAPHY(4326)>,
                              l ARRAY<GEOGRAPHY(4326)>)
        USING iceberg TBLPROPERTIES ('format-version' = '3', 'write.delete.mode' = 'merge-on-read')
    """
    )
    try:
        spark.sql(
            f"""
            INSERT INTO {table} SELECT /*+ COALESCE(1) */ * FROM (
                SELECT 1, point, named_struct('label', 'point', 'g', point), array(point, line) FROM shapes
                UNION ALL SELECT 2, line, named_struct('label', 'line', 'g', line), array() FROM shapes
                UNION ALL SELECT 3, NULL, NULL, NULL
            )
        """
        )
        spark.sql(
            f"""
            INSERT INTO {table} SELECT /*+ COALESCE(1) */ * FROM (
                SELECT 4, polygon, named_struct('label', 'polygon', 'g', polygon), array(polygon) FROM shapes
                UNION ALL SELECT 5, point, NULL, NULL FROM shapes
            )
        """
        )
        spark.sql(f"DELETE FROM {table} WHERE id = 5")

        with DuckDBUnittestRunner(
            unittest_binary, test_config=unittest_test_config, print_stdin=print_unittest_stdin
        ) as test:
            # Iceberg Java stores Spark's GEOGRAPHY(4326) as geography(OGC:CRS84, spherical).
            geography = "GEOGRAPHY('OGC:CRS84')"
            test.query(
                "II",
                f"SELECT column_name, column_type FROM (DESCRIBE {duck_table})",
                [
                    ("id", "INTEGER"),
                    ("g", geography),
                    ("s", f'STRUCT("label" VARCHAR, g {geography})'),
                    ("l", f"{geography}[]"),
                ],
            )
            test.query(
                "IIII",
                f"SELECT id, g, s, l FROM {duck_table} ORDER BY id",
                [
                    (1, point, f"{{'label': point, 'g': '{point}'}}", f"['{point}', '{line}']"),
                    (2, line, f"{{'label': line, 'g': '{line}'}}", "[]"),
                    (3, None, None, None),
                    (4, polygon, f"{{'label': polygon, 'g': '{polygon}'}}", f"['{polygon}']"),
                ],
            )
            test.query(
                "III",
                f"SELECT content, upper(file_format), record_count FROM iceberg_metadata({duck_table}) "
                "WHERE status <> 'DELETED' ORDER BY content, record_count",
                [("DATA", "PARQUET", 2), ("DATA", "PARQUET", 3), ("POSITION_DELETES", "PUFFIN", 1)],
            )
            test.query(
                "II",
                f"SELECT id, hex(g::BLOB) FROM {duck_table} WHERE g IS NOT NULL ORDER BY id",
                [(1, point_wkb), (2, line_wkb), (4, polygon_wkb)],
            )
            # The Java writer omits geography bounds. Both files must remain candidates for these filters.
            test.query(
                "III",
                f"SELECT count(*) > 0, count(lower_bound), count(upper_bound) FROM iceberg_column_stats({duck_table}) "
                "WHERE column_type LIKE 'GEOGRAPHY%'",
                [(True, 0, 0)],
            )
            test.query("I", f"SELECT id FROM {duck_table} WHERE g && 'POINT (179 0)'::GEOGRAPHY", [(2,)])
            test.query("I", f"SELECT id FROM {duck_table} WHERE s.g && 'POINT (5 5)'::GEOGRAPHY", [(4,)])
            test.query("I", f"SELECT id FROM {duck_table} WHERE g IS NULL", [(3,)])
            test.statement_ok(f"INSERT INTO {duck_table} SELECT 6, g, s, l FROM {duck_table} WHERE id = 1")

        spark.catalog.refreshTable(table)
        result = spark.sql(
            f"SELECT hex(st_asbinary(g)), hex(st_asbinary(s.g)), hex(st_asbinary(l[1])) FROM {table} WHERE id = 6"
        )
        assert [tuple(row) for row in result.collect()] == [(point_wkb, point_wkb, line_wkb)]
    finally:
        spark.sql(f"DROP TABLE {table}")
