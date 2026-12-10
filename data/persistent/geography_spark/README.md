# README

## Why this table exists
This table was written by Spark 4.1.4 with Iceberg 1.12.0 (`scripts/persistent/geography_spark.py`). It has a
top-level `geography` column and one inside a struct; the table metadata gives both the type
`geography(OGC:CRS84, spherical)` and the data file annotates them with the Parquet GEOGRAPHY logical type.

Its data file holds four rows: a point, a line that crosses the antimeridian, a polygon and a NULL. This is what
Spark reads back, as printed by the script (`id`, `hex(st_asbinary(geog))`, `s.a`, `hex(st_asbinary(s.geog))`):

```
(1, '01010000001F85EB51B87E52C00000000000604440', 10, '01010000001F85EB51B87E52C00000000000604440')
(2, '0102000000020000000000000000406540000000000000244000000000004065C00000000000003440', 20, '0102000000020000000000000000406540000000000000244000000000004065C00000000000003440')
(3, '010300000001000000050000000000000000000000000000000000000000000000000024400000000000000000000000000000244000000000000024400000000000000000000000000000244000000000000000000000000000000000', 30, '010300000001000000050000000000000000000000000000000000000000000000000024400000000000000000000000000000244000000000000024400000000000000000000000000000244000000000000000000000000000000000')
(4, None, None, None)
```

The manifest carries value and null counts for the geography fields and no bounds.

Used to test that DuckDB reads geography columns written by Iceberg Java.
