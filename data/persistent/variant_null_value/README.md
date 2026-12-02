# README

## Why this table exists
This table was written by Spark 4.1.4 with Iceberg 1.11.0 and `write.parquet.shred-variants` set
(`scripts/persistent/variant_null_value.py`). Its data file holds the rows `{"a": 1}`, a variant null and
`{"a": 3}`. The writer does not count a variant null as a NULL, so the `null_value_count` of `v` is 0, and the
shredded field `a` gives the file bounds. DuckDB reads the variant null as NULL.

Used as a regression test for `IS NULL` on a VARIANT column skipping the file because of its null count.
A table written by DuckDB counts the NULL row in `null_value_count`, so it cannot reproduce this, and Spark writes
no VARIANT bounds before Iceberg 1.11.0.
