# README

## Why this table exists
This table was written by Spark 4.1.4 with Iceberg 1.11.0 (`scripts/persistent/dropped_partition_source_deletes.py`).
It was created partitioned by `(p, gone)` and got two data files, ids 1, 2, 3 in `(p=x, gone=g)` and ids 11, 12 in
`(p=x, gone=h)`, and two delete files in `(p=x, gone=g)`: a position delete file for id 1 and an equality delete
file for ids 2 and 12, the latter written through the Iceberg API.
Then `gone` was dropped from the partition spec and from the table, a row with id 4 was inserted, and
`expire_snapshots` with `clean_expired_metadata` removed all snapshots but the last and with them the only schema
that had `gone`.

The data files and the delete files are still live under partition spec 0, whose field `gone` names a source
column that is in no schema of the table. Spark returns ids 3, 4, 11 and 12: the equality delete file does not
cover id 12, which is in the partition that differs only in `gone`.

Used as a regression test for deletes under such a spec: they were not applied at all, and they must not be
applied to another partition of the spec.
A table written by DuckDB cannot reproduce this: DuckDB never removes a schema from the table metadata.
