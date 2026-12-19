# Scan execution

The task executor and multi-file reader/list adapt planned file tasks to DuckDB Parquet scans. They bind columns, open selected files and return chunks. Selection, ordering and pruning are performed by the scan planner.

- [deletes/](deletes/STRUCTURE.md) — Applying deletes.
