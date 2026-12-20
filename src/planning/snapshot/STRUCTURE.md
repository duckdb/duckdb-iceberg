# Selecting a snapshot for a scan

Translate the DuckDB time-travel clause into a lookup by ID, timestamp or latest and resolve the snapshot/schema pair. Historical selection uses the table metadata history. Physical readers receive the selection after binding.

[Implementation](iceberg_snapshot_lookup.cpp)
