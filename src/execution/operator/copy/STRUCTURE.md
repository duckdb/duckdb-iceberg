# Writing data files

Iceberg COPY binds Parquet output options and plans partitioned writes. Its result state converts the returned files and statistics to manifest entries and records produced paths for cleanup. Snapshot and manifest serialization use the shared metadata writers.

[Implementation](iceberg_copy_result.cpp)
