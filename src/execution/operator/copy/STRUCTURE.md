# Writing data and delete files

Iceberg COPY binds Parquet output options and plans partitioned writes. Its result state converts the returned files and statistics to manifest entries and records produced paths for cleanup. Snapshot and manifest serialization use the shared metadata writers.

`IcebergDeleteWriter` materializes Parquet delete files and Puffin deletion vectors. It returns completed manifest entries and file invalidations for statement staging. `IcebergPositionDeleteWriter` writes one V2 position delete file for the deletes of one or more data files; DML and `iceberg_rewrite_position_delete_files` share it. [COPY results](iceberg_copy_result.cpp) · [Delete writer](iceberg_delete_writer.cpp) · [Position delete writer](iceberg_position_delete_writer.cpp)
