# Binding Parquet manifest records

Project decoded V4 tracked-file fields into a scan data-file record using the selected schema, paths and partition specs. The physical Parquet decoder returns stored values for use by both reads and writes.

[Implementation](parquet_manifest_data_file.cpp)
