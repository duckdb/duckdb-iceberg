# Partition records and specs

A partition spec identifies its fields, source IDs and transforms. A partition tuple carries the spec and the field values for a file. Keep compatibility, naming and field lookup with the spec. The DuckDB metadata-table STRUCT projection is defined in function/metadata.

[Implementation](iceberg_partition_spec.cpp)
