add_library(
  iceberg_function_metadata OBJECT
  iceberg_column_stats.cpp
  iceberg_files.cpp
  iceberg_history.cpp
  iceberg_manifests.cpp
  iceberg_metadata.cpp
  iceberg_partition_specs.cpp
  iceberg_partition_statistics.cpp
  iceberg_partition_stats.cpp
  iceberg_partition_struct.cpp
  iceberg_partitions.cpp
  iceberg_refs.cpp
  iceberg_schemas.cpp
  iceberg_snapshots.cpp
  iceberg_table_stats.cpp
  iceberg_view_metadata.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_function_metadata>
    PARENT_SCOPE)
