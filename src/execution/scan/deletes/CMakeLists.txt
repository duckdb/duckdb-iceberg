add_library(
  iceberg_execution_scan_deletes OBJECT
  iceberg_delete_file_scanner.cpp iceberg_deletes_file_reader.cpp
  iceberg_deletion_vector.cpp iceberg_equality_delete_columns.cpp
  iceberg_equality_delete_fast_filter.cpp iceberg_positional_delete.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_execution_scan_deletes>
    PARENT_SCOPE)
