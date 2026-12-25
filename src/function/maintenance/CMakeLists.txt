add_library(
  iceberg_function_maintenance OBJECT
  iceberg_expire_snapshots.cpp iceberg_remove_orphan_files.cpp
  iceberg_rewrite_data_files.cpp iceberg_rewrite_position_delete_files.cpp
  iceberg_rollback_to_snapshot.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_function_maintenance>
    PARENT_SCOPE)
