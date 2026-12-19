add_subdirectory(copy)
add_subdirectory(copy_on_write)

add_library(
  iceberg_execution_operator OBJECT
  iceberg_delete.cpp
  iceberg_delete_state.cpp
  iceberg_equality_delete_predicates.cpp
  iceberg_file_rewrite.cpp
  iceberg_insert.cpp
  iceberg_insert_overwrite.cpp
  iceberg_merge_delete_collector.cpp
  iceberg_merge_into.cpp
  iceberg_update.cpp
  iceberg_written_files.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_execution_operator>
    PARENT_SCOPE)
