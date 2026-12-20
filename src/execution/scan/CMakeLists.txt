add_subdirectory(deletes)

add_library(
  iceberg_execution_scan OBJECT
  iceberg_multi_file_list.cpp iceberg_multi_file_reader.cpp
  iceberg_scan_schema.cpp iceberg_task_executor.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_execution_scan>
    PARENT_SCOPE)
