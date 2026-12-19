add_library(
  iceberg_function_scan OBJECT
  iceberg_row_filter.cpp iceberg_scan.cpp iceberg_scan_plan.cpp
  iceberg_scan_snapshot.cpp iceberg_scan_task_codec.cpp iceberg_scan_tasks.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_function_scan>
    PARENT_SCOPE)
