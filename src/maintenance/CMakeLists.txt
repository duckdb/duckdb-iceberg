add_library(
  iceberg_maintenance OBJECT
  compute_table_stats_operator.cpp
  delete_file_matching.cpp
  expire_snapshots_cleanup.cpp
  expire_snapshots_operator.cpp
  expire_snapshots_planner.cpp
  maintenance_options.cpp
  maintenance_table_loader.cpp
  orphan_scanner.cpp
  remove_orphan_files_operator.cpp
  rewrite_data_files_executor.cpp
  rewrite_data_files_operator.cpp
  rewrite_data_files_planner.cpp
  rewrite_position_delete_files_operator.cpp
  rewrite_position_delete_files_planner.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_maintenance>
    PARENT_SCOPE)
