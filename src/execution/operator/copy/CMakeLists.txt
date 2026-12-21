add_library(
  iceberg_execution_operator_copy OBJECT
  iceberg_copy.cpp iceberg_copy_options.cpp iceberg_copy_result.cpp
  iceberg_copy_to_file.cpp iceberg_delete_writer.cpp
  iceberg_position_delete_writer.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_execution_operator_copy>
    PARENT_SCOPE)
