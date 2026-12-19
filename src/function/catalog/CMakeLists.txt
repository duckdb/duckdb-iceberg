add_library(
  iceberg_function_catalog OBJECT
  iceberg_load_table_response.cpp iceberg_move_column.cpp
  iceberg_schema_properties_functions.cpp
  iceberg_table_properties_functions.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_function_catalog>
    PARENT_SCOPE)
