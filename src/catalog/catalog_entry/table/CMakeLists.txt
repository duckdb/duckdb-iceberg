add_library(
  iceberg_catalog_catalog_entry_table OBJECT
  iceberg_schema_binding.cpp iceberg_table.cpp iceberg_table_alter.cpp
  iceberg_table_schema_evolution.cpp iceberg_table_schema_version.cpp
  iceberg_transform_binding.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_catalog_catalog_entry_table>
    PARENT_SCOPE)
