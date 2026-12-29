add_subdirectory(catalog_entry)
add_subdirectory(metastore)
add_subdirectory(rest)
add_subdirectory(transaction)

add_library(
  iceberg_catalog OBJECT
  iceberg_attach.cpp
  iceberg_attach_options.cpp
  iceberg_catalog.cpp
  iceberg_catalog_backend.cpp
  iceberg_catalog_error.cpp
  iceberg_catalog_lookup.cpp
  iceberg_catalog_types.cpp
  iceberg_schema_set.cpp
  iceberg_table_prefetch.cpp
  iceberg_table_set.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_catalog>
    PARENT_SCOPE)
