add_subdirectory(api)
add_subdirectory(storage)

add_library(
  iceberg_catalog_rest OBJECT
  iceberg_client_commit_verifier.cpp
  iceberg_load_table_cache.cpp
  iceberg_rest_attach.cpp
  iceberg_rest_backend.cpp
  iceberg_rest_commit.cpp
  iceberg_rest_scan_planning.cpp
  iceberg_table_metadata_cache.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_catalog_rest>
    PARENT_SCOPE)
