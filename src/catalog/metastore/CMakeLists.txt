add_subdirectory(sql)

add_library(
  iceberg_catalog_metastore OBJECT
  iceberg_metastore.cpp iceberg_metastore_backend.cpp
  iceberg_metastore_commit_run.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_catalog_metastore>
    PARENT_SCOPE)
