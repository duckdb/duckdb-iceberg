add_subdirectory(rest)
add_subdirectory(jdbc)

add_library(iceberg_catalog_common OBJECT iceberg_catalog_backend.cpp
                                          iceberg_metadata_committer.cpp
                                          iceberg_namespace_utils.cpp)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_catalog_common>
    PARENT_SCOPE)
