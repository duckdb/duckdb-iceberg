add_subdirectory(rest)

add_library(iceberg_catalog OBJECT iceberg_entry_id.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_catalog>
    PARENT_SCOPE)
