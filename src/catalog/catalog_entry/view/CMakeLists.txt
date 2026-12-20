add_library(iceberg_catalog_catalog_entry_view OBJECT iceberg_view_entry.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_catalog_catalog_entry_view>
    PARENT_SCOPE)
