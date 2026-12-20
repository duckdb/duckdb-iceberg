add_library(iceberg_core_expression OBJECT iceberg_transform.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_core_expression>
    PARENT_SCOPE)
