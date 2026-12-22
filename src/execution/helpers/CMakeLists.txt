add_library(iceberg_execution_helpers OBJECT equality_delete_helpers.cpp
                                             iceberg_position_delete_writer.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_execution_helpers>
    PARENT_SCOPE)
