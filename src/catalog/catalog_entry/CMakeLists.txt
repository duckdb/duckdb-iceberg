add_subdirectory(schema)
add_subdirectory(table)
add_subdirectory(view)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES}
    PARENT_SCOPE)
