add_subdirectory(metadata)
add_subdirectory(statistics)

add_library(iceberg_storage OBJECT iceberg_deletion_vector_codec.cpp
                                   iceberg_file_utils.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_storage>
    PARENT_SCOPE)
