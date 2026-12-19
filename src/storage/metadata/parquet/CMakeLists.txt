add_library(
  iceberg_storage_metadata_parquet OBJECT
  iceberg_leaf_manifest_writer.cpp iceberg_parquet_manifest_writer.cpp
  iceberg_root_manifest_writer.cpp parquet_manifest_reader.cpp
  tracked_file_decoder.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_storage_metadata_parquet>
    PARENT_SCOPE)
