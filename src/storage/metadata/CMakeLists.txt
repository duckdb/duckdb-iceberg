add_subdirectory(avro)
add_subdirectory(parquet)

add_library(
  iceberg_storage_metadata OBJECT
  iceberg_loaded_manifest.cpp
  iceberg_manifest_cache_utils.cpp
  iceberg_puffin_io.cpp
  iceberg_row_id_allocator.cpp
  iceberg_schema_json.cpp
  iceberg_snapshot_writer.cpp
  iceberg_table_metadata_io.cpp
  iceberg_table_metadata_json.cpp
  mumbling_bitmap.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_storage_metadata>
    PARENT_SCOPE)
