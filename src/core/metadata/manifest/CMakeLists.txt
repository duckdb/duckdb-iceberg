add_library(
  iceberg_core_metadata_manifest OBJECT
  iceberg_avro_codec.cpp
  iceberg_avro_manifest_list_writer.cpp
  iceberg_avro_manifest_writer.cpp
  iceberg_leaf_manifest_writer.cpp
  iceberg_manifest.cpp
  iceberg_manifest_list.cpp
  iceberg_parquet_manifest_writer.cpp
  iceberg_root_manifest.cpp
  iceberg_root_manifest_writer.cpp
  mumbling_bitmap.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_core_metadata_manifest>
    PARENT_SCOPE)
