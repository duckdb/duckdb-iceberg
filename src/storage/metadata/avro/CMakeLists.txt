add_library(
  iceberg_storage_metadata_avro OBJECT
  avro_file_scan.cpp
  avro_manifest_cache.cpp
  iceberg_avro_codec.cpp
  iceberg_avro_manifest_list_writer.cpp
  iceberg_avro_manifest_reader.cpp
  iceberg_avro_manifest_schema.cpp
  iceberg_avro_manifest_writer.cpp
  iceberg_avro_multi_file_list.cpp
  iceberg_avro_multi_file_reader.cpp
  iceberg_manifest_list_reader.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_storage_metadata_avro>
    PARENT_SCOPE)
