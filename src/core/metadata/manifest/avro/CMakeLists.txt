add_library(
  iceberg_core_metadata_manifest_avro OBJECT
  avro_file_scan.cpp iceberg_avro_manifest_reader.cpp
  iceberg_avro_multi_file_list.cpp iceberg_avro_multi_file_reader.cpp
  iceberg_manifest_list_reader.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_core_metadata_manifest_avro>
    PARENT_SCOPE)
