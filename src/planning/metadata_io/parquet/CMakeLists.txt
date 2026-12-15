add_library(
  iceberg_planning_metadata_io_parquet OBJECT
  parquet_manifest_data_file.cpp parquet_manifest_reader.cpp
  tracked_file_decoder.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_planning_metadata_io_parquet>
    PARENT_SCOPE)
