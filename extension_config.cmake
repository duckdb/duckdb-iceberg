# This file is included by DuckDB's build system. It specifies which extension to load
if (NOT EMSCRIPTEN)
  duckdb_extension_load(avro
  LOAD_TESTS
  GIT_URL https://github.com/duckdb/duckdb-avro
  # Includes the fixed-decimal sign bit and accepts the pinned core's Avro patches.
  GIT_TAG b7b157f50dd0a3e6cfd30d9dd273a388fc2b9939
  SUBMODULES "third_party/avro-c"
  APPLY_PATCHES
)
  duckdb_extension_statically_link(avro)
endif()

# Extension from this repo
duckdb_extension_load(parquet)
duckdb_extension_load(json)
duckdb_extension_load(iceberg
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
    LOAD_TESTS
)
# Static registration order is also database startup load order. Avro above and
# Parquet here must precede Iceberg, so fresh databases (including CSV result readers)
# do not try to auto-install unsigned copies from the build's extension repository.
duckdb_extension_statically_link(parquet json iceberg)

if (NOT EMSCRIPTEN)
  # Use DuckDB's pinned HTTPFS configuration without relying on Make build flags.
  include("${EXTENSION_CONFIG_BASE_DIR}/httpfs.cmake")
  duckdb_extension_load(tpch)
  duckdb_extension_load(icu)
  duckdb_extension_statically_link(tpch icu httpfs)
  duckdb_extension_load(ducklake
      LOAD_TESTS
      GIT_URL https://github.com/duckdb/ducklake
      # The next DuckLake mainline commit changes CopyExtensionSettings, which this core patches.
      GIT_TAG 57ba99cb342c412649b117ee46a972a61b96516f
      APPLY_PATCHES
  )
  if (DUCKDB_EXTENSION_DUCKLAKE_SHOULD_BUILD)
    if (NOT DUCKDB_EXTENSION_DUCKLAKE_PREBUILT_PATH)
      include("${CMAKE_CURRENT_LIST_DIR}/make/ducklake_compat.cmake")
    endif()
    duckdb_extension_statically_link(ducklake)
  endif()

  if (NOT MINGW)
    include("${EXTENSION_CONFIG_BASE_DIR}/aws.cmake")
    duckdb_extension_statically_link(aws)
  endif()
endif()

include("${CMAKE_CURRENT_LIST_DIR}/test/native_catalog/extension_config.cmake")
