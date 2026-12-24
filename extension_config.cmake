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
  # Load httpfs at the commit DuckDB pins, with DuckDB's patches, but without its tests:
  # httpfs's own S3 tests should not gate this repository's CI. The tag is read from the
  # pinned configuration so it keeps following the duckdb submodule.
  file(STRINGS "${EXTENSION_CONFIG_BASE_DIR}/httpfs.cmake" HTTPFS_GIT_TAG_LINE REGEX "GIT_TAG")
  string(REGEX REPLACE ".*GIT_TAG[ \t]+([0-9a-fA-F]+).*" "\\1" HTTPFS_GIT_TAG "${HTTPFS_GIT_TAG_LINE}")
  if (NOT HTTPFS_GIT_TAG MATCHES "^[0-9a-fA-F]+$")
    message(FATAL_ERROR "Could not read the httpfs GIT_TAG from ${EXTENSION_CONFIG_BASE_DIR}/httpfs.cmake")
  endif()
  duckdb_extension_load(httpfs
      GIT_URL https://github.com/duckdb/duckdb-httpfs
      GIT_TAG ${HTTPFS_GIT_TAG}
      APPLY_PATCHES
  )
  duckdb_extension_load(tpch)
  duckdb_extension_load(icu)
  duckdb_extension_statically_link(tpch icu httpfs)
  #  duckdb_extension_load(ducklake
  #        LOAD_TESTS
  #        GIT_URL https://github.com/duckdb/ducklake
  #        GIT_TAG 417a9117f590e8141742ac0579d02f6a90162e37
  #)

  if (NOT MINGW)
    include("${EXTENSION_CONFIG_BASE_DIR}/aws.cmake")
    duckdb_extension_statically_link(aws)
  endif()
endif()

include("${CMAKE_CURRENT_LIST_DIR}/test/native_catalog/extension_config.cmake")
