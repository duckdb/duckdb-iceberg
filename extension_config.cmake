# This file is included by DuckDB's build system. It specifies which extension to load
if (NOT EMSCRIPTEN)
  duckdb_extension_load(avro
  LOAD_TESTS
  GIT_URL https://github.com/duckdb/duckdb-avro
  GIT_TAG 4176191c961fe5c0763976b8b869e30ba0e93054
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
  #  duckdb_extension_load(ducklake
  #        LOAD_TESTS
  #        GIT_URL https://github.com/duckdb/ducklake
  #        GIT_TAG 417a9117f590e8141742ac0579d02f6a90162e37
  #)

  if (NOT MINGW)
    # AUTHORIZATION_TYPE 'azure' reads the token of a duckdb-azure secret (EXPORT_TOKEN, duckdb/duckdb-azure#191)
    duckdb_extension_load(azure
            GIT_URL https://github.com/duckdb/duckdb-azure
            GIT_TAG 88df5fbefd5314a7893c634cf208ed7c871c9953
    )
    duckdb_extension_load(aws
            LOAD_TESTS
            GIT_URL https://github.com/duckdb/duckdb-aws
            GIT_TAG 16ae9c135300f750478d648c2496f2952a6f2827
    )
    duckdb_extension_statically_link(aws azure)
  endif()
endif()

include("${CMAKE_CURRENT_LIST_DIR}/test/native_catalog/extension_config.cmake")
