cmake_minimum_required(VERSION 3.5...3.29)

project(IcebergTestCredentialsExtension)

# An IcebergFileCredentialsCallback for the sqllogictests of file credentials
# under test/sql/local/native_catalog
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../../../src/include)
add_library(iceberg_test_credentials OBJECT
            iceberg_test_credentials_extension.cpp)

# The runner loads DuckDB's test extension into the shell before creating test
# databases.
function(iceberg_link_test_credentials)
  if(TARGET test_loadable_extension AND DUCKDB_EXTENSION_ICEBERG_SHOULD_LINK)
    target_link_libraries(test_loadable_extension iceberg_test_credentials)
  endif()
endfunction()
cmake_language(DEFER DIRECTORY ${DuckDB_SOURCE_DIR} CALL
               iceberg_link_test_credentials)
