cmake_minimum_required(VERSION 3.5...3.29)

# Set extension name here
set(TARGET_NAME iceberg)
project(${TARGET_NAME})

set(CMAKE_CXX_STANDARD
    17
    CACHE STRING "C++ standard")
set(CMAKE_CXX_STANDARD_REQUIRED True)

set(EXTENSION_NAME ${TARGET_NAME}_extension)
include_directories(src/include)

# Compile-time toggle for the experimental, testing-only Iceberg equality-delete
# WRITE path. Off by default: the shipped extension cannot create
# equality-delete files. Enable it to generate equality-delete files locally for
# testing the equality-delete READ path: cmake ...
# -DICEBERG_ENABLE_EQUALITY_DELETE_WRITES=ON
option(
  ICEBERG_ENABLE_EQUALITY_DELETE_WRITES
  "Compile in the experimental Iceberg equality-delete write path (testing only)"
  OFF)
if(ICEBERG_ENABLE_EQUALITY_DELETE_WRITES)
  add_definitions(-DICEBERG_ENABLE_EQUALITY_DELETE_WRITES)
endif()

# Resolve dependencies before descending into src/ so that every per-directory
# OBJECT library inherits the include directories it needs (these commands set
# directory-scoped properties that are inherited by subdirectories added
# afterwards). Roaring is installed via vcpkg and used here
find_package(roaring CONFIG REQUIRED)
# Propagate roaring's usage requirements (its headers) to every OBJECT library
# under src/.
link_libraries(roaring::roaring roaring::roaring-headers
               roaring::roaring-headers-cpp)
# Apache DataSketches (header-only, installed via vcpkg): the theta sketches of
# table statistics files
find_package(DataSketches CONFIG REQUIRED)
link_libraries(datasketches)

# Each directory under src/ contributes its sources as an OBJECT library and
# appends them to ALL_OBJECT_FILES (see the per-directory CMakeLists.txt files).
add_subdirectory(src)

add_library(${EXTENSION_NAME} STATIC ${ALL_OBJECT_FILES})

set(PARAMETERS "-warnings")

if(EMSCRIPTEN)
  set(DUCKDB_EXTENSION_ICEBERG_LINKED_LIBS
      "../../vcpkg_installed/${VCPKG_TARGET_TRIPLET}/lib/liblzma.a;../../vcpkg_installed/${VCPKG_TARGET_TRIPLET}/lib/libroaring.a;../../vcpkg_installed/${VCPKG_TARGET_TRIPLET}/lib/libsnappy.a;../../vcpkg_installed/${VCPKG_TARGET_TRIPLET}/lib/libz.a;../../vcpkg_installed/${VCPKG_TARGET_TRIPLET}/lib/libjansson.a;../../third_party/mbedtls/libduckdb_mbedtls.a"
  )
endif()

build_loadable_extension(${TARGET_NAME} ${PARAMETERS} ${ALL_OBJECT_FILES})
target_link_libraries(${TARGET_NAME}_loadable_extension duckdb_mbedtls)

# Link Roaring library
target_link_libraries(
  ${EXTENSION_NAME} PUBLIC roaring::roaring roaring::roaring-headers
                           roaring::roaring-headers-cpp)
target_link_libraries(${TARGET_NAME}_loadable_extension roaring::roaring
                      roaring::roaring-headers roaring::roaring-headers-cpp)

install(
  TARGETS ${EXTENSION_NAME} ${TARGET_NAME}_loadable_extension
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")

# The IcebergFileCredentialsCallback the file credentials tests under
# test/sql/local/native_catalog load with 'require iceberg_test_credentials'.
# Test-only, so linked into unittest alone; it must share a binary with this
# extension, so its own CMakeLists.txt links it only when the extension is
# linked.
if(BUILD_UNITTESTS
   AND NOT CLANG_TIDY
   AND DUCKDB_EXTENSION_ICEBERG_SHOULD_BUILD)
  add_subdirectory(test/extension/iceberg_test_credentials)
endif()
