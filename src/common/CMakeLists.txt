add_library(
  iceberg_common OBJECT
  iceberg_decimal.cpp
  iceberg_default.cpp
  iceberg_fixed_type.cpp
  iceberg_hash.cpp
  iceberg_location.cpp
  iceberg_math.cpp
  iceberg_type.cpp
  iceberg_utils.cpp
  iceberg_value.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_common>
    PARENT_SCOPE)
