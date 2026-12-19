add_library(
  iceberg_catalog_transaction OBJECT
  iceberg_add_snapshot.cpp iceberg_client_commit.cpp iceberg_commit_plan.cpp
  iceberg_commit_state.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_catalog_transaction>
    PARENT_SCOPE)
