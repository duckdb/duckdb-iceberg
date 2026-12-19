add_library(
  iceberg_catalog_transaction OBJECT
  iceberg_add_snapshot.cpp
  iceberg_client_commit.cpp
  iceberg_commit_plan.cpp
  iceberg_commit_state.cpp
  iceberg_manifest_merge.cpp
  iceberg_retry.cpp
  iceberg_transaction.cpp
  iceberg_transaction_data.cpp
  iceberg_transaction_manager.cpp
  iceberg_transaction_update.cpp
  table_update.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:iceberg_catalog_transaction>
    PARENT_SCOPE)
