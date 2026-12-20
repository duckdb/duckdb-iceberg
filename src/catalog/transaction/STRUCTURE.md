# Catalog transactions

The transaction manager, transaction-local updates, requirements, retries and commit plan serve every catalog backend. Stage files through shared storage writers. Publish through the backend and clean up according to the known commit outcome.

`IcebergTransactionData::StageSnapshot` collects a statement's pending changes. The commit plan passes one `IcebergCommitState` through the ordered updates so each snapshot uses the format version in effect when it was staged. [Snapshot staging](iceberg_transaction_data.cpp) · [Commit state](iceberg_commit_state.cpp)

Each staged update declares its retry policy and the initial metadata values it needs the catalog to check. The commit plan combines retry policies across all tables and validates DELETE against refreshed snapshot history. [Snapshot retry policy](iceberg_add_snapshot.cpp) · [Commit plan](iceberg_commit_plan.cpp)
