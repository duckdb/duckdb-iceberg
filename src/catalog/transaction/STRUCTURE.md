# Catalog transactions

The transaction manager, transaction-local updates, requirements, retries and commit plan serve every catalog backend. Stage files through shared storage writers. Publish through the backend and clean up according to the known commit outcome.

`IcebergTransactionData::StageSnapshot` collects a statement's pending changes. The commit plan passes one `IcebergCommitState` through the ordered updates so each snapshot uses the format version in effect when it was staged. [Snapshot staging](iceberg_transaction_data.cpp) · [Commit state](iceberg_commit_state.cpp)
