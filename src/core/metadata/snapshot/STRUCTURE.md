# Snapshots and summaries

Snapshots record ancestry, sequence numbers, row-ID ranges and manifest references. Summary metrics describe changes to that snapshot. The row-ID cursor and the files created while assembling a new snapshot live with the shared metadata writer.

[Implementation](iceberg_snapshot.cpp)
