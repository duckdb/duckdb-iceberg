# Write operators

Insert, overwrite, update, delete, merge and file-rewrite operations live here with their physical-plan construction. The copy child writes data files and interprets COPY results. The copy-on-write child rewrites touched files and tracks affected rows.

DELETE and UPDATE share `IcebergDeleteState` to collect row positions and schedule writes. Equality-delete predicate selection lives with the operator. The copy child materializes the selected deletes before the operator hands them to transaction staging. [Delete state](iceberg_delete_state.cpp) · [Equality predicates](iceberg_equality_delete_predicates.cpp)

- [copy/](copy/STRUCTURE.md) — Physical data and delete file output.
- [copy_on_write/](copy_on_write/STRUCTURE.md) — Rewrite touched data files for copy-on-write DML.
