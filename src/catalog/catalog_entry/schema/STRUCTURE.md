# Schema catalog entries

A DuckDB schema entry maps a catalog namespace to tables, views and their DDL operations. Namespace creation and publication go through the catalog backend and transaction. Table-format column schemas live in core.

For ALTER, the schema entry folds the object name, resolves it in the transaction and dispatches to the table or view. Put operation-specific validation and changes in the directory for the target entry.

[Implementation](iceberg_schema_entry.cpp)
