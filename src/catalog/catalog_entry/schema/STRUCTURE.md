# Schema catalog entries

A DuckDB schema entry maps a catalog namespace to tables, views and their DDL operations. Namespace creation and publication go through the catalog backend and transaction. Table-format column schemas live in core.

[Implementation](iceberg_schema_entry.cpp)
