# SQL metastore

The DuckDB-backed metastore stores namespaces and current metadata locations. Its commit implementation creates, swaps, renames and drops entries within a database transaction. The parent metastore code prepares the corresponding Iceberg metadata files.

[Implementation](iceberg_sql_metastore_commit.cpp)
