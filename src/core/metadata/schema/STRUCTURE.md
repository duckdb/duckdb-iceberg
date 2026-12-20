# Table schemas and field IDs

Columns retain their Iceberg field IDs across renames, moves and type promotions. The table schema owns the nested column tree and its ID lookups. Name mappings retain aliases for files written with older names. DuckDB scan and DDL column bindings each have their own adapter.

[Implementation](iceberg_field_mapping.cpp)
