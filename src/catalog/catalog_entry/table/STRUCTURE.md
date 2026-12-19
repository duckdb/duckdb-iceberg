# Table catalog entries and binding

The table holds loaded metadata and transaction-local table state. Schema-version entries present DuckDB with the columns visible at a particular version. Put conversion to DuckDB column definitions and binding of partition or sort expressions here.

- [iceberg_schema_binding.cpp](iceberg_schema_binding.cpp) maps table schemas to DuckDB columns.
- [iceberg_table_alter.cpp](iceberg_table_alter.cpp) handles table renames, column and nested-field changes, column moves, partition and sort changes, and table options. Renames stage a transaction rename. Other changes operate on the transaction's writable table.
- [iceberg_table_schema_evolution.cpp](iceberg_table_schema_evolution.cpp) installs schema versions for ALTER and table replacement. ALTER also checks fields used by identifiers, partition specs and sort orders, and updates field-name mappings and per-column properties.
