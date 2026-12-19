# Table catalog entries and binding

The table holds loaded metadata and transaction-local table state. Schema-version entries present DuckDB with the columns visible at a particular version. Put conversion to DuckDB column definitions and binding of partition or sort expressions here.

[Implementation](iceberg_schema_binding.cpp)
