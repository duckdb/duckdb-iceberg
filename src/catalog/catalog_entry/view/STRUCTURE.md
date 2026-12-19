# View catalog entries

Build DuckDB view entries from the dialect, SQL and namespace in Iceberg view metadata. This includes the entry used to report why a view cannot be bound. Backend loading and HTTP requests are handled by the catalog.

View-specific ALTER handling belongs here. Iceberg views currently reject ALTER, including column comments that resolve to a view.

[Implementation](iceberg_view_entry.cpp)
