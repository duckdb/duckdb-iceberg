# DuckDB catalog entries

The schema, table and view directories hold the objects DuckDB exposes through catalog lookup and binding. A table entry can have several schema versions. Backend-specific transport belongs to the backend.

- [schema/](schema/STRUCTURE.md) — Namespace lookup and DDL dispatch.
- [table/](table/STRUCTURE.md) — Table state, ALTER operations, schema versions and DuckDB bindings.
- [view/](view/STRUCTURE.md) — DuckDB view entries, binding and view-specific DDL checks.
