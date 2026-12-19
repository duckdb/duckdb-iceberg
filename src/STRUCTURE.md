# Iceberg extension source

Extension loading, setting registration and logging live at the root. Follow the directory that owns the operation when adding code. Shared table-format records belong in core. SQL registration, bindings, physical I/O and transaction state have their own owners.

- [catalog/](catalog/STRUCTURE.md) — Catalog integration.
- [common/](common/STRUCTURE.md) — Shared values and utilities.
- [core/](core/STRUCTURE.md) — Iceberg table-format model.
- [execution/](execution/STRUCTURE.md) — DuckDB execution.
- [function/](function/STRUCTURE.md) — SQL functions.
- [grammar/](grammar/STRUCTURE.md) — SQL grammar extensions.
- [include/](include/STRUCTURE.md) — C++ headers.
- [maintenance/](maintenance/STRUCTURE.md) — Table maintenance.
- [planning/](planning/STRUCTURE.md) — DuckDB and Iceberg planning.
- [rest_catalog/](rest_catalog/STRUCTURE.md) — Generated REST objects.
- [storage/](storage/STRUCTURE.md) — Storage and physical formats.
