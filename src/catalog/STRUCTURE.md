# Catalog integration

DuckDB attaches an IcebergCatalog for both REST and SQL backends. Keep attach dispatch, namespace and table lookup, catalog-entry sets, prefetch and backend capabilities here. A backend implements how to load or publish a table.

- [catalog_entry/](catalog_entry/STRUCTURE.md) — DuckDB catalog entries.
- [metastore/](metastore/STRUCTURE.md) — Pointer-based catalogs.
- [rest/](rest/STRUCTURE.md) — REST catalog backend.
- [transaction/](transaction/STRUCTURE.md) — Catalog transactions.
