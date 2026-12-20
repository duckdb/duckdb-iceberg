# DuckDB execution

Physical operators execute table changes and scans. Put the DuckDB adapter that consumes a plan here, with its local and global execution state. Scan selection and logical filtering live in [planning](../planning/STRUCTURE.md).

- [operator/](operator/STRUCTURE.md) — Write operators.
- [scan/](scan/STRUCTURE.md) — Scan execution.
