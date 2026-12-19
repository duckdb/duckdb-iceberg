# DuckDB and Iceberg planning

Use this tree to resolve snapshots and predicates, select data and delete files, order tasks and bind planner extensions. A planned task can be consumed by the [scan executor](../execution/scan/STRUCTURE.md) or serialized by a SQL function.

- [deletes/](deletes/STRUCTURE.md) — Selecting applicable deletes.
- [metadata_io/](metadata_io/STRUCTURE.md) — Manifest scan coordination.
- [pruning/](pruning/STRUCTURE.md) — Evaluate bound filters and manifest/file statistics.
- [scan_order/](scan_order/STRUCTURE.md) — Order candidate files using requirements and statistics.
- [scan_plan/](scan_plan/STRUCTURE.md) — Iceberg file scan plans.
- [snapshot/](snapshot/STRUCTURE.md) — Translate time-travel selection into a snapshot and schema.
