# Table metadata model

This tree follows the table format. Table metadata ties schemas, partition specs, sort orders, snapshots, refs and statistics-file descriptors together by ID. Keep model invariants and lookups beside the records. Member functions that convert these records to or from generated JSON objects are implemented alongside the schema and table-metadata serializers. File discovery, codecs and writers live in [metadata storage](../../storage/metadata/STRUCTURE.md).

- [manifest/](manifest/STRUCTURE.md) — Manifest records.
- [partition/](partition/STRUCTURE.md) — Partition specs, fields and tuples.
- [puffin/](../../include/core/metadata/puffin/) — Puffin blob and footer records.
- [schema/](schema/STRUCTURE.md) — Schemas, nested columns, IDs and name mappings.
- [snapshot/](snapshot/STRUCTURE.md) — Snapshots, references and summary metrics.
- [sort/](sort/STRUCTURE.md) — Sort orders, directions and null ordering.
