# Manifest scan coordination

Coordinate ordered streaming batches and bind decoded records to the current scan. Planner-specific projections and binding cache keys live here. General-purpose file readers and immutable Avro cache payloads belong in [storage/metadata](../../storage/metadata/STRUCTURE.md).

- [avro/](avro/STRUCTURE.md) — Coordinate scanner workers and ordered batch publication.
- [manifest/](manifest/STRUCTURE.md) — Stream decoded entries into a planned scan.
- [manifest_list/](manifest_list/STRUCTURE.md) — Load a complete scan view and resolve inherited row identities.
- [parquet/](parquet/STRUCTURE.md) — Project decoded tracked files for a particular scan.
