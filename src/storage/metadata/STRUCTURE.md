# Metadata readers and writers

This is the common I/O layer for catalog commits, standalone COPY, maintenance and scans. Table metadata, Puffin I/O, snapshot writing, row-ID allocation and bitmap encoding live here. Avro and Parquet have their own physical manifest layouts.

- [avro/](avro/STRUCTURE.md) — Avro metadata files.
- [parquet/](parquet/STRUCTURE.md) — Parquet manifests.
