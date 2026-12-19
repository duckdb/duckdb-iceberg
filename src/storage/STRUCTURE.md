# Storage and physical formats

Store shared file access, deletion-vector encoding and physical metadata I/O here. Readers accept file options and the caller’s scoped credential. Keep byte encoding and file handling usable by standalone and catalog consumers.

- [metadata/](metadata/STRUCTURE.md) — Metadata readers and writers.
- [statistics/](statistics/STRUCTURE.md) — Data-file statistics.
