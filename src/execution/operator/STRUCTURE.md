# Write operators

Insert, overwrite, update, delete, merge and file-rewrite operations live here with their physical-plan construction. The copy child writes data files and interprets COPY results. The copy-on-write child rewrites touched files and tracks affected rows.

- [copy/](copy/STRUCTURE.md) — Shared physical data-file output and COPY results.
- [copy_on_write/](copy_on_write/STRUCTURE.md) — Rewrite touched data files for copy-on-write DML.
