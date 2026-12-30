# Table maintenance

Keep each maintenance operation’s candidate selection, logical and physical operators, and file cleanup together. Shared table loading resolves the attached table in the caller’s transaction. SQL-facing registration and argument handling live in [function/maintenance](../function/maintenance/STRUCTURE.md). The data-file and position-delete-file rewrites share option parsing (`maintenance_options.cpp`) and the delete-to-data-file partition match (`delete_file_matching.cpp`).
