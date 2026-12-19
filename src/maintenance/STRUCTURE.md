# Table maintenance

Keep each maintenance operation’s candidate selection, logical and physical operators, and file cleanup together. Shared table loading resolves the attached table in the caller’s transaction. SQL-facing registration and argument handling live in [function/maintenance](../function/maintenance/STRUCTURE.md).
