# Copy-on-write DML

Plan the rewrite of files touched by delete, update or merge, carry matched rows through execution, and pass retained or replacement rows to the shared writer. Row counting and row lineage must agree across the collection and write sides of a rewrite.

[Implementation](iceberg_copy_on_write.cpp)
