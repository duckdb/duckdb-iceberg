# Ordering a planned scan

Use requested order and available bounds to reorder candidate files. Apply the ordering to a filtered view while respecting the delete and statistics conditions for that scan. The stored table sort order is a table-format record in core/metadata/sort.

[Implementation](iceberg_scan_order.cpp)
