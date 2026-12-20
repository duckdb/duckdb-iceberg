# Iceberg COPY binding

This is the SQL entry point for COPY with the Iceberg format. It validates the requested destination and options and builds the bound table metadata. Physical data-file output and publication of the standalone table happen in execution/operator/copy.

[Implementation](iceberg_copy_function.cpp)
