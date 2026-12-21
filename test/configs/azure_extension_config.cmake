# Test-only extension config: the azure-mock job builds with it through
# EXTRA_EXTENSION_CONFIGS (see .github/workflows/test-azure-mock-catalog.yml).
# Iceberg itself does not link against azure: OAuth2 only reads the token a duckdb-azure
# EXPORT_TOKEN secret stores (duckdb/duckdb-azure#191), so release builds leave azure out.
duckdb_extension_load(azure
        GIT_URL https://github.com/duckdb/duckdb-azure
        GIT_TAG 88df5fbefd5314a7893c634cf208ed7c871c9953
)
duckdb_extension_statically_link(azure)
