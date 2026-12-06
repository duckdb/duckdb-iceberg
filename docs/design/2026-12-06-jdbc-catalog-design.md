# Design: DuckDB-Iceberg JDBC Catalog Integration

**Date:** 2026-12-06  
**Branch:** `feat/jdbc-catalog`  
**Status:** Draft (Approved Design)

## 1. Motivation & Goals

Today, `duckdb-iceberg` only supports attaching Iceberg catalogs over the Iceberg REST Catalog (IRC) protocol (`src/catalog/rest/`). For local development, CI/testing environments, and lightweight deployments, requiring a running REST catalog server (or Docker Compose stack) adds unnecessary operational overhead.

Apache Iceberg defines a standard **JDBC Catalog** (`org.apache.iceberg.jdbc.JdbcCatalog` in Java/Spark and `SqlCatalog` in PyIceberg) that stores catalog metadata in two relational tables (`iceberg_tables` and `iceberg_namespace_properties`) while writing Iceberg metadata JSON, manifests, and data files directly to warehouse storage.

### Goals
1. **Zero-REST catalog support**: Attach an Iceberg JDBC-compatible catalog backed by any relational database DuckDB can attach (`duckdb`, `sqlite`, `postgres`, `mysql`) via DuckDB's own SQL engine and scanner extensions.
2. **Full read/write parity**: Support namespaces, tables, views, DDL (`CREATE`/`ALTER`/`DROP`/`RENAME`), DML (`INSERT`/`UPDATE`/`DELETE`/`MERGE`), multi-table transactions, and time travel by sharing the existing `IcebergCatalog` and `IcebergTransaction` stack.
3. **Full Apache Iceberg JDBC schema V0 & V1 interop**: Interoperate cleanly with Apache Spark `JdbcCatalog` and PyIceberg `SqlCatalog`, including automatic schema detection and optional auto-initialization on fresh databases.
4. **First-class testing support**: Enable running the existing `catalog_agnostic` sqllogictest suite locally without Docker via a DuckDB-backed JDBC config (`test/configs/jdbc.json`), alongside dedicated JDBC SQL tests and Spark/PyIceberg Python interop tests.

### Non-Goals
- Embedding a JVM or Java JDBC driver in DuckDB.
- Implementing REST-only features (OAuth2, SigV4, vended credentials, server-side scan planning) on JDBC catalogs.
- Supporting non-Iceberg catalog schemas (e.g., Hive Metastore or Hadoop filesystem catalogs) in this change, though the backend abstraction leaves room for them later.

---

## 2. Architecture & `IcebergCatalogBackend` Abstraction

### Current State
`IcebergCatalog`, `IcebergSchemaSet`, `IcebergTableSet`, `IcebergTransaction`, and `IcebergAttach` currently call static `IRCAPI::*` methods (`src/include/catalog/rest/api/catalog_api.hpp`) directly. Those methods assume HTTP transport, REST endpoints, and a remote server that validates `TableRequirement`s, applies `TableUpdate`s, and writes `metadata.json`.

### Target Architecture
Introduce a pluggable `IcebergCatalogBackend` abstract interface (`src/include/catalog/iceberg_catalog_backend.hpp`) owned by `IcebergCatalog`. All catalog, schema, table, view, and transaction operations delegate metadata persistence through `catalog.GetBackend()`.

```mermaid
flowchart TD
    Attach["IcebergAttach::Attach"] -->|"CATALOG_TYPE 'rest' (default)"| RestBackend["RestCatalogBackend"]
    Attach -->|"CATALOG_TYPE 'jdbc'"| JdbcBackend["JdbcCatalogBackend"]

    Catalog["IcebergCatalog / IcebergTransaction / SchemaSet / TableSet"] --> Backend["IcebergCatalogBackend (interface)"]
    Backend --> RestBackend
    Backend --> JdbcBackend

    RestBackend --> IRCAPI["IRCAPI (HTTP / OAuth2 / SigV4)"]
    JdbcBackend --> SqlConn["Internal Attached SQL DB\n(DuckDB / SQLite / Postgres / MySQL)"]
    JdbcBackend --> Committer["IcebergMetadataCommitter\n(Requirements + Updates + JSON Writer)"]
    Committer --> FS["DuckDB FileSystem\n(Local / S3 / GCS / Azure)"]
```

### `IcebergCatalogBackend` Interface Contract
Each method operates on the existing `rest_api_objects` / `IRCAPISchema` / `CommitResult` / `IcebergLoadTableResult` / `IcebergLoadViewResult` domain types so `IcebergCatalog` and `IcebergTransaction` require no duplicate data models:

- **Capabilities**:
  - `SupportsMultiTableCommit() const`
  - `SupportsViews() const`
  - `SupportsNestedNamespaces() const`
  - `SupportsStagedCreate() const`
- **Namespaces**:
  - `ListSchemas(ClientContext &, const vector<string> &parent)`
  - `SchemaExists(ClientContext &, const vector<string> &ns)`
  - `GetSchemaProperties(ClientContext &, const vector<string> &ns)`
  - `CreateSchema(ClientContext &, const vector<string> &ns, const case_insensitive_map_t<string> &properties)`
  - `DropSchema(ClientContext &, const vector<string> &ns)`
  - `UpdateSchemaProperties(ClientContext &, const vector<string> &ns, const SchemaPropertyUpdates &updates)`
- **Tables**:
  - `ListTables(ClientContext &, const vector<string> &ns, bool allow_forbidden)`
  - `LoadTable(ClientContext &, const vector<string> &ns, const string &table_name, const optional<string> &cached_validator)`
  - `CreateTable(ClientContext &, const vector<string> &ns, const IcebergCreateTableRequest &request)`
  - `CommitTable(ClientContext &, const vector<string> &ns, const string &table_name, const rest_api_objects::CommitTableRequest &request)`
  - `CommitMultiTable(ClientContext &, const rest_api_objects::CommitTransactionRequest &request)`
  - `DropTable(ClientContext &, const vector<string> &ns, const string &table_name, bool purge_requested)`
  - `RenameTable(ClientContext &, const vector<string> &src_ns, const string &src_name, const vector<string> &dst_ns, const string &dst_name)`
- **Views**:
  - `ListViews(ClientContext &, const vector<string> &ns)`
  - `LoadView(ClientContext &, const vector<string> &ns, const string &view_name)`
  - `CreateView(ClientContext &, const vector<string> &ns, const rest_api_objects::CreateViewRequest &request)`
  - `ReplaceView(ClientContext &, const vector<string> &ns, const string &view_name, const rest_api_objects::CommitViewRequest &request)`
  - `DropView(ClientContext &, const vector<string> &ns, const string &view_name)`

### Directory Layout
```
src/
├── include/catalog/
│   ├── iceberg_catalog_backend.hpp          # Abstract backend interface
│   ├── iceberg_metadata_committer.hpp       # Requirement validation, update application, JSON metadata writer
│   ├── rest/                                # Existing REST catalog + RestCatalogBackend wrapper
│   └── jdbc/
│       ├── jdbc_catalog_backend.hpp         # JdbcCatalogBackend implementation
│       ├── jdbc_connection.hpp              # Internal DuckDB attached DB & thread-safe query runner
│       ├── jdbc_schema.hpp                  # V0/V1 DDL, schema detection, row mapping
│       └── jdbc_sql_dialect.hpp             # Dialect SQL helpers (DuckDB, SQLite, Postgres, MySQL)
└── catalog/
    ├── CMakeLists.txt
    ├── iceberg_metadata_committer.cpp
    ├── rest/                                # Existing REST sources + rest_catalog_backend.cpp
    └── jdbc/
        ├── CMakeLists.txt
        ├── jdbc_catalog_backend.cpp
        ├── jdbc_connection.cpp
        ├── jdbc_schema.cpp
        └── jdbc_sql_dialect.cpp
```

---

## 3. ATTACH Syntax, URI Resolution & Backing SQL Connection

### SQL Syntax
```sql
ATTACH '<catalog_name>' AS my_lake (
    TYPE ICEBERG,
    CATALOG_TYPE 'jdbc',
    URI 'sqlite:/path/to/catalog.db',       -- or 'postgres:...', 'mysql:...', 'duckdb:/path/to/cat.duckdb', 'duckdb::memory:'
    WAREHOUSE '/path/to/warehouse',         -- local path or s3://... / gs://... / az://...
    SCHEMA_VERSION 'auto',                  -- optional: 'auto' (default), 'v0', 'v1'
    INIT_CATALOG_TABLES true,               -- optional: default true (creates tables if missing)
    NAMESPACE_SEPARATOR '.'                 -- optional: default '.' (matches Apache Iceberg JdbcCatalog)
);
```

### Option Rules
- **`CATALOG_TYPE`**: `'rest'` (default, preserves 100% backward compatibility) or `'jdbc'`.
- **Attach path (`<catalog_name>`)**: Stored as `catalog_name` in `iceberg_tables` and `iceberg_namespace_properties`. If the attach path is empty (`ATTACH '' AS my_lake ...`), defaults to the attached database alias (`my_lake`).
- **`WAREHOUSE`**: Required for `CATALOG_TYPE 'jdbc'`. Specifies the root storage location for table and view metadata/data files (e.g., `/tmp/wh`, `file:///tmp/wh`, `s3://bucket/wh`, `gs://bucket/wh`). Because `ATTACH` path holds `<catalog_name>` for JDBC catalogs, `WAREHOUSE` is accepted as an attach option specifically when `CATALOG_TYPE 'jdbc'` is set (REST continues to reject a separate `WAREHOUSE` option).
- **`URI`**: Required for `CATALOG_TYPE 'jdbc'`. Supported prefixes:
  - `duckdb:<path>` (including `duckdb::memory:`) → native DuckDB storage
  - `sqlite:<path>` or `jdbc:sqlite:<path>` → DuckDB `sqlite` extension (`TYPE SQLITE`)
  - `postgres:<connstr>`, `postgresql:<connstr>`, or `jdbc:postgresql://<connstr>` → DuckDB `postgres` extension (`TYPE POSTGRES`)
  - `mysql:<connstr>` or `jdbc:mysql://<connstr>` → DuckDB `mysql` extension (`TYPE MYSQL`)
- **`SCHEMA_VERSION`**: `'auto'` (default), `'v0'`, or `'v1'`.
- **`INIT_CATALOG_TABLES`**: Boolean, default `true`. Ignored/disabled when `READ_ONLY` is specified on `ATTACH`.
- **`NAMESPACE_SEPARATOR`**: Default `'.'` for JDBC (matching Apache Iceberg `JdbcUtil`).
- **REST-only options**: Specifying `AUTHORIZATION_TYPE`, `ENDPOINT_TYPE`, `ACCESS_DELEGATION_MODE`, `PREFIX`, or `ENCODE_ENTIRE_PREFIX` with `CATALOG_TYPE 'jdbc'` throws `InvalidConfigurationException`.

### Backing SQL Connection Lifecycle
1. During `IcebergAttach::Attach`, `JdbcConnection` parses `URI` into `(dialect, attach_path, attach_type)` and internally attaches the backing database under a unique internal alias (e.g. `__iceberg_jdbc_<uuid>`) via DuckDB's `DatabaseManager::AttachDatabase` (propagating `AccessMode::READ_ONLY` when set).
2. If the required scanner extension (`sqlite`, `postgres`, `mysql`) is not loaded, DuckDB's standard extension autoloading is attempted; if unavailable, `JdbcConnection` raises an actionable `InvalidConfigurationException` (e.g., `"JDBC catalog URI requires the 'sqlite' extension. Run INSTALL sqlite; LOAD sqlite;"`).
3. Storage credentials for `WAREHOUSE` (S3, GCS, Azure) use DuckDB's standard `CREATE SECRET` mechanism—no REST credential vending is involved.
4. `JdbcConnection` executes all metadata SQL with parameterized prepared statements against the internal attached database.
5. On `DETACH` / `JdbcCatalogBackend` destruction, the internal metadata database is cleanly detached.

---

## 4. Iceberg JDBC Schema (V0/V1), SQL Dialect Layer & CAS Commits

### Schema Definition
Matches Apache Iceberg `JdbcCatalog` (`JdbcUtil.java`) and PyIceberg `SqlCatalog`:

**`iceberg_tables` (V1):**
```sql
CREATE TABLE IF NOT EXISTS iceberg_tables (
    catalog_name VARCHAR(255) NOT NULL,
    table_namespace VARCHAR(255) NOT NULL,
    table_name VARCHAR(255) NOT NULL,
    metadata_location VARCHAR(1000),
    previous_metadata_location VARCHAR(1000),
    iceberg_type VARCHAR(5),
    PRIMARY KEY (catalog_name, table_namespace, table_name)
);
```
- **V0 compatibility**: V0 omits `iceberg_type`. Under V1, rows where `iceberg_type IS NULL` are treated as `'TABLE'` so V0 rows upgraded or written by older tools remain readable.
- **`iceberg_type` values**: `'TABLE'` or `'VIEW'`.

**`iceberg_namespace_properties`:**
```sql
CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (
    catalog_name VARCHAR(255) NOT NULL,
    namespace VARCHAR(255) NOT NULL,
    property_key VARCHAR(255),
    property_value VARCHAR(1000),
    PRIMARY KEY (catalog_name, namespace, property_key)
);
```
- Empty namespaces are persisted with the sentinel property `('exists', 'true')` (matching Apache Iceberg `JdbcUtil.NAMESPACE_EXISTS_PROPERTY`), ensuring empty namespaces created by DuckDB are visible to Spark/PyIceberg and vice versa.

### Schema Version Detection (`SCHEMA_VERSION 'auto'`)
On attach:
1. Probe whether `iceberg_tables` exists in the backing database.
2. If it does not exist:
   - If `READ_ONLY` or `INIT_CATALOG_TABLES = false`, throw `InvalidConfigurationException`.
   - Otherwise, create `iceberg_tables` (V1, or V0 if explicitly requested via `SCHEMA_VERSION 'v0'`) and `iceberg_namespace_properties`.
3. If `iceberg_tables` exists:
   - Inspect its columns for `iceberg_type`. Present → `V1`; absent → `V0`.
   - If the user explicitly passed `SCHEMA_VERSION 'v1'` against a V0 table, throw `InvalidConfigurationException` rather than silently altering an external database.

### Client-Side `IcebergMetadataCommitter` & Atomic CAS Commits
Because there is no REST server to apply metadata mutations, `IcebergMetadataCommitter` handles table and view metadata transitions locally:

1. **Read current state**: Fetch `metadata_location` from `iceberg_tables` and read/parse the current `TableMetadata` (or `ViewMetadata`) JSON via `FileSystem`.
2. **Check requirements**: Validate every `TableRequirement` (`assert-create`, `assert-table-uuid`, `assert-ref-snapshot-id`, `assert-current-schema-id`, `assert-last-assigned-field-id`, `assert-default-spec-id`, `assert-last-assigned-partition-id`, `assert-default-sort-order-id`) or `ViewRequirement` (`assert-view-uuid`). Any violation fails with a conflict/requirement error before writing any file.
3. **Apply updates**: Apply all `TableUpdate`s / `ViewUpdate`s in order to construct the next metadata JSON, advancing `last-updated-ms` and appending the prior metadata location to `metadata-log` (respecting `write.metadata.previous-versions-max`).
4. **Write metadata file**: Serialize to `<table_location>/metadata/<version_padded>-<uuid>.metadata.json` via DuckDB `FileSystem` (temp file + atomic rename on local filesystems; unique UUID-named put on object stores).
5. **Optimistic CAS in SQL transaction**:
   ```sql
   UPDATE iceberg_tables
   SET metadata_location = $1, previous_metadata_location = $2
   WHERE catalog_name = $3
     AND table_namespace = $4
     AND table_name = $5
     AND metadata_location = $2
     AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL) -- V1 only
   ```
   Verify affected row count is `1`. If `0`, another writer committed concurrently: best-effort delete the newly written orphan metadata file and return a `CommitResult` conflict (`HTTPStatusCode::Conflict_409` equivalent) so `IcebergTransaction`'s existing retry loop re-reads and retries.

### Multi-Table Transactions (`CommitMultiTable`)
1. For each table in `CommitTransactionRequest`, read current metadata, check requirements, apply updates, and write its new `<v>-<uuid>.metadata.json`.
2. Execute all CAS `UPDATE`s (and `INSERT`s for staged creates) inside a single SQL `BEGIN` / `COMMIT` transaction on the backing DB.
3. If any statement affects 0 rows or raises a constraint violation, `ROLLBACK` the SQL transaction, best-effort delete all newly written metadata files, and return Conflict.

### SQL Dialect Layer (`JdbcSqlDialect`)
A small dialect helper encapsulates the few SQL differences across DuckDB, SQLite, PostgreSQL, and MySQL:
- Identifier quoting (`"..."` for DuckDB/SQLite/PostgreSQL; `` `...` `` for MySQL).
- Namespace property upsert (`INSERT ... ON CONFLICT (catalog_name, namespace, property_key) DO UPDATE SET property_value = excluded.property_value` for DuckDB/SQLite/PostgreSQL; `ON DUPLICATE KEY UPDATE property_value = VALUES(property_value)` for MySQL).
- Extracting affected row count from DuckDB's `QueryResult` after `UPDATE`/`DELETE`.

---

## 5. Error Handling, Concurrency & Edge Cases

- **Concurrency & Thread Safety**:
  - Within a DuckDB process, `JdbcConnection` owns a dedicated `Connection` to the internal attached database guarded by a `mutex`, so parallel `IcebergTablePrefetch` and scan-planning threads never race on the connection and SQL transactions (`BEGIN`/`COMMIT`/`ROLLBACK`) are strictly serialized.
  - For SQLite, configure busy-timeout handling and short exponential backoff on transient `SQLITE_BUSY` / lock errors to support concurrent multi-process access (e.g., DuckDB + Spark/PyIceberg).
- **Orphan Metadata Cleanup**:
  - Any metadata JSON file written during a commit that fails CAS or rolls back is deleted on a best-effort basis without masking the original error.
- **Table Purge on `DROP TABLE`**:
  - When `PURGE_REQUESTED = true` (or `DROP TABLE ... PURGE`), remove the table's data files, delete files, manifests, manifest lists, and metadata JSON files after deleting the `iceberg_tables` row. When `PURGE_REQUESTED = false`, only delete the catalog row.
- **Staged Table Creation (`CREATE TABLE` / `CTAS`)**:
  - Initial `TableMetadata` is staged in memory during the transaction and persisted (`00000-<uuid>.metadata.json` + `INSERT INTO iceberg_tables`) at commit time, preventing orphaned entries if `CTAS` fails mid-execution.
- **Table Location Resolution**:
  - Uses explicit `LOCATION` if provided; otherwise `<namespace.location>/<table_name>` if the namespace has a `location` property in `iceberg_namespace_properties`; otherwise `<warehouse>/<ns_path>/<table_name>`.
- **V0 View Operations**:
  - On a V0 schema (no `iceberg_type` column), `CreateView` / `ReplaceView` / `DropView` throw `InvalidConfigurationException` explaining that views require JDBC schema V1, and `ListViews` returns an empty list.
- **Metadata Cache Validation**:
  - `LoadTableResultCache` uses `metadata_location` as the cache validator (analogous to HTTP ETag in REST). If `iceberg_tables.metadata_location` matches the cached entry, `JdbcCatalogBackend::LoadTable` skips re-reading and re-parsing the metadata JSON file from storage.
- **Drop Namespace Safety**:
  - `DropSchema` checks that no tables, views, or child namespaces exist under the target namespace before deleting from `iceberg_namespace_properties` inside a SQL transaction.

---

## 6. Testing Strategy & CI Integration

### 1. Local `catalog_agnostic` Suite without Docker (`test/configs/jdbc.json`)
Add `test/configs/jdbc.json` using native DuckDB storage (`duckdb:`) so the full catalog-agnostic sqllogictest suite can run locally and in CI with zero Docker containers, zero network, and zero extra extensions:
```json
{
  "on_init": "ATTACH 'test_catalog' AS my_datalake (TYPE ICEBERG, CATALOG_TYPE 'jdbc', URI 'duckdb:__TEST_DIR__/jdbc_catalog.duckdb', WAREHOUSE '__TEST_DIR__/jdbc_warehouse');",
  "statically_loaded_extensions": ["parquet", "json", "avro", "iceberg"],
  "test_env": {
    "CATALOG_TEST_CONFIG_SETUP": "jdbc"
  },
  "skip_tests": []
}
```
*(In implementation, `skip_tests` will list only REST-specific tests such as OAuth2, SigV4, vended credentials, and HTTP retry/header assertions, each with a concrete reason.)*
Add a `make test_jdbc_reldebug` (and `test_jdbc_debug`) target mirroring `make test_mock_native_reldebug`, and validate all configs with `jq empty test/configs/*.json`.

### 2. Dedicated JDBC SQL Tests (`test/sql/local/jdbc_catalog/`)
- Auto-init (V1) vs pre-existing V0 schema detection and view-rejection error.
- Multi-level namespaces, namespace properties (`exists` sentinel, custom `location`), `ALTER` / `DROP SCHEMA` non-empty checks.
- Full DDL/DML/Views/Time-travel/Multi-table commit + rollback.
- `READ_ONLY` attach, `INIT_CATALOG_TABLES false`, invalid URI / missing `WAREHOUSE` / conflicting REST options error handling, `DETACH` cleanup.
- SQLite backend tests (`sqlite:` and `jdbc:sqlite:` URI normalization) guarded when the `sqlite` extension is available.

### 3. Cross-Engine Python Interop Tests (`test/python/jdbc/`)
- **PyIceberg `SqlCatalog`** (SQLite file on disk, zero Docker):
  - PyIceberg creates namespaces/tables/views and writes data → DuckDB reads, time-travels, and mutates (`INSERT`/`UPDATE`/`DELETE`/`MERGE`) → PyIceberg reads back and validates results.
  - DuckDB initializes catalog, creates namespaces/tables/views, and writes data → PyIceberg reads back cleanly.
- **PySpark `JdbcCatalog`** (marked `@pytest.mark.requires_spark`, using SQLite JDBC driver in `.venv-spark4`):
  - Round-trip verification between Spark `org.apache.iceberg.jdbc.JdbcCatalog` and DuckDB on both V0 and V1 schemas.

### 4. C++ API Unit Tests
Add a C++ test target (alongside `unittest_iceberg_native` / `unittest_iceberg_cache`) covering:
- `IcebergMetadataCommitter`: every `TableRequirement` check, `TableUpdate` application, metadata-log rotation, and JSON round-trip.
- Simulated concurrent CAS conflict detection, retry, and orphan metadata JSON cleanup.
