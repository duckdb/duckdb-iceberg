# Design: DuckDB-Iceberg JDBC Catalog Integration

**Date:** 2026-12-06  
**Branch:** `feat/jdbc-catalog`  
**Status:** Approved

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
`IcebergCatalog`, `IcebergSchemaSet`, `IcebergTableSet`, `IcebergSchemaEntry`, `IcebergTable`, `IcebergTransaction`, `IcebergAttach`, `IcebergTableSecretProvider`, and the maintenance operators (`remove_orphan_files_operator`, `expire_snapshots_operator`) currently call static `IRCAPI::*` methods (`src/include/catalog/rest/api/catalog_api.hpp`) directly. Those methods assume HTTP transport, REST endpoints, JSON string serialization at the call site, `catalog.supported_urls` capability checks, and a remote server that validates `TableRequirement`s, applies `TableUpdate`s, and writes `metadata.json`.

### Target Architecture
Introduce a pluggable `IcebergCatalogBackend` abstract interface (`src/include/catalog/iceberg_catalog_backend.hpp`) owned by `IcebergCatalog`. All catalog, schema, table, view, maintenance, and transaction operations delegate metadata persistence and capability queries through `catalog.GetBackend()`.

```mermaid
flowchart TD
    Attach["IcebergAttach::Attach"] -->|"CATALOG_TYPE 'rest' (default)"| RestBackend["RestCatalogBackend"]
    Attach -->|"CATALOG_TYPE 'jdbc'"| JdbcBackend["JdbcCatalogBackend"]

    Catalog["IcebergCatalog / IcebergTransaction / SchemaSet / TableSet / Maintenance"] --> Backend["IcebergCatalogBackend (interface)"]
    Backend --> RestBackend
    Backend --> JdbcBackend

    RestBackend --> IRCAPI["IRCAPI (HTTP / JSON Serialization / OAuth2 / SigV4)"]
    JdbcBackend --> SqlConn["Internal Attached SQL DB\n(DuckDB / SQLite / Postgres / MySQL)"]
    JdbcBackend --> Committer["IcebergMetadataCommitter\n(Requirements + Updates + JSON Writer)"]
    Committer --> FS["DuckDB FileSystem\n(Local / S3 / GCS / Azure)"]
```

### Serialization Boundary
Request serialization moves entirely inside `RestCatalogBackend`:
- Callers (`IcebergTransaction`, `IcebergAttach`, `IcebergTableSet`) construct and pass typed `rest_api_objects::*` structs (`CommitTableRequest`, `CommitTransactionRequest`, `RenameTableRequest`, `CreateNamespaceRequest`, `UpdateNamespacePropertiesRequest`, `CreateViewRequest`) to `IcebergCatalogBackend`.
- `RESTObjectToJSONString` / `ConstructTableUpdateJSON` in `src/catalog/rest/transaction/iceberg_transaction.cpp` move into `RestCatalogBackend`.
- The hand-written `JSONWriter` view-creation payload in `IcebergTransaction::DoViewCreates` (`src/catalog/rest/transaction/iceberg_transaction.cpp:~951-1022`) is refactored to populate a typed `rest_api_objects::CreateViewRequest`, which `RestCatalogBackend` serializes via `ToJSON()` and `JdbcCatalogBackend` consumes directly.
- Error text in `IcebergTransaction` (e.g., `"Iceberg REST Catalog cannot commit this transaction atomically..."` at `iceberg_transaction.cpp:455-488`) is updated to catalog-neutral wording (`"Iceberg catalog cannot commit..."`).

### `IcebergCatalogBackend` Interface Contract
Each method operates on the existing `rest_api_objects` / `IRCAPISchema` / `CommitResult` / `IcebergLoadTableResult` / `IcebergLoadViewResult` / `LoadTableCachePublication` domain types so `IcebergCatalog` and `IcebergTransaction` require no duplicate data models:

- **Capabilities** (replaces direct `catalog.supported_urls.count(...)` checks outside `RestCatalogBackend`):
  - `SupportsMultiTableCommit() const`
  - `SupportsViews() const`
  - `SupportsNestedNamespaces() const`
  - `SupportsStagedCreate() const`
  - `SupportsNamespaceProperties() const`
  - `SupportsVendedCredentials() const`
  - `SupportsServerSideScanPlanning() const`
- **Namespaces**:
  - `ListSchemas(ClientContext &, const vector<string> &parent)`
  - `SchemaExists(ClientContext &, const vector<string> &ns)`
  - `GetSchemaProperties(ClientContext &, const vector<string> &ns)`
  - `CreateSchema(ClientContext &, const rest_api_objects::CreateNamespaceRequest &request)` (returns `bool`: `false` if namespace already exists)
  - `DropSchema(ClientContext &, const vector<string> &ns)`
  - `UpdateSchemaProperties(ClientContext &, const vector<string> &ns, const rest_api_objects::UpdateNamespacePropertiesRequest &request)`
- **Tables**:
  - `ListTables(ClientContext &, const vector<string> &ns, bool allow_forbidden = true)`
  - `TableExists(ClientContext &, const vector<string> &ns, const string &table_name)`
  - `LoadTable(ClientContext &, const vector<string> &ns, const string &table_name, optional_ptr<const LoadTableCachePublication> publication = nullptr)`
  - `CreateTable(ClientContext &, const vector<string> &ns, const IcebergCreateTableRequest &request)`
  - `CommitTable(ClientContext &, const vector<string> &ns, const string &table_name, const rest_api_objects::CommitTableRequest &request)`
  - `CommitMultiTable(ClientContext &, const rest_api_objects::CommitTransactionRequest &request)`
  - `DropTable(ClientContext &, const vector<string> &ns, const string &table_name, bool purge_requested)`
  - `RenameTable(ClientContext &, const rest_api_objects::RenameTableRequest &request)`
- **Views**:
  - `ListViews(ClientContext &, const vector<string> &ns)`
  - `LoadView(ClientContext &, const vector<string> &ns, const string &view_name)`
  - `CreateView(ClientContext &, const vector<string> &ns, const rest_api_objects::CreateViewRequest &request)`
  - `DropView(ClientContext &, const vector<string> &ns, const string &view_name)`
  - *(Note: `ReplaceView` is intentionally omitted because `IRCAPI` has no view-replace endpoint and `IcebergSchemaEntry::CreateView` rejects `CREATE OR REPLACE`. It can be added later alongside REST `POST /v1/{prefix}/namespaces/{ns}/views/{view}`.)*
- **Credentials**:
  - `GetTableCredentials(ClientContext &, const vector<string> &ns, const string &table_name)` — returns an empty `APIResult<IRCAPICredentials>` (no vended credentials) for JDBC so `IcebergTableSecretProvider` falls back to DuckDB storage secrets.

### Complete `IRCAPI` Call-Site Mapping
Every static method on `IRCAPI` (`src/include/catalog/rest/api/catalog_api.hpp:159-211`) and every call site outside `src/catalog/rest/api/` is accounted for below:

| `IRCAPI` static method | Existing call sites outside `src/catalog/rest/api/` | Target disposition | JDBC behavior |
|---|---|---|---|
| `GetTables` | `iceberg_table_set.cpp:640` | `backend.ListTables(...)` | Queries `iceberg_tables` where `iceberg_type = 'TABLE' OR iceberg_type IS NULL`. |
| `VerifyResponse` | *(internal to `catalog_api.cpp`)* | REST-only helper inside `RestCatalogBackend` / `IRCAPI` | Not called by JDBC. |
| `VerifySchemaExistence` (2 overloads) | `iceberg_attach.cpp:538,547`, `iceberg_catalog.cpp:209,249`, `iceberg_schema_set.cpp:71`, `iceberg_schema_entry.cpp:1361`, `remove_orphan_files_operator.cpp:326` | `backend.SchemaExists(...)` | Checks union of `iceberg_namespace_properties` and `iceberg_tables.table_namespace` (§4). |
| `VerifyTableExistence` | *(no external callers today; kept on interface for completeness)* | `backend.TableExists(...)` | Queries `iceberg_tables` by primary key and `iceberg_type`. |
| `ParseSchemaName` | `iceberg_attach.cpp:556`, `iceberg_transaction.cpp:860,877`, `iceberg_catalog.cpp:218,228`, `iceberg_schema_set.cpp:85`, `expire_snapshots_operator.cpp:27` | Move to backend-neutral utility (`IcebergNamespaceUtils::ParseSchemaName`) | Shared unchanged across REST and JDBC. |
| `GetTable` | `iceberg_table_set.cpp:55`, `iceberg_table.cpp:945`, `iceberg_transaction.cpp:584`, `remove_orphan_files_operator.cpp:404` | `backend.LoadTable(..., publication)` | Reads `metadata_location` from `iceberg_tables`; validates against `publication->etag` (§5). |
| `GetTableCredentials` | `iceberg_table_secret_provider.cpp:181` | `backend.GetTableCredentials(...)` (gated by `SupportsVendedCredentials()`) | `SupportsVendedCredentials()` returns `false`; JDBC never registers vended-credential refresh providers and falls back to DuckDB secrets. |
| `GetNamespace` | `iceberg_transaction.cpp:495` | `backend.GetSchemaProperties(...)` | Queries `iceberg_namespace_properties` (filtering out internal `exists` sentinel if appropriate or returning all properties matching Java `JdbcCatalog`). |
| `GetSchemas` | `iceberg_schema_set.cpp` (via `IcebergListSchemasRequest`) | `backend.ListSchemas(...)` | Unions `iceberg_namespace_properties` and `iceberg_tables.table_namespace` with nested-prefix matching (§4). |
| `CommitTableUpdate` | `iceberg_transaction.cpp:821` | `backend.CommitTable(...)` | Runs `IcebergMetadataCommitter` + single-table SQL CAS (§4). |
| `CommitTableDelete` | `iceberg_transaction.cpp:845,1166` | `backend.DropTable(..., purge_requested)` | Deletes `iceberg_tables` row; optionally purges reachable files (§5). |
| `CommitTableRename` | `iceberg_transaction.cpp:754` | `backend.RenameTable(...)` | Updates `(table_namespace, table_name)` in `iceberg_tables` inside a SQL transaction. |
| `CommitMultiTableUpdate` | `iceberg_transaction.cpp:782` | `backend.CommitMultiTable(...)` | Writes metadata files for all tables, then executes all CAS `UPDATE`/`INSERT` statements in one SQL transaction (§4). |
| `CommitNamespaceCreate` | `iceberg_attach.cpp:560`, `iceberg_transaction.cpp:867` | `backend.CreateSchema(...)` | Inserts `('exists', 'true')` and any user properties into `iceberg_namespace_properties`. |
| `CommitNamespaceDrop` | `iceberg_transaction.cpp:878` | `backend.DropSchema(...)` | Verifies no tables/views/child namespaces exist, then deletes rows from `iceberg_namespace_properties`. |
| `CommitNamespacePropertiesUpdate` | `iceberg_transaction.cpp:895` | `backend.UpdateSchemaProperties(...)` | Upserts updates and deletes removals in `iceberg_namespace_properties` inside a SQL transaction. |
| `CommitNewTable` | `iceberg_table_set.cpp:471` | `backend.CreateTable(...)` | Initializes metadata via `IcebergMetadataCommitter`; if staged, returns metadata without SQL `INSERT`; otherwise writes `00000-<uuid>.metadata.json` and inserts into `iceberg_tables`. |
| `GetCatalogConfig` | `iceberg_attach.cpp:493` | REST-only bootstrap path in `IcebergAttach::Attach` | Bypassed when `CATALOG_TYPE 'jdbc'`; JDBC resolves options locally without an HTTP `/config` call. |
| `GetViews` | `iceberg_table_set.cpp:737` | `backend.ListViews(...)` | V1: queries `iceberg_tables` where `iceberg_type = 'VIEW'`. V0: returns empty list. |
| `GetView` | `iceberg_table_set.cpp:741` | `backend.LoadView(...)` | V1: reads `metadata_location` and parses `ViewMetadata` JSON. V0: returns not-found. |
| `CommitNewView` | `iceberg_transaction.cpp:1022` | `backend.CreateView(...)` | V1: writes view metadata JSON via `IcebergMetadataCommitter` and inserts into `iceberg_tables` with `iceberg_type = 'VIEW'`. V0: throws `InvalidConfigurationException`. |
| `CommitViewDelete` | `iceberg_transaction.cpp:1030` | `backend.DropView(...)` | V1: deletes `iceberg_tables` row where `iceberg_type = 'VIEW'`. V0: throws `InvalidConfigurationException`. |

### Directory Layout
```
src/
├── include/catalog/
│   ├── iceberg_catalog_backend.hpp          # Abstract backend interface
│   ├── iceberg_metadata_committer.hpp       # Requirement validation, update application, JSON metadata writer
│   ├── iceberg_namespace_utils.hpp          # Backend-neutral ParseSchemaName / separator validation
│   ├── rest/                                # Existing REST catalog + RestCatalogBackend wrapper
│   └── jdbc/
│       ├── jdbc_catalog_backend.hpp         # JdbcCatalogBackend implementation
│       ├── jdbc_connection.hpp              # Internal DuckDB attached DB & thread-safe query runner
│       ├── jdbc_schema.hpp                  # V0/V1 DDL, schema detection, row mapping
│       └── jdbc_sql_dialect.hpp             # Dialect SQL helpers (DuckDB, SQLite, Postgres, MySQL)
└── catalog/
    ├── CMakeLists.txt
    ├── iceberg_metadata_committer.cpp
    ├── iceberg_namespace_utils.cpp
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

### Secrets Support for JDBC Credentials
To keep PostgreSQL and MySQL passwords out of plain-text `ATTACH` statements and query history, extend the `iceberg` secret type (`src/iceberg_extension.cpp:229-237`) with optional JDBC parameters (or a `jdbc` secret provider):
- Supported secret keys for JDBC: `URI` (connection string including credentials), `WAREHOUSE`, and optional `CATALOG_TYPE` (`'jdbc'`).
- When `SECRET '<name>'` is passed on `ATTACH (... CATALOG_TYPE 'jdbc')`, `IcebergAttach::Attach` resolves `URI` and `WAREHOUSE` from the secret if not explicitly overridden on the `ATTACH` statement.
- For `postgres:` and `mysql:` backing databases, users may also reference native DuckDB `POSTGRES` / `MYSQL` secrets (propagated or attached using DuckDB's secret manager) so credentials remain managed through DuckDB's standard secret store.

### Option Rules
- **`CATALOG_TYPE`**: `'rest'` (default, preserves 100% backward compatibility) or `'jdbc'`.
- **Attach path (`<catalog_name>`) & `WAREHOUSE` handling**:
  - In `src/iceberg_attach.cpp:397-402`, make the `WAREHOUSE` option rejection and `info.path` → `warehouse` assignment conditional on `CATALOG_TYPE`:
    - For `CATALOG_TYPE 'rest'`: `info.path` continues to specify the warehouse, and passing a `WAREHOUSE` option throws: `"Specify the Iceberg warehouse as the ATTACH path, not a WAREHOUSE option, when using CATALOG_TYPE 'rest'"`.
    - For `CATALOG_TYPE 'jdbc'`: `info.path` specifies `<catalog_name>` (stored in `iceberg_tables.catalog_name` and `iceberg_namespace_properties.catalog_name`; if empty, defaults to the attached database alias `name`). `WAREHOUSE` is required (from `ATTACH` or `SECRET`) and specifies the root storage location for table and view files (e.g., `/tmp/wh`, `file:///tmp/wh`, `s3://bucket/wh`, `gs://bucket/wh`, `az://...`).
- **`URI`**: Required for `CATALOG_TYPE 'jdbc'` (from `ATTACH` or `SECRET`). Supported prefixes:
  - `duckdb:<path>` (including `duckdb::memory:`) → native DuckDB storage
  - `sqlite:<path>` or `jdbc:sqlite:<path>` → DuckDB `sqlite` extension (`TYPE SQLITE`)
  - `postgres:<connstr>`, `postgresql:<connstr>`, or `jdbc:postgresql://<connstr>` → DuckDB `postgres` extension (`TYPE POSTGRES`)
  - `mysql:<connstr>` or `jdbc:mysql://<connstr>` → DuckDB `mysql` extension (`TYPE MYSQL`)
- **`SCHEMA_VERSION`**: `'auto'` (default), `'v0'`, or `'v1'`.
- **`INIT_CATALOG_TABLES`**: Boolean, default `true`. Ignored/disabled when `READ_ONLY` is specified on `ATTACH`.
- **`NAMESPACE_SEPARATOR`**: Default `'.'` for JDBC (matching Apache Iceberg `JdbcUtil`).
  - **Separator ambiguity rule**: Because multi-level namespaces are joined with `NAMESPACE_SEPARATOR` in `iceberg_tables.table_namespace` and `iceberg_namespace_properties.namespace`, creating or referencing a namespace whose individual level contains the configured `NAMESPACE_SEPARATOR` (e.g., a single-level namespace `"a.b"` when separator is `'.'`) is rejected with an actionable `InvalidInputException` explaining that namespace levels cannot contain the configured `NAMESPACE_SEPARATOR`.

### Complete Existing Attach Options Matrix for JDBC
Every option currently defined in `IcebergAttachOptions` (`src/include/iceberg_attach.hpp`) and `OPTIONS[]` (`src/iceberg_attach_options.cpp`) has an explicit JDBC behavior:

| Option | JDBC Default | Handling | Notes |
|---|---|---|---|
| `uri` (alias `endpoint`) | *(required)* | Accepted | Backing SQL database URI (`duckdb:`, `sqlite:`, `postgres:`, `mysql:`). |
| `warehouse` | *(required)* | Accepted | Root storage location for metadata and data files. |
| `secret` | *(unset)* | Accepted | Optional `iceberg` secret supplying `uri` / `warehouse`. |
| `namespace_separator` | `'.'` | Accepted | Overrides default `'\x1f'` used by REST; matches Apache Iceberg `JdbcUtil`. |
| `support_nested_namespaces` | `true` | Accepted | JDBC supports nested namespaces natively via prefix matching. |
| `stage_create_tables` | `true` | Accepted | Controls staged vs eager `CREATE TABLE` metadata persistence. |
| `disable_multi_table_commit` | `false` | Accepted | When `false`, `CommitMultiTable` runs in a single SQL transaction. |
| `remove_files_on_delete` | `true` | Accepted | Controls cleanup of newly written files on abort/retry, expired snapshots, and purge. |
| `purge_requested` | `false` | Accepted | Explicitly defaults to `false` (matching Java `JdbcCatalog.dropTable(id)` and REST spec) so dropping a table in a shared Spark warehouse does not delete data unless requested. |
| `default_table_location_from_namespace` | `true` | Accepted | Uses namespace `location` property when present; falls back to `<warehouse>/<ns>/<table_name>`. |
| `table_resolution` | `lazy` | Accepted | `lazy` or `eager`. |
| `default_schema` | *(unset)* | Accepted | Optional default schema name. |
| `default_schema_policy` | `error` | Accepted | `error`, `create`, or `unenforced`. |
| `identifier_case` | `preserve_case` | Accepted | `preserve_case` or `lowercase`. |
| `max_table_staleness` | *(unset)* | Accepted | Controls TTL caching in `catalog.table_request_cache`. |
| `default_region` | *(unset)* | Accepted | Optional fallback region for storage access if needed. |
| `skip_create_table_metadata_updates` | `false` | Ignored | Always `false` for JDBC (no REST server-side create quirk). |
| `use_metadata_location` | `true` | Ignored | JDBC always loads metadata from `metadata_location`. |
| `authorization_type`, `oauth2_*`, `client_id`, `client_secret`, `token`, `refresh_token`, `expires_in`, `sigv4_*`, `credential`, `rest.sigv4-enabled` | — | Rejected | Throws `InvalidConfigurationException` (REST-only). |
| `endpoint_type`, `access_delegation_mode`, `prefix`, `encode_entire_prefix`, `extra_http_headers`, `header.*` | — | Rejected | Throws `InvalidConfigurationException` (REST-only). |

### Backing SQL Connection Lifecycle, Commit-Time Safety & Isolation
Because `IcebergTransaction::Commit` executes inside `IcebergTransactionManager::CommitTransaction` while DuckDB's outer `MetaTransaction::Commit` is in progress, running SQL against the backing metadata database requires explicit isolation guarantees:

1. **Private `DatabaseInstance` (resolving commit-time safety, user visibility, and self-attach)**:
   - `JdbcConnection` owns a **private `DuckDB` / `DatabaseInstance`** (in-memory root) and attaches the backing database (`duckdb`, `sqlite`, `postgres`, or `mysql`) inside that private instance rather than into the user's `DatabaseInstance`.
   - **Commit-time safety**: Because the backing SQL transaction runs in an independent `DatabaseInstance`, starting and committing `BEGIN … UPDATE … COMMIT` during `IcebergTransactionManager::CommitTransaction` cannot deadlock on the user `DatabaseInstance`'s commit/database locks or recursively re-enter `IcebergTransaction`.
   - **User visibility**: The internal attached database never appears in the user's `duckdb_databases()`, `SHOW ALL TABLES`, or `information_schema`, and users cannot `DETACH` or run arbitrary SQL against it.
   - **Self-attach safety**: For `duckdb:<path>` URIs, `JdbcConnection` resolves the canonical path and checks whether the user's `DatabaseInstance` already has that same file attached (read-write). If so, `ATTACH` rejects it with an actionable `InvalidConfigurationException` rather than deadlocking on DuckDB's single-writer file lock.
   - **Extension & secret propagation**: If the backing URI requires a scanner extension (`sqlite`, `postgres`, `mysql`), `JdbcConnection` loads it into the private `DatabaseInstance` (propagating `extension_directory` / autoload settings from the parent `DBConfig`, and raising an actionable `InvalidConfigurationException` such as `"JDBC catalog URI requires the 'sqlite' extension. Run INSTALL sqlite; LOAD sqlite;"` if unavailable). Relevant `POSTGRES`/`MYSQL` secrets from the parent `SecretManager` are copied/scoped as needed when connecting to remote servers.
2. **Storage credentials for `WAREHOUSE`**:
   - Reading and writing Iceberg files in `WAREHOUSE` (Local, S3, GCS, Azure) runs on the user's `ClientContext` and `FileSystem`, so DuckDB's standard `CREATE SECRET` mechanism works unchanged with no REST credential vending.
3. **Parameterized queries & cleanup**:
   - `JdbcConnection` executes all metadata SQL with parameterized prepared statements through a mutex-guarded `Connection` on the private instance.
   - On `DETACH` / `JdbcCatalogBackend` destruction, the private `DatabaseInstance` is cleanly torn down, detaching and closing the backing database.

#### Mandatory Pre-Phase 4 Prototype Gate
Before starting Phase 4 (JDBC writes, §7), a small C++ prototype test must verify all of the following for each supported scanner extension (`duckdb`, `sqlite`, `postgres`, `mysql`):
1. **Private `DatabaseInstance` extension loading**: Confirm that loading `sqlite`, `postgres`, and `mysql` inside a private `DatabaseInstance` works cleanly alongside the parent instance and propagates extension search paths.
2. **Affected row counts**: Confirm that `UPDATE` and `DELETE` via `Connection::Query` / prepared statements report an exact affected row count in `QueryResult` across `duckdb`, `sqlite`, `postgres`, and `mysql`.
3. **Explicit transactions**: Confirm that explicit `BEGIN` / `COMMIT` / `ROLLBACK` work reliably on the private connection for all four backends.
4. **Unique-constraint violation errors**: Confirm that duplicate-key `INSERT` (used by staged-create conflict detection) surfaces a distinguishable error or SQLSTATE across all four backends.
5. **SQLite busy timeout**: Confirm whether DuckDB's `sqlite` extension exposes a `busy_timeout` setting; if not, rely on retry with exponential backoff only and document the concurrent multi-process limitation.

If any scanner extension fails (2), (3), or (4), document the exact fallback or mark that backing dialect read-only until the scanner extension supports it.

---

## 4. Iceberg JDBC Schema (V0/V1), Namespace Semantics, `IcebergMetadataCommitter` & CAS Commits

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

### Implicit Namespaces & Nested-Namespace Listing
Matching Apache Iceberg `JdbcCatalog` and PyIceberg `SqlCatalog`:
- **Implicit namespaces**: A namespace is treated as existing if it appears in **either** `iceberg_namespace_properties.namespace` **or** `iceberg_tables.table_namespace` for the active `catalog_name`. Both `SchemaExists` and `ListSchemas` union both tables (`SELECT DISTINCT namespace FROM iceberg_namespace_properties WHERE catalog_name = $1 UNION SELECT DISTINCT table_namespace FROM iceberg_tables WHERE catalog_name = $1`).
- **Nested-namespace listing**: `SupportsNestedNamespaces()` returns `true` for JDBC (when `SUPPORT_NESTED_NAMESPACES` is enabled, default `true`). Listing child namespaces under `parent` matches rows with `LIKE <escaped_parent><sep>% ESCAPE '\'`, where `\`, `%`, and `_` in the joined parent namespace name are escaped so literal underscores or percent signs in namespace names cannot match unintended namespaces. Results are deduplicated and split on `NAMESPACE_SEPARATOR` into `IRCAPISchema::items`.

### Schema Version Detection (`SCHEMA_VERSION 'auto'`)
On attach:
1. Probe whether `iceberg_tables` exists in the backing database via `JdbcSqlDialect::TableExistsQuery`.
2. If it does not exist:
   - If `READ_ONLY` or `INIT_CATALOG_TABLES = false`, throw `InvalidConfigurationException`.
   - Otherwise, create `iceberg_tables` (V1, or V0 if explicitly requested via `SCHEMA_VERSION 'v0'`) and `iceberg_namespace_properties`.
3. If `iceberg_tables` exists:
   - Inspect its columns for `iceberg_type` using `JdbcSqlDialect::HasIcebergTypeColumnQuery` (`information_schema.columns` for Postgres/MySQL; `pragma_table_info('iceberg_tables')` for SQLite/DuckDB). Present → `V1`; absent → `V0`.
   - If the user explicitly passed `SCHEMA_VERSION 'v1'` against a V0 table, throw `InvalidConfigurationException` rather than silently altering an external database.

### `IcebergMetadataCommitter` Specification
Because there is no REST server to apply metadata mutations and `src/core/metadata/iceberg_table_metadata.cpp` only parses metadata today, `IcebergMetadataCommitter` is a standalone, backend-agnostic component responsible for validating requirements, applying updates, and writing spec-compliant Iceberg `TableMetadata` and `ViewMetadata` JSON files.

#### 1. Round-Trip Fidelity
Generated `rest_api_objects::TableMetadata::ToJSON()` and `ViewMetadata::ToJSON()` only emit modeled fields and would drop unknown top-level keys written by Spark, PyIceberg, or future Iceberg versions. To guarantee zero field loss across read → apply → write:
- `IcebergMetadataCommitter` parses the existing metadata file into **both** the raw `JSONDocument` and the typed `rest_api_objects::TableMetadata` (or `ViewMetadata`).
- When writing the new metadata JSON, the committer starts from the serialized updated typed object and copies through any unrecognized top-level keys from the original `JSONDocument` that are not owned by `TableMetadata` / `ViewMetadata`, while preserving all modeled fields including `statistics`, `partition-statistics`, `encryption-keys`, and v3 fields such as `next-row-id`.
- Any table with `format-version > MAX_ICEBERG_FORMAT_VERSION` or non-empty `encryption-keys` / `encryption.key-id` fails immediately with `NotImplementedException` (matching `IcebergTableMetadata::FromTableMetadata` at `src/core/metadata/iceberg_table_metadata.cpp:485-495`) rather than risking corruption.

#### 2. Supported Update Matrix
Every `TableUpdate` (`src/include/rest_catalog/objects/table_update.hpp`) and `ViewUpdate` (`src/include/rest_catalog/objects/view_update.hpp`) has an explicit status. **Any unsupported update type throws `NotImplementedException` and is never silently ignored.**

**`TableUpdate` types (23 total):**

| `TableUpdate` action | Supported | Semantics / Notes |
|---|---|---|
| `assign-uuid` | Yes | Sets `table-uuid` (used on table creation / registration). |
| `upgrade-format-version` | Yes | Monotonic upgrade up to `MAX_ICEBERG_FORMAT_VERSION`; rejects downgrades and unsupported versions. |
| `add-schema` | Yes | Appends schema to `schemas`; advances `last-column-id` to max field ID across all nested fields; tracks last-added schema ID. |
| `set-current-schema` | Yes | Resolves `-1` to last-added schema ID; validates target exists in `schemas`; updates `current-schema-id`. |
| `add-spec` (`add_partition_spec_update`) | Yes | Appends spec to `partition-specs`; advances `last-partition-id`; tracks last-added spec ID. |
| `set-default-spec` | Yes | Resolves `-1` to last-added spec ID; validates target exists; updates `default-spec-id`. |
| `add-sort-order` | Yes | Appends sort order to `sort-orders`; tracks last-added sort order ID. |
| `set-default-sort-order` | Yes | Resolves `-1` to last-added sort order ID; validates target exists; updates `default-sort-order-id`. |
| `add-snapshot` | Yes | Appends snapshot to `snapshots`; advances `last-sequence-number` to `max(last-sequence-number, snapshot.sequence-number)` (v2+). |
| `set-snapshot-ref` | Yes | Upserts named ref in `refs`; when ref name is `"main"`, updates `current-snapshot-id` and appends `{timestamp-ms, snapshot-id}` to `snapshot-log`. |
| `remove-snapshots` | Yes | Removes matching snapshot IDs from `snapshots` and trims orphaned entries from `snapshot-log`. |
| `remove-snapshot-ref` | Yes | Removes ref from `refs`; if `"main"`, clears `current-snapshot-id`. |
| `set-location` | Yes | Updates `location`. |
| `set-properties` | Yes | Upserts key/value pairs into `properties`. |
| `remove-properties` | Yes | Removes listed keys from `properties`. |
| `remove-schemas` | Yes | Removes listed schema IDs (rejects removing `current-schema-id`). |
| `remove-partition-specs` | Yes | Removes listed spec IDs (rejects removing `default-spec-id`). |
| `set-statistics` | Yes | Upserts `StatisticsFile` entry for `snapshot-id` in `statistics`. |
| `remove-statistics` | Yes | Removes `StatisticsFile` entry for `snapshot-id` from `statistics`. |
| `set-partition-statistics` | Yes | Upserts `PartitionStatisticsFile` entry for `snapshot-id` in `partition-statistics`. |
| `remove-partition-statistics` | Yes | Removes `PartitionStatisticsFile` entry for `snapshot-id` from `partition-statistics`. |
| `add-encryption-key` | No | Throws `NotImplementedException` (table encryption not supported). |
| `remove-encryption-key` | No | Throws `NotImplementedException` (table encryption not supported). |

**`ViewUpdate` types (8 total):**

| `ViewUpdate` action | Supported | Semantics / Notes |
|---|---|---|
| `assign-uuid` | Yes | Sets `view-uuid`. |
| `upgrade-format-version` | Yes | Supports v1; rejects downgrades or unsupported versions. |
| `add-schema` | Yes | Appends schema to `schemas`; tracks last-added schema ID. |
| `set-location` | Yes | Updates `location`. |
| `set-properties` | Yes | Upserts key/value pairs into `properties`. |
| `remove-properties` | Yes | Removes listed keys from `properties`. |
| `add-view-version` | Yes | Appends version to `versions` (resolving `schema-id = -1` to last-added schema ID); tracks last-added version ID. |
| `set-current-view-version` | Yes | Resolves `-1` to last-added version ID; updates `current-version-id` and appends to `version-log`. |

#### 3. Metadata Semantics Rules
- **`snapshot-log` maintenance**: Whenever `set-snapshot-ref` updates `"main"`, append `{timestamp-ms: last-updated-ms, snapshot-id}` to `snapshot-log` and update `current-snapshot-id`.
- **`last-sequence-number`**: Initialized to `0` on v2+ table creation; monotonically advanced whenever `add-snapshot` adds a snapshot with a higher `sequence-number`.
- **`-1` / last-added placeholder resolution**: `set-current-schema`, `set-default-spec`, `set-default-sort-order`, `add-view-version` (`schema-id`), and `set-current-view-version` resolve `-1` to the ID assigned by the preceding `add-*` update in the same commit; throw `InvalidInputException` if `-1` is used with no prior `add-*` update.
- **`last-column-id` and `last-partition-id`**: `add-schema` walks all fields recursively (including struct/list/map children) to advance `last-column-id = max(last-column-id, max_field_id)`. `add-spec` advances `last-partition-id = max(last-partition-id, max_partition_field_id)` (starting at `999` if unset so the first partition field gets `1000`).
- **UUID assignment**: On table/view creation, generate a random UUIDv4 for `table-uuid` / `view-uuid` unless provided by an `assign-uuid` update.
- **`format-version` upgrades**: Only upgrades (`new_version >= current_version` and `new_version <= MAX_ICEBERG_FORMAT_VERSION`) are allowed; upgrading from v1→v2 initializes `last-sequence-number = 0`, and v2→v3 initializes `next-row-id = 0` if unset.
- **`metadata-log` pruning & deletion**: Before writing the new metadata file, append `{timestamp-ms: prev.last-updated-ms, metadata-file: prev_metadata_location}` to `metadata-log`. Retain at most `write.metadata.previous-versions-max` entries (default `100`, matching Iceberg Java/PyIceberg). If `write.metadata.delete-after-commit.enabled` is `'true'` (default `false`) and `catalog.attach_options.remove_files_on_delete` is `true`, record the pruned metadata file paths and best-effort delete them **only after** the SQL CAS `COMMIT` succeeds.

#### 4. Metadata Compression
- Honour `write.metadata.compression-codec` from table properties (case-insensitive; `"none"` default; `"gzip"` supported; any other value throws `InvalidConfigurationException`).
- Reading already handles gzip (`src/core/metadata/iceberg_table_metadata.cpp:467`).
- When `write.metadata.compression-codec = gzip`, write the gzip-compressed JSON bytes to `<table_location>/metadata/<version_padded>-<uuid>.gz.metadata.json`; otherwise write plain JSON to `<table_location>/metadata/<version_padded>-<uuid>.metadata.json`.

### Atomic CAS Commit Flow
1. **Read current state**: Fetch `metadata_location` from `iceberg_tables` and read/parse the current `TableMetadata` (or `ViewMetadata`) JSON via `FileSystem`.
2. **Check requirements**: Validate every `TableRequirement` (`assert-create`, `assert-table-uuid`, `assert-ref-snapshot-id`, `assert-current-schema-id`, `assert-last-assigned-field-id`, `assert-default-spec-id`, `assert-last-assigned-partition-id`, `assert-default-sort-order-id`) or `ViewRequirement` (`assert-view-uuid`). Any violation fails with a conflict/requirement error before writing any file.
3. **Apply updates**: Apply all `TableUpdate`s / `ViewUpdate`s in order via `IcebergMetadataCommitter`, advancing `last-updated-ms` and rotating `metadata-log`.
4. **Write metadata file**: Write to `<table_location>/metadata/<version_padded>-<uuid>[.gz].metadata.json` via DuckDB `FileSystem` (temp file + atomic rename on local filesystems; unique UUID-named put on object stores).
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
   Verify affected row count is `1`. If `0`, another writer committed concurrently: clean up the newly written orphan metadata file (safe because the CAS cleanly affected 0 rows) and return a `CommitResult` conflict (`HTTPStatusCode::Conflict_409` equivalent) so `IcebergTransaction`'s existing retry loop re-reads and retries. On any unexpected SQL/connection error during `UPDATE` or `COMMIT`, follow the `CommitStateUnknown` protocol in §5.

### Multi-Table Transactions (`CommitMultiTable`)
1. For each table in `CommitTransactionRequest`, read current metadata, check requirements, apply updates, and write its new `<v>-<uuid>[.gz].metadata.json`.
2. Execute all CAS `UPDATE`s (and `INSERT`s for staged creates) inside a single SQL `BEGIN` / `COMMIT` transaction on the backing DB.
3. If any statement affects 0 rows or raises a clean constraint violation, execute `ROLLBACK` on the SQL transaction, best-effort delete all newly written metadata files, and return Conflict. If `COMMIT` fails with an uncertain error (e.g., dropped connection or timeout), follow the `CommitStateUnknown` protocol in §5 and **do not** blindly delete files.

### SQL Dialect Layer (`JdbcSqlDialect`)
A small dialect helper encapsulates SQL differences across DuckDB, SQLite, PostgreSQL, and MySQL:
- Identifier quoting (`"..."` for DuckDB/SQLite/PostgreSQL; `` `...` `` for MySQL).
- Namespace property upsert (`INSERT ... ON CONFLICT (catalog_name, namespace, property_key) DO UPDATE SET property_value = excluded.property_value` for DuckDB/SQLite/PostgreSQL; `ON DUPLICATE KEY UPDATE property_value = VALUES(property_value)` for MySQL).
- Schema detection queries:
  - `TableExistsQuery("iceberg_tables")`
  - `HasIcebergTypeColumnQuery()`: `information_schema.columns` for Postgres and MySQL; `pragma_table_info('iceberg_tables')` for SQLite and DuckDB.
- `LIKE` pattern escaping for nested namespace prefix queries.
- Extracting affected row count from DuckDB's `QueryResult` after `UPDATE`/`DELETE`.

---

## 5. Error Handling, Concurrency & Edge Cases

- **Concurrency & Thread Safety**:
  - Within a DuckDB process, `JdbcConnection` owns a dedicated `Connection` on its private `DatabaseInstance` guarded by a `mutex`, so parallel `IcebergTablePrefetch` and scan-planning threads never race on the connection and SQL transactions (`BEGIN`/`COMMIT`/`ROLLBACK`) are strictly serialized.
  - For SQLite, configure `busy_timeout` if exposed by DuckDB's `sqlite` extension (verified in the pre-Phase 4 prototype gate, §3); otherwise rely on short exponential backoff retries on transient `SQLITE_BUSY` / lock errors and document the multi-process concurrency limitation.
- **Orphan Metadata Cleanup & Commit-State-Unknown Handling**:
  - Clean failures (requirement check failed before write, CAS `UPDATE` returned `0` affected rows, or SQL `ROLLBACK` succeeded cleanly) safely best-effort delete newly written metadata JSON files without masking the original error.
  - **Uncertain commit errors** (matching Apache Iceberg Java's `CommitStateUnknownException`): If the backing SQL `UPDATE` or `COMMIT` fails with an error other than a clean 0-row CAS miss or clean rollback (e.g., dropped network connection, Postgres statement timeout, I/O error):
    1. Attempt to re-read `metadata_location` from `iceberg_tables` (for each affected table in multi-table commits).
    2. If `metadata_location` equals the **new** metadata location (all tables for multi-table commits), the commit succeeded — return success (and run post-commit `delete-after-commit` cleanup if enabled).
    3. If `metadata_location` equals the **old** metadata location, the commit did not take effect — it is safe to best-effort delete the newly written metadata file(s) and return/raise the error.
    4. Otherwise (re-read failed or returned a different location), raise a commit-state-unknown `TransactionException` and **do not delete** any newly written metadata files, preventing table corruption.
- **Table Purge on `DROP TABLE`**:
  - When `PURGE_REQUESTED = false` (the JDBC default), `DropTable` only deletes the `iceberg_tables` row.
  - When `PURGE_REQUESTED = true` (and `remove_files_on_delete = true`), `DropTable` reuses the existing file-collection and deletion machinery (`PlanExpiredSnapshotFiles` in `src/maintenance/expire_snapshots_cleanup.cpp` and `RemoveFilesBestEffort` in `src/catalog/rest/transaction/iceberg_transaction.cpp`) to collect all files reachable across **all** snapshots of the table (data files, delete files, manifests, manifest lists, statistics files) plus all `metadata-log` entries and the current metadata JSON, and deletes them after the `iceberg_tables` row is deleted. As with Java `JdbcCatalog`, purge assumes table files are not shared with other tables (e.g., shallow clones); users with shared files should keep `PURGE_REQUESTED = false`.
- **Staged Table Creation (`CREATE TABLE` / `CTAS`)**:
  - Initial `TableMetadata` is staged in memory during the transaction and persisted (`00000-<uuid>[.gz].metadata.json` + `INSERT INTO iceberg_tables`) at commit time, preventing orphaned entries if `CTAS` fails mid-execution.
- **Table Location Resolution**:
  - Uses explicit `LOCATION` if provided; otherwise `<namespace.location>/<table_name>` if the namespace has a `location` property in `iceberg_namespace_properties` and `default_table_location_from_namespace` is enabled; otherwise `<warehouse>/<ns_path>/<table_name>`.
- **V0 View Operations**:
  - On a V0 schema (no `iceberg_type` column), `CreateView` / `DropView` throw `InvalidConfigurationException` explaining that views require JDBC schema V1, `LoadView` returns not-found, and `ListViews` returns an empty list.
- **Metadata Cache Validation & Eviction**:
  - `LoadTable` takes `optional_ptr<const LoadTableCachePublication> publication = nullptr` (matching `IRCAPI::GetTable`).
  - `JdbcCatalogBackend::LoadTable` stores `metadata_location` in `IcebergLoadTableResult::etag` (serving as the opaque cache validator). If `publication` is non-null and `publication->etag` matches the current `iceberg_tables.metadata_location`, `LoadTable` returns `HTTPStatusCode::NotModified_304` with `publication->cached_result`, skipping file I/O and JSON parsing.
  - Existing shared cache evictions on rename (`catalog.table_request_cache.EvictIfCurrent` at `iceberg_transaction.cpp:758-759`) and drop (`iceberg_transaction.cpp:847`) continue to execute unchanged for JDBC.
- **Drop Namespace Safety**:
  - `DropSchema` checks that no tables, views, or child namespaces exist under the target namespace (checking both `iceberg_tables` and `iceberg_namespace_properties` with escaped prefix matching) before deleting from `iceberg_namespace_properties` inside a SQL transaction.

---

## 6. Testing Strategy & CI Integration

### 6.1 Local `catalog_agnostic` Suite without Docker (`test/configs/jdbc.json`)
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
- Every entry added to `skip_tests` during implementation must include a **concrete reason** (per `AGENTS.md` "Test configs"), limited strictly to REST-only behavior (OAuth2, SigV4, vended credentials, HTTP retry/header assertions).
- Add `make test_jdbc_reldebug` (and `test_jdbc_debug`) targets mirroring `make test_mock_native_reldebug`, and validate all configs with `jq empty test/configs/*.json`.
- Update `AGENTS.md` so the description of `catalog_agnostic/` and the supported catalog markers list include `jdbc` alongside `mock` / `mock_native`.

### 6.2 Dedicated JDBC SQL Tests (`test/sql/local/jdbc_catalog/`)
- Auto-init (V1) vs pre-existing V0 schema detection and view-rejection error.
- Multi-level namespaces, implicit namespaces, namespace separator rejection (S2), `LIKE` wildcard characters (`_`, `%`) in namespace names, namespace properties (`exists` sentinel, custom `location`), `ALTER` / `DROP SCHEMA` non-empty checks.
- Full DDL/DML/Views/Time-travel/Multi-table commit + rollback, `PURGE_REQUESTED` default (`false`) vs `true`.
- `READ_ONLY` attach, `INIT_CATALOG_TABLES false`, `SECRET`-based `URI`/`WAREHOUSE`, invalid URI / missing `WAREHOUSE` / conflicting REST options error handling, self-attach rejection, `DETACH` cleanup.
- SQLite backend tests (`sqlite:` and `jdbc:sqlite:` URI normalization) guarded when the `sqlite` extension is available.

### 6.3 Cross-Engine Python Interop Tests (`test/python/jdbc/`)
- **PyIceberg `SqlCatalog`** (SQLite file on disk, zero Docker):
  - PyIceberg creates namespaces/tables/views and writes data → DuckDB reads, time-travels, and mutates (`INSERT`/`UPDATE`/`DELETE`/`MERGE`) → PyIceberg reads back and validates results.
  - DuckDB initializes catalog, creates namespaces/tables/views, and writes data → PyIceberg reads back cleanly.
- **PySpark `JdbcCatalog`** (marked `@pytest.mark.requires_spark`, using SQLite JDBC driver in `.venv-spark4`):
  - Round-trip verification between Spark `org.apache.iceberg.jdbc.JdbcCatalog` and DuckDB on both V0 and V1 schemas.
  - **Implicit namespace test**: Spark creates a table in a namespace with no `iceberg_namespace_properties` row; DuckDB lists and queries that namespace.
  - **Format-version 3 round-trip test**: Spark creates a v3 table → DuckDB reads and mutates it → Spark reads back and validates results (including `next-row-id` preservation).

### 6.4 C++ API Unit Tests
Add a C++ test target (alongside `unittest_iceberg_native` / `unittest_iceberg_cache`) covering:
- **`IcebergMetadataCommitter`**:
  - Every `TableRequirement` / `ViewRequirement` check.
  - Every supported `TableUpdate` / `ViewUpdate` application, and `NotImplementedException` on unsupported update types (`add-encryption-key`, `remove-encryption-key`).
  - Semantics rules: `snapshot-log` updates, `last-sequence-number`, `-1` placeholder resolution, `last-column-id` / `last-partition-id`, `format-version` upgrades, `metadata-log` pruning, `write.metadata.delete-after-commit.enabled`, and `write.metadata.compression-codec=gzip`.
  - **Round-trip fixtures written by Spark and PyIceberg**: verify that unknown top-level keys, `statistics`, `partition-statistics`, and v3 fields (`next-row-id`) survive read → apply → write with zero field loss.
- **CAS & Commit-State-Unknown**:
  - Simulated concurrent CAS conflict detection, retry, and clean orphan metadata JSON cleanup.
  - Simulated uncertain commit errors verifying all three outcomes: re-read matches new (succeeds), re-read matches old (cleans up), re-read fails/mismatches (raises commit-state-unknown and preserves files).

---

## 7. Implementation Phasing

Phases 1 and 2 carry most of the architectural risk and can merge independently without any JDBC code.

1. **Phase 1 — Backend extraction (behavior-neutral for REST)**:
   - Introduce `IcebergCatalogBackend` and `RestCatalogBackend` wrapping existing `IRCAPI`.
   - Move `ParseSchemaName` to `IcebergNamespaceUtils`.
   - Route every `IRCAPI` call site from §2 through `IcebergCatalogBackend`.
   - Move JSON serialization (`RESTObjectToJSONString` / `ConstructTableUpdateJSON`) into `RestCatalogBackend` and refactor `DoViewCreates` to build `rest_api_objects::CreateViewRequest`.
   - Replace `supported_urls` checks outside `RestCatalogBackend` with `backend.Supports*()` methods, and make `IcebergTransaction` error messages catalog-neutral.
   - **Gate**: Existing `mock_native` and REST catalog suites pass unchanged.
2. **Phase 2 — `IcebergMetadataCommitter`**:
   - Implement the standalone `IcebergMetadataCommitter` per §4 (requirements, supported update matrix, round-trip preservation, metadata-log rotation, gzip compression).
   - Add C++ unit tests (§6.4) with Spark and PyIceberg round-trip fixtures.
   - **Gate**: All C++ committer unit tests pass; no JDBC code involved yet.
3. **Phase 3 — Read-only JDBC backend & Pre-Phase 4 prototype**:
   - Implement URI parsing, `JdbcConnection` (private `DatabaseInstance`), `JdbcSqlDialect`, V0/V1 schema detection, implicit + nested namespace listing, `LoadTable` with `metadata_location` cache validation, `SECRET` resolution, and `READ_ONLY` attach.
   - Run the mandatory pre-Phase 4 prototype checks (§3) across `duckdb`, `sqlite`, `postgres`, and `mysql`.
   - **Gate**: Read tables created by PyIceberg `SqlCatalog`; pre-Phase 4 prototype findings recorded.
4. **Phase 4 — JDBC writes & `catalog_agnostic` suite**:
   - Implement single-table CAS commits, staged create, `DropTable` (with `purge_requested` reuse of existing cleanup helpers), `RenameTable`, namespace DDL, and `CommitStateUnknown` handling.
   - Enable `test/configs/jdbc.json` (with concrete skip reasons), `make test_jdbc_*` targets, dedicated SQL tests (§6.2), and `AGENTS.md` updates.
   - **Gate**: `make test_jdbc_reldebug` and `test/sql/local/jdbc_catalog/` pass.
5. **Phase 5 — Views, multi-table commits & Spark/PyIceberg interop**:
   - Implement V1 view operations (`ListViews`, `LoadView`, `CreateView`, `DropView`) and V0 view rejection.
   - Implement `CommitMultiTable` in a single SQL transaction.
   - Add PyIceberg and PySpark interop tests (§6.3), including V0/V1 schemas, implicit namespaces, and v3 round-trip.
   - **Gate**: Full JDBC SQL suite, C++ unit tests, and Python interop suite pass.
