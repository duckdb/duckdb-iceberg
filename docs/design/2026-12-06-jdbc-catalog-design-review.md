# Review: DuckDB-Iceberg JDBC Catalog Design

**Date:** 2026-12-06  
**Branch:** `feat/jdbc-catalog`  
**Reviews:** [`2026-12-06-jdbc-catalog-design.md`](2026-12-06-jdbc-catalog-design.md)  
**Status:** Resolved (all findings applied to the design)

## 1. Summary & How to Use This Document

The overall direction of the design is sound. It puts persistence behind an `IcebergCatalogBackend` interface, reuses the `rest_api_objects` domain types, and uses an optimistic compare-and-swap (CAS) on `iceberg_tables.metadata_location`. That matches Apache Iceberg `JdbcCatalog` and PyIceberg `SqlCatalog`.

The design underestimates two things:
1. **How much REST-specific logic** sits outside the files it names.
2. **The size of the client-side `IcebergMetadataCommitter`**, which needs a metadata writer that the codebase does not have today.

Every finding below was checked against the code on `feat/jdbc-catalog` at commit `ee1a153a3`. Each finding has:
- **Evidence**: file and line references to verify before acting.
- **Required change**: the edit to make to the design document, or the decision to record in it.
- **Done when**: the acceptance condition for closing the finding.

Severity levels:
- **Blocking**: resolve in the design before implementation starts.
- **Significant**: resolve in the design before the affected phase is implemented.
- **Minor**: clarify or fix during implementation.

An agent acting on this review should update `2026-12-06-jdbc-catalog-design.md` in place. It should mark each finding resolved in §6 (Tracking) with a short note and, where relevant, the section of the design that now covers it. Do not change the code under `duckdb/` or `extension-ci-tools/`.

---

## 2. Blocking Findings

### B1. The backend interface misses several `IRCAPI` call sites

**Evidence:** `grep -rn "IRCAPI::" src` shows callers that the design does not list:

| Call site | `IRCAPI` method(s) |
|---|---|
| `src/catalog/rest/storage/iceberg_table_secret_provider.cpp:181` | `GetTableCredentials` |
| `src/maintenance/remove_orphan_files_operator.cpp:326,404` | `VerifySchemaExistence`, `GetTable` |
| `src/maintenance/expire_snapshots_operator.cpp:27` | `ParseSchemaName` |
| `src/catalog/rest/transaction/iceberg_transaction.cpp:495` | `GetNamespace` |
| `src/iceberg_attach.cpp:493` | `GetCatalogConfig` |
| `src/iceberg_attach.cpp:538,547,560`, `src/catalog/rest/iceberg_catalog.cpp:209,249` | `VerifySchemaExistence`, `CommitNamespaceCreate` |
| `src/catalog/rest/catalog_entry/table/iceberg_table.cpp` | `VerifyTableExistence` and others |

`VerifySchemaExistence` (9 call sites) and `VerifyTableExistence` are not in the interface at all.

**Required change:** Add a table to design §2 that maps **every** `IRCAPI` static method (see `src/include/catalog/rest/api/catalog_api.hpp:159-211`) to one of:
- a backend method, or
- a REST-only path, together with how the JDBC backend bypasses it.

For example, `GetTableCredentials` could return "no vended credentials" so the code falls back to DuckDB secrets, and `GetCatalogConfig` would not apply to JDBC. Pure helpers such as `ParseSchemaName` should move out of `IRCAPI` into a backend-neutral utility.

**Done when:** every `IRCAPI::` reference in `src/` outside `src/catalog/rest/api/` is accounted for in the design.

### B2. The interface takes typed requests, but the current code passes JSON strings

**Evidence:** `IcebergTransaction` serializes requests before calling `IRCAPI`:
- `RESTObjectToJSONString` / `ConstructTableUpdateJSON` at `src/catalog/rest/transaction/iceberg_transaction.cpp:109-116, 753, 781, 819, 865, 893`.
- Views are built with a hand-written `JSONWriter` and passed as `json_body` to `IRCAPI::CommitNewView` (`iceberg_transaction.cpp:~980-1022`).

The proposed interface takes `rest_api_objects::CommitTableRequest`, `CommitTransactionRequest` and `CreateViewRequest`.

**Required change:** State that serialization moves into `RestCatalogBackend`, so callers hand typed objects to the backend. List the refactor as an explicit implementation step, including replacing the hand-built view JSON with `rest_api_objects::CreateViewRequest`.

**Done when:** the design names the serialization boundary and the view-body refactor.

### B3. The `IcebergMetadataCommitter` scope is underspecified

**Evidence:**
- No code writes table metadata JSON today. `src/core/metadata/iceberg_table_metadata.cpp` only parses it into `IcebergTableMetadata` (around lines 460-600). The `grep` for a metadata writer finds nothing.
- `rest_api_objects::TableMetadata` and `ViewMetadata` have `ToJSON` (`src/include/rest_catalog/objects/table_metadata.hpp:42`, `view_metadata.hpp:34`). It has not been verified that a parse-then-write round trip keeps fields the generated objects don't model.
- `src/include/rest_catalog/objects/` defines about 25 update types, including:
  - `upgrade_format_version_update`
  - `remove_snapshots_update`
  - `remove_schemas_update`
  - `remove_partition_specs_update`
  - `set_statistics_update` / `remove_statistics_update`
  - `set_partition_statistics_update` / `remove_partition_statistics_update`
  - `add_encryption_key_update` / `remove_encryption_key_update`
  - `set_location_update`
  - `add_view_version_update` / `set_current_view_version_update`

**Required change:** Add an "`IcebergMetadataCommitter` specification" subsection to design §4 covering:
1. **Round-trip fidelity:** metadata written by Spark or PyIceberg must survive read → apply → write with no field loss. That includes unknown top-level keys, `statistics`, `partition-statistics`, `encryption-keys`, and v3 fields such as `next-row-id`. If the generated objects drop unknown keys, specify a mechanism that keeps them, or say that the committer fails on unrecognized fields.
2. **Supported update matrix:** for each `TableUpdate` / `ViewUpdate` type, state whether it is supported. An unsupported type must fail with a clear error and must never be silently ignored.
3. **Semantics rules:**
   - `snapshot-log` maintenance when `set-snapshot-ref` targets `main`.
   - Advancing `last-sequence-number`.
   - Resolving `-1` / "last-added" placeholders for schema, spec and sort-order IDs.
   - Advancing `last-column-id` and `last-partition-id`.
   - Assigning `table-uuid` on create.
   - `format-version` upgrade rules.
   - Pruning `metadata-log` according to `write.metadata.previous-versions-max`, plus `write.metadata.delete-after-commit.enabled`.
4. **Compression:** whether `write.metadata.compression-codec=gzip` is honoured on write. Reading already handles it (`iceberg_table_metadata.cpp:467`). If honoured, the file is named `<v>-<uuid>.gz.metadata.json`.

**Done when:** the design contains the subsection above, and the C++ unit test plan (design §6.4) includes round-trip fixtures written by Spark and PyIceberg.

### B4. Running backing-database SQL during DuckDB's own commit is not specified

**Evidence:** `IcebergTransaction::Commit` runs from DuckDB's transaction manager commit (`src/catalog/rest/transaction/iceberg_transaction_manager.cpp:22`). The design has a separate `Connection` run `BEGIN … UPDATE … COMMIT` against a database attached to the **same** `DatabaseInstance` while the user's commit is still in progress.

**Required change:** Add a subsection to design §3 or §5 that resolves these points:
1. **Commit-time safety:** is it safe to start and commit a nested transaction on another `Connection` of the same instance during `Transaction::Commit`? Check the instance and commit locks. If it is not safe, choose an alternative, such as a private `DatabaseInstance` for `duckdb:` URIs, or a direct client for sqlite and postgres.
2. **User visibility:** does the internal alias `__iceberg_jdbc_<uuid>` appear in `duckdb_databases()`, `SHOW ALL TABLES` or `information_schema`? Can users `DETACH` it or write to it? If so, how is that prevented?
3. **Scanner extension guarantees:** confirm for `sqlite`, `postgres` and `mysql` that:
   - (a) `UPDATE` / `DELETE` report an accurate affected row count through `QueryResult`.
   - (b) explicit `BEGIN` / `COMMIT` / `ROLLBACK` work from that connection.
   - (c) a unique-constraint violation on `INSERT` surfaces as a distinguishable error, which staged-create conflict detection depends on.
4. **Self-attach:** say what happens if the user's own session has the same backing file attached, for example `duckdb:` pointing at the database the user is already in.

**Done when:** each point has a recorded decision, and any point not yet verified is listed as a prototype task that must finish before Phase 4 (§5).

---

## 3. Significant Findings

### S1. Interop: implicit namespaces and nested-namespace listing

**Evidence:** Apache Iceberg `JdbcCatalog` (`JdbcUtil` namespace queries) and PyIceberg `SqlCatalog` both treat a namespace as existing when either of these holds:
- it has a row in `iceberg_namespace_properties`, **or**
- it appears as `iceberg_tables.table_namespace`.

Java lists nested namespaces with `LIKE '<ns>.%'` prefix matching. Design §4 only covers the `exists` property row.

**Required change:** Specify that `ListSchemas` and `SchemaExists` union both tables. Specify `LIKE` escaping for `_` and `%` in namespace names. State whether `SupportsNestedNamespaces()` returns `true` for JDBC. Add an interop test in which Spark creates a table in a namespace that has no properties row, and DuckDB lists that namespace.

### S2. Namespace separator ambiguity

**Evidence:** With `NAMESPACE_SEPARATOR '.'`, the one-level namespace `"a.b"` and the two-level namespace `a`→`b` are stored the same way.

**Required change:** Reject namespace levels that contain the configured separator, with an actionable error. Document this in design §3 "Option Rules".

### S3. Map existing attach options and capability checks to JDBC

**Evidence:**
- Per-endpoint defaults for `stage_create_tables`, `remove_files_on_delete`, `purge_requested` and `identifier_case` are set at `src/iceberg_attach.cpp:180-192` and `476-480`.
- Other options in `IcebergAttachOptions` include `max_table_staleness_micros` (used at `iceberg_transaction.cpp:755`) and `disable_multi_table_commit`.
- Multi-table commit is gated on `catalog.supported_urls.count("POST /v1/{prefix}/transactions/commit")` (`iceberg_transaction.cpp:460-463`).

**Required change:** Add a table to design §3 that gives, for each existing attach option, its JDBC default and whether it is accepted, ignored or rejected. Replace the `supported_urls` capability checks with `backend.Supports*()` calls, or specify the synthetic `supported_urls` that the JDBC backend populates. Decide the `purge_requested` default explicitly: Java `JdbcCatalog.dropTable(identifier)` defaults to `purge=false`, and defaulting to `true` against a warehouse shared with Spark deletes data.

### S4. `WAREHOUSE` and the ATTACH path change meaning for JDBC

**Evidence:** `src/iceberg_attach.cpp:397-401` currently rejects a `WAREHOUSE` option with the error "Specify the Iceberg warehouse as the ATTACH path, not a WAREHOUSE option", and copies `info.path` into `client_options["warehouse"]`.

**Required change:**
- Make the rejection and the path handling conditional on `CATALOG_TYPE`, and update the error message to name the catalog type.
- Specify reading `URI`, `WAREHOUSE` and backing-database credentials from a DuckDB secret (for example, extend the `iceberg` secret type), so Postgres or MySQL passwords stay out of plain-text `ATTACH` statements and query history.

### S5. `ReplaceView` has no caller

**Evidence:** `IRCAPI` has no view-replace operation. `CREATE OR REPLACE` is rejected at `src/catalog/rest/iceberg_catalog.cpp:192` (schemas), and view creation conflict handling is at `src/catalog/rest/catalog_entry/schema/iceberg_schema_entry.cpp:267`.

**Required change:** Do one of the following:
- remove `ReplaceView` from the interface, or
- describe the planner and catalog-entry change that would call it, and the matching REST endpoint (`POST /v1/{prefix}/namespaces/{ns}/views/{view}`).

### S6. The cache-validator signature does not match the current code

**Evidence:** `IRCAPI::GetTable` takes `optional_ptr<const LoadTableCachePublication> publication`, which carries `cached_result` and `etag` (`src/catalog/rest/api/catalog_api.cpp:179-196`). The design's `LoadTable` takes `const optional<string> &cached_validator`. The shared `catalog.table_request_cache` is evicted on rename (`iceberg_transaction.cpp:755-759`).

**Required change:** Align the `LoadTable` signature with `LoadTableCachePublication`. Specify that JDBC stores `metadata_location` in the `etag` field, or generalize the field name. Confirm that cache eviction on rename and drop still applies to JDBC.

### S7. Orphan metadata cleanup when the commit outcome is unknown

**Evidence:** Design §4 and §5 say to best-effort delete newly written metadata files on any CAS failure. Suppose the SQL `COMMIT` succeeds on the server but the client sees an error, such as a dropped connection or a Postgres statement timeout. Deleting the file in that case corrupts the table, because the catalog row now points at a missing file.

**Required change:** Copy Java's `CommitStateUnknownException` handling. On any error other than a clean "0 rows affected" or a clean rollback, re-read `metadata_location`:
- If it equals the new location, the commit succeeded.
- If it equals the old location, it is safe to clean up.
- Otherwise, raise "commit state unknown" and **do not delete** any files.

---

## 4. Minor Findings

| ID | Finding | Required change |
|---|---|---|
| M1 | Purge on `DROP TABLE` must collect files reachable from **all** snapshots and must not delete files referenced by other tables. | Reuse the existing `remove_files_on_delete` / purge machinery instead of writing a new purge implementation. Document which one is used. |
| M2 | Detecting the `iceberg_type` column needs dialect-specific catalog queries (`information_schema.columns` for Postgres and MySQL, `pragma_table_info` for SQLite and DuckDB). | Put the detection query in `JdbcSqlDialect`. |
| M3 | The DuckDB `sqlite` extension may not expose `busy_timeout`. | Verify before promising concurrent multi-process access. Otherwise rely on retry with backoff only, and document the limitation. |
| M4 | The test plan lacks v3-table and field-preservation coverage. | Add a Spark→DuckDB→Spark round trip on a format-version 3 table, and a C++ test that metadata keeps unknown fields through a commit. |
| M5 | `skip_tests` for `test/configs/jdbc.json` is left empty "in implementation". | Each skip needs a concrete reason (AGENTS.md "Test configs"). |
| M6 | AGENTS.md defines `catalog_agnostic/` as "behavior shared by all REST catalogs". JDBC is not REST. | Update the AGENTS.md wording, and the supported-markers list, so it includes JDBC. Add `jdbc` alongside `mock` / `mock_native` in the docs. |
| M7 | The status line reads "Draft (Approved Design)", which contradicts itself. | Pick one status. |
| M8 | `IcebergTransaction` error text says "Iceberg REST Catalog cannot commit this transaction atomically…" (`iceberg_transaction.cpp:455`). | Make catalog-neutral wording part of the backend refactor. |

---

## 5. Recommended Implementation Phasing

Add this phasing to the design as a new section. Phases 1 and 2 carry most of the risk and can merge without any JDBC code.

1. **Backend extraction (behaviour-neutral for REST):** introduce `IcebergCatalogBackend` and `RestCatalogBackend` wrapping today's `IRCAPI`. Route every call site from B1 through it, move serialization into the REST backend (B2), and replace `supported_urls` capability checks with backend methods (S3). Gate: the existing mock-native and REST catalog suites pass unchanged.
2. **`IcebergMetadataCommitter`:** implement the specification from B3 as a standalone component, with C++ unit tests and round-trip fixtures written by Spark and PyIceberg. No JDBC code is involved yet.
3. **Read-only JDBC backend:** URI parsing, internal attach (resolving B4), schema detection, namespace listing with implicit namespaces (S1), `LoadTable` with the `metadata_location` validator (S6), and `READ_ONLY` attach. Tests: read tables that PyIceberg created.
4. **JDBC writes:** single-table CAS commits, staged create, drop and rename, namespace DDL, and commit-state-unknown handling (S7). Enable `test/configs/jdbc.json` and the `catalog_agnostic` suite.
5. **Views and multi-table commits:** views on V1 schemas, `CommitMultiTable` in a single SQL transaction, and Spark interop tests on V0 and V1.

---

## 6. Tracking

| ID | Severity | Status | Resolution note / design section |
|---|---|---|---|
| B1 | Blocking | Resolved | Added complete `IRCAPI` call-site mapping table (all 22 methods), `SchemaExists`/`TableExists`/`GetTableCredentials` on backend, `ParseSchemaName` moved to `IcebergNamespaceUtils`, REST-only bypasses documented (§2). |
| B2 | Blocking | Resolved | Added "Serialization Boundary" in §2 moving JSON serialization into `RestCatalogBackend` and replacing hand-built view JSON in `DoViewCreates` with `rest_api_objects::CreateViewRequest`; listed in Phase 1 (§7). |
| B3 | Blocking | Resolved | Added "`IcebergMetadataCommitter` Specification" in §4 (round-trip unknown-key preservation, 23 `TableUpdate` + 8 `ViewUpdate` matrix, semantics rules, gzip compression) and Spark/PyIceberg round-trip fixtures in §6.4. |
| B4 | Blocking | Resolved | Resolved via private `DatabaseInstance` (commit-time safety, user invisibility, self-attach file lock check) plus mandatory pre-Phase 4 prototype gate for scanner extension guarantees (`duckdb`, `sqlite`, `postgres`, `mysql`) (§3, §7). |
| S1 | Significant | Resolved | Specified `iceberg_namespace_properties` ∪ `iceberg_tables` for `ListSchemas`/`SchemaExists`, `LIKE` escaping for `_`/`%`/`\`, `SupportsNestedNamespaces() == true`, and Spark implicit-namespace interop test (§4, §6.3). |
| S2 | Significant | Resolved | Specified rejecting namespace levels containing `NAMESPACE_SEPARATOR` with an actionable error in §3 "Option Rules" and added test coverage (§6.2). |
| S3 | Significant | Resolved | Added complete attach-options matrix in §3 (defaulting `purge_requested = false`), replaced `supported_urls` checks with `backend.Supports*()` methods (§2, §7). |
| S4 | Significant | Resolved | Made `WAREHOUSE` rejection and `info.path` handling conditional on `CATALOG_TYPE` with updated error message, and specified `iceberg` secret support for `URI`/`WAREHOUSE` and DB credentials (§3). |
| S5 | Significant | Resolved | Removed `ReplaceView` from `IcebergCatalogBackend` (§2) and V0 view rejection (§5), noting it can be added alongside REST view-replace later. |
| S6 | Significant | Resolved | Aligned `LoadTable` signature to `optional_ptr<const LoadTableCachePublication>`, mapped JDBC `metadata_location` to `etag`, and confirmed rename/drop cache eviction applies unchanged (§2, §5). |
| S7 | Significant | Resolved | Added `CommitStateUnknown` handling (re-read `metadata_location` on uncertain SQL/commit errors; never delete files when commit state is unknown) (§4, §5, §6.4). |
| M1 | Minor | Resolved | Specified reusing `PlanExpiredSnapshotFiles` + `RemoveFilesBestEffort` across all snapshots and metadata-log entries when `purge_requested = true`, with shared-file caveat (§5). |
| M2 | Minor | Resolved | Moved `HasIcebergTypeColumnQuery()` (`information_schema.columns` vs `pragma_table_info`) into `JdbcSqlDialect` (§4). |
| M3 | Minor | Resolved | Made SQLite `busy_timeout` verification part of the pre-Phase 4 prototype gate with retry-backoff fallback and documented limitation (§3, §5). |
| M4 | Minor | Resolved | Added Spark→DuckDB→Spark format-version 3 round-trip test (§6.3) and C++ unknown-field preservation test (§6.4). |
| M5 | Minor | Resolved | Required a concrete reason for every `skip_tests` entry in `test/configs/jdbc.json` per `AGENTS.md` (§6.1). |
| M6 | Minor | Resolved | Added `AGENTS.md` update for `catalog_agnostic/` wording and `jdbc` marker alongside `mock`/`mock_native` (§6.1, §7). |
| M7 | Minor | Resolved | Changed status line from contradictory `Draft (Approved Design)` to `Draft` (header). |
| M8 | Minor | Resolved | Included catalog-neutral wording for `IcebergTransaction` error messages in §2 and Phase 1 (§7). |
