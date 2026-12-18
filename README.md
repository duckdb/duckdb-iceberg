# DuckDB extension for Apache Iceberg

This repository contains DuckDB's Apache Iceberg extension. It adds support for reading and writing Iceberg tables, inspecting Iceberg metadata, and attaching Iceberg REST catalogs.

User-facing documentation is available on the [Iceberg extension page](https://duckdb.org/docs/extensions/iceberg).

For metadata-only migration in either direction, see
[Iceberg and DuckLake conversion](docs/ducklake_conversion.md), including retained
history, supported file layouts, conversion failures, and shared-file cleanup.

## Replacing an Iceberg table

`CREATE OR REPLACE TABLE` updates the existing Iceberg table in one catalog
commit. It keeps the table UUID and storage location. Replacement does not
issue a catalog `DROP` or purge the old files. Retained snapshots remain
readable by snapshot ID until they expire.

The new definition sets the schema, partitioning, and sort order. Omitting
`PARTITIONED BY` or `SORTED BY` makes the table unpartitioned or unsorted,
respectively. Supplied table properties override existing values, and omitted
properties keep their values. A replacement can explicitly upgrade the format
version. A downgrade or a change of table location is rejected.

A replacement without `AS SELECT` clears `main` and leaves no current snapshot.
`AS SELECT` starts a new lineage with a parentless append snapshot, even when
the query returns zero rows. Later inserts extend that lineage. To read a
snapshot from before the replacement, use `AT (VERSION => snapshot_id)`.
Ancestry-based rollback cannot cross the replacement.

Field IDs follow case-sensitive names, including nested names. On catalogs
that support table branches and tags, branches read their retained snapshots
with the current schema, while tags retain the schema of the tagged snapshot.
On Nessie, replacing a table that has a current snapshot requires publishing
a new snapshot in the same transaction. Use `AS SELECT ... WHERE false` for
an empty replacement there.

## V4 appends, deletes, updates, and merges

On a V4-capable REST catalog, create a table with `WITH ('format-version' = 4)`
or upgrade it with `ALTER TABLE ... SET ('format-version' = 4)`. Each `INSERT INTO`
publishes a Parquet root. By default, the root can track 1,000 data files directly.
When another file would exceed the limit, DuckDB writes the full group to an
immutable Parquet leaf and starts a new group. Existing leaf and legacy Avro
manifest references carry forward and do not count toward the limit.

Use `SET iceberg_root_manifest_max_inlined_data_files = 10` to change the limit
for appends on the current connection. Set it to `0` to put every data file in
a leaf. The next append applies the setting to both existing inline files and
new files. Earlier snapshots retain their original layout.

`iceberg_snapshots` reports each snapshot's `schema_id`, `first_row_id`, and
`added_rows`. For a V4 root it also reports the table-resolved `root_manifest`
path and the recorded `root_size_in_bytes`. An omitted size is `NULL`.
`iceberg_manifests` lists that path as a `ROOT` row and lists each live child
reference as `DATA` or `DELETE`, including references to pre-upgrade Avro
manifests. It reads the child counts from the root, so inspection works even
when a leaf is unavailable. The root has `NULL` content and counts. On a child
row, `modified_files_count` and `replaced_files_count` apply to its manifest
kind, as do the per-status row counts.

Merge-on-read `DELETE` supports data files tracked in the Parquet root, Parquet
leaves, and legacy Avro data manifests.
It writes the deleted row positions to a Puffin deletion vector referenced by
the data file's manifest entry. Later deletes combine the old and new positions
into one vector per file. Surviving rows keep their row IDs and sequence
numbers, and earlier snapshots retain their original rows.

For a leaf entry, the new root marks the old entry's position in the leaf's
`manifest_info.dv` and `tracking.replaced_positions`. A new Parquet leaf holds
the updated entries. On upgraded tables, the same mechanism applies to legacy
Avro data manifests, including when `DELETE` creates the first V4 root. The
new vector incorporates the file's existing deletion vector or applicable
legacy position deletes. On the root entry for the Avro delete manifest,
`tracking.deleted_positions` records the positions retired by this snapshot
and `manifest_info.dv` retains the cumulative mask.
Other vectors in the same Puffin file and position-delete files shared with
other data files stay live.

With `write.delete.isolation-level='snapshot'`, a conflicting delete commit
can retry over concurrent appends, including an append that moved a target
from the root into a leaf. The delete applies to the rows it originally scanned.
At the default serializable isolation level, rerun the transaction if another
writer advances the snapshot. V4 copy-on-write deletes are currently unsupported.

Merge-on-read `UPDATE` writes the replacement rows and the deletion vectors for
their old positions in one `overwrite` snapshot. It uses the same manifest
handling as `DELETE`, including on tables upgraded from V2 or V3. Updated rows
keep their assigned `_row_id` and inherit the new snapshot's sequence number.
A conflicting commit aborts the update. V4 copy-on-write updates, targets with
column files, and `UPDATE ... RETURNING` are follow-up work.

With `write.merge.mode` unset or set to `merge-on-read`, `MERGE INTO` publishes
its inserts, updates, and deletes in one snapshot. Actions that update or
delete rows in the same data file share one deletion vector that also
preserves earlier position deletes.
Updated rows keep their assigned `_row_id`. Inserted rows receive new IDs at
commit. A merge that only inserts publishes an append, and a merge that
changes no rows leaves the current snapshot in place. A conflicting commit
requires rerunning the merge against the new table state.

## Tracking written data files

Set `iceberg_store_written_files = true` before a write to collect the data files it
stages in the connection's temporary table `temp.main.iceberg_written_files`.
Each row contains `query_id`, `table`, `file_path`, `record_count`,
`file_size_in_bytes`, `operation`, and `written_at`.

The operation is `INSERT`, `INSERT_OVERWRITE`, `CTAS`, `UPDATE`, `MERGE_INSERT`, `MERGE_UPDATE`,
`COPY_ON_WRITE_DELETE`, or `REWRITE_DATA_FILES`. MERGE's insert and update actions
share a query ID but have separate operation labels. Operations that write no new
data files produce no rows.

`written_at` is a `TIMESTAMPTZ` captured when a batch of files is reported after
staging. Files in the same batch share the timestamp; separate statements within
a transaction capture their own times. Use `query_id` and `file_path` to break
timestamp ties. For example, after enabling tracking and performing writes:

```sql
SELECT query_id, operation, written_at, "table", file_path,
       record_count, file_size_in_bytes
FROM temp.main.iceberg_written_files
WHERE operation IN ('INSERT', 'CTAS')
ORDER BY written_at, query_id, file_path;
```

The `IcebergDataFileWritten` log type exposes the same operation and `written_at`
fields independently of the storage setting. These describe staged files:
rollback removes the temporary table's rows, while logs remain. The temporary
catalog commits before the Iceberg catalog, so a failed Iceberg commit can leave
tracking rows behind; a client requiring committed files must also check that
the write committed successfully.

## Row lineage inside transactions

For format version 3 and 4 tables, rows inserted within a transaction have NULL `_row_id`
and `_last_updated_sequence_number` until commit. An UPDATE preserves an already
assigned `_row_id`, including through repeated updates in the same transaction,
but its new `_last_updated_sequence_number` remains NULL until commit. Rows from
before a v2-to-v3 upgrade also retain NULL lineage until a v3 snapshot assigns it.

Each data-changing statement publishes a snapshot at commit. A row inserted and
then updated within one transaction can receive a different `_row_id` in each
of those snapshots: the updates cannot preserve an ID that has not been assigned
yet. After commit, further updates preserve its assigned ID. Use a business key
to identify pending rows, rather than relying on their nullable lineage columns.

A copy-on-write DELETE, UPDATE or MERGE must preserve the lineage of surviving
rows in the files it rewrites. If an earlier v3 snapshot in the transaction still
needs to assign a survivor's row ID or last update sequence, commit the earlier
changes before running the statement. Removing a whole file or rewriting only
rows with assigned lineage is supported in the same transaction.

## Columns named like row lineage columns

Iceberg tables can have columns named `_row_id` or `_last_updated_sequence_number`.
On format version 3 and later, a scan that references such a table column gets a
binder error. This includes `SELECT *` and references in predicates, in any
letter case. An update that copies the old column value into a replacement row
also reads it. You can still select other columns and use `count(*)`.

A write also fails if it needs to store a lineage field with the same name as
a table column. For example, a copy-on-write delete that rewrites surviving
rows needs both lineage fields. Appends, `DELETE FROM t` without a predicate,
and `TRUNCATE t` can run on the original schema. To read the conflicting table
column or run a rewrite, rename it first, for example with
`ALTER TABLE t RENAME COLUMN _row_id TO original_row_id`. You can then select
`original_row_id` for the stored values and `_row_id` for Iceberg row IDs.

## Reading and writing manifest bitmaps

`COPY ... (FORMAT mumbling)` writes one Mumbling v1 bitmap from a single integer column of
manifest-entry positions. Positions can arrive in any order and duplicates set the same bit.
Valid positions range from 0 through 2,097,151. COPY rejects NULL positions and an empty input
produces an empty bitmap.

```sql
COPY (VALUES (522), (5), (522)) TO 'positions.mumbling' (FORMAT mumbling);
SELECT position FROM read_mumbling('positions.mumbling') ORDER BY position;
-- 5, 522
```

`read_mumbling` also accepts a `BLOB`, such as the `deleted_positions` or `replaced_positions`
value from a V4 manifest. Both forms return one `UINTEGER` row per set position.

## Development setup

Clone the repository with its DuckDB and extension tooling submodules:

```shell
git clone --recurse-submodules https://github.com/duckdb/duckdb-iceberg.git
cd duckdb-iceberg
```

If the repository is already cloned, initialize the submodules with:

```shell
git submodule update --init --recursive
```

### Prerequisites

Building requires a C++ toolchain, CMake, and [vcpkg](https://vcpkg.io/en/getting-started.html). The repository supplies its own vcpkg manifest and ports; pass the vcpkg toolchain file when building.

Catalog-backed tests and test-data generation have additional requirements:

- Python 3 and the packages in `scripts/requirements.txt`
- Java compatible with the selected PySpark runtime
- Docker and Docker Compose for the local REST catalogs
- Git for the Lakekeeper, Nessie, and Polaris repositories

The catalog data targets create `.venv-spark4` and install the pinned Python requirements automatically. `make install_requirements` installs those requirements into the currently active Python environment instead.

## Building

Set the vcpkg toolchain path for each invocation or export it in your shell:

```shell
export VCPKG_TOOLCHAIN_PATH=/path/to/vcpkg/scripts/buildsystems/vcpkg.cmake
make debug
```

Common build targets are:

```shell
make debug       # Debug build with assertions and sanitizers
make release     # Optimized release build; also the default `make` target
make reldebug    # Optimized build with debug information
make relassert   # Optimized build with assertions
```

For a release build, the resulting DuckDB shell and loadable extension are:

```text
build/release/duckdb
build/release/extension/iceberg/iceberg.duckdb_extension
```

The top-level `Makefile` delegates standard build, test, and formatting targets to `extension-ci-tools/makefiles/duckdb_extension.Makefile`. It builds Iceberg together with the required test extensions configured in `extension_config.cmake`.

## Running tests

Build the matching configuration before running its tests. The default test target uses the release test binary:

> [!CAUTION]
> Tests are not assumed to be isolated from one another. Catalog-backed tests in particular can mutate shared catalogs, warehouses, schemas, tables, and generated files. Do not run test files or suites concurrently unless you have verified that they use independent resources and cannot affect each other. This includes separate unittest processes, pytest workers such as `pytest-xdist`, and overlapping local or CI jobs.

```shell
make release
make test
```

Other configurations can be tested explicitly:

```shell
make debug
make test_debug

make reldebug
make test_reldebug
```

Use `T` to narrow a Make-based run, or invoke the sqllogictest runner directly:

```shell
make test_debug T=test/sql/local/iceberg_scans/

./build/debug/test/unittest \
  test/sql/local/iceberg_scans/iceberg_scan.test
```

Run formatting checks and fixes with:

```shell
make format-check
make format-fix
```

## Local REST catalogs

The catalog targets start local services, generate compatible Iceberg test data, and record the selected catalog in `.catalogs/.active_catalog`.

| Catalog | Start services | Start and generate data | Notes |
| --- | --- | --- | --- |
| Apache Iceberg REST fixture | `make fixture` | `make fixture-data` | Uses the Compose setup in `scripts/` |
| Apache Iceberg REST fixture (latest) | `make fixture-latest` | `make fixture-latest-data` | Tracks `apache/iceberg-rest-fixture:latest` in a separate compatibility lane |
| Apache Gravitino | `make gravitino` | `make gravitino-data` | Uses the standalone Gravitino REST server and SeaweedFS Compose setup in `scripts/gravitino/`; may add `seaweedfs` to `/etc/hosts` with `sudo` |
| Lakekeeper | `make lakekeeper` | `make lakekeeper-data` | Clones a pinned revision, applies the repository patch, and may add `seaweedfs` to `/etc/hosts` with `sudo` |
| Nessie | `make nessie` | `make nessie-data` | Uses Nessie's `catalog-auth-s3` Compose setup |
| Apache Polaris | `make polaris` | `make polaris-data` | Uses the RustFS quickstart from a pinned revision |
| Test-only v2/v3 mock | `make mock` | Not required | Python standard library and local warehouse; [SQL testing and skip policy](scripts/mock_rest_catalog/README.md) |

Lakekeeper, Nessie, and Polaris checkouts live under `~/.duckdb-iceberg/catalogs/`. Worktrees share a checkout when they use the same upstream commit and Compose patch. Use `make -s <catalog>-repo-dir` to print its path, or set `CATALOG_REPOS_DIR` to choose another root.

`make <catalog>-clone` creates the shared checkout on first use. To reuse an existing `.catalogs/<catalog>` clone, move it to the printed path while its services are stopped and after verifying that its commit and patch match.

Each worktree keeps its active-catalog marker, mock runs, and generated test data locally. Starting a catalog stops the one named in that worktree's `.catalogs/.active_catalog`. The Docker services use fixed host ports, so stop the running catalog with `make <catalog>-stop` before switching to another worktree's catalog.

To generate only the data needed by one registered generator, pass a pytest `-k` expression through `TEST`:

```shell
TEST=all_types_table make fixture-data
```

The fixture also supports generation for local file-based tests:

```shell
make fixture-data-local
```

### Catalog-backed sqllogictests

Each REST catalog has a config in `test/configs/`. A config initializes credentials and the `my_datalake` attachment, statically loads required extensions, sets `CATALOG_TEST_CONFIG_SETUP`, and lists catalog-specific skips where necessary.

After starting a catalog, resolve its config from `.catalogs/.active_catalog` by running the helper directly:

```shell
./build/debug/test/unittest --order lex \
  "$PWD/test/sql/local/catalog_test_config_setup/*" \
  --test-config "$(scripts/catalog_test_config.sh)"
```

To run one file:

```shell
./build/debug/test/unittest \
  --test-config "$(scripts/catalog_test_config.sh)" \
  test/sql/local/catalog_test_config_setup/catalog_agnostic/create/test_create_table.test
```

`scripts/catalog_test_config.sh` accepts `fixture`, `fixture-latest`, `gravitino`, `lakekeeper`, `nessie`, `polaris`, or `mock`. It reports an error for a missing, empty, local-only, or unknown active-catalog marker.

For the mock, run the catalog-agnostic SQL suite excluding `.test_slow`, with capability flags and skips controlled by `test/configs/mock.json`. You can pass that config directly after `make mock`; see the [mock catalog instructions](scripts/mock_rest_catalog/README.md). It has no Spark generator or Python integration profile. Stop it with `make mock-stop`.

### Catalog-backed Python tests

The Python integration tests also use the active catalog and require a built unittest binary:

```shell
python3 -m pytest -vv test/python \
  --unittest-binary ./build/debug/test/unittest \
  --test-python-verbosity verbose
```

Verbose mode prints the resolved catalog and Spark runtime and explains capability-based skips. Cloud-only tests under `test/python/cloud/` are excluded unless that directory is requested explicitly.

## Test data generation

The generator under `scripts/data_generators/` uses PySpark and Iceberg to populate the active catalog. Generator cases live under `scripts/data_generators/tests/`, and intermediate results are written below `data/generated/intermediates/`.

See [scripts/data_generators/README.md](scripts/data_generators/README.md) for instructions on adding generator cases, catalog connections, skips, and expected failures.

## Acknowledgements

This extension was initially developed as part of a customer project for [RelationalAI](https://relational.ai/), who agreed to open source it. We thank RelationalAI for supporting open source development and enabling us to share the extension with the community.
