# Catalog test capabilities

Catalog configurations declare sqllogictest capabilities in `test_env`. Tests
declare their requirements near the top of the file, before SQL or includes:

```text
require-env CATALOG_TEST_CONFIG_SETUP

require-env FORMAT_V3_SUPPORT

require-env UNKNOWN_SUPPORT
```

Each requirement must match. Capability flags use presence: declaring
`<FEATURE>_SUPPORT` means the configured catalog supports that feature; omitting
it means it does not. Tests require support with `require-env <FEATURE>_SUPPORT`.
Tests specifically exercising the absence of a capability can use:

```text
require-env-not FORMAT_V3_SUPPORT
```

Existing negative coverage uses this form: `alter_add_column_default_without_v3.test`
requires absence of `FORMAT_V3_SUPPORT`, and
`test_delete_consolidation_cleanup_failure.test` requires absence of
`FILE_CLEANUP_SUPPORT` together with presence of `FORMAT_V3_SUPPORT`.

The no-value exclusion runs only when the variable is absent. Keep the
`CATALOG_TEST_CONFIG_SETUP` requirement so missing catalog configuration does not
look like an unsupported feature.

Supported flags retain `"true"` as their config `env_value`, but the checks only
look for presence. Do not declare unsupported flags with `"false"`, `"unknown"`,
or an empty value: any defined value counts as support. Omit unverified
capabilities until their tests have been validated. Config `test_env` values take
precedence over ordinary process environment variables unless explicitly passed
through by the runner. Avoid setting capability flags in the process environment:
an omitted config entry does not mask a process environment variable.

Value-based requirements remain useful for modes: for example,
`require-env SCAN_PLANNING_MODE client server` accepts either value.
`require-env-not NAME value [value ...]` excludes the listed values and requires
the variable to exist, unlike the no-value form above.

These declarations describe the configured catalog version, credentials, and
execution mode, not every deployment of that catalog product. They preserve the
existing test policy; a declared flag is not a claim that a fresh cross-catalog
certification was performed.

## Flags

| Flag | Requirement |
| --- | --- |
| `FORMAT_V3_SUPPORT` | Create and commit format-version 3 tables. Individual V3 features may need additional flags below. |
| `FORMAT_V4_SUPPORT` | Serve a format-version 4 table after a reference writer commits a Parquet root manifest. Verified on `fixture-latest` for a batch append. |
| `UNKNOWN_SUPPORT` | Store Iceberg `unknown` columns and evolve them to concrete types. Does not specify whether a catalog rejects UNKNOWN in V2. |
| `VARIANT_SUPPORT` | Store VARIANT columns. Does not promise support for every nested writer representation. |
| `GEOMETRY_SUPPORT` | Store geometry columns and preserve their Iceberg type metadata. |
| `GEOGRAPHY_SUPPORT` | Store geography columns and preserve their Iceberg type metadata. |
| `SPARK_GEOGRAPHY_SUPPORT` | The configuration's Spark runtime writes geography, so the generator creates the Spark geography tables. Only `fixture-latest`, whose runtime is Spark 4.1 with a nightly Iceberg; Iceberg 1.11 and earlier can't write geography. |
| `TIMESTAMP_NS_SUPPORT` | Store nanosecond timestamp and timestamptz columns, including schema evolution and partition transforms exercised by the tests. |
| `COLUMN_DEFAULT_SUPPORT` | Preserve and apply column defaults on creation and schema evolution. Specific default types may have additional requirements. |
| `TIMESTAMP_NS_DEFAULT_SUPPORT` | Preserve defaults on nanosecond timestamps without a time zone. |
| `TIMESTAMPTZ_NS_DEFAULT_SUPPORT` | Preserve defaults on nanosecond timestamps with a time zone. Kept separate because Polaris currently has only the former default-type exception. |
| `TIMETRAVEL_SUPPORT` | Resolve historical snapshots for version/timestamp reads, historical scan plans, and rollback. |
| `SNAPSHOT_HISTORY_SUPPORT` | Expose the committed snapshot history and its operation/summary metadata. Used by snapshot inspection tests that do not perform time-travel reads. |
| `METADATA_LOG_SUPPORT` | Return metadata-log entries needed to reconstruct table state at transaction start. Distinct from the snapshot list. |
| `METADATA_FILE_READ_SUPPORT` | Allow the client to read metadata JSON files using the configured storage credentials, including historical files. |
| `STAGED_CREATE_SUPPORT` | Support staging a table creation before its commit. |
| `MULTI_TABLE_COMMIT_SUPPORT` | Support the REST multi-table transaction commit endpoint. |
| `FILE_CLEANUP_SUPPORT` | Allow deletion of uncommitted files using the configured credentials. |
| `NAMESPACE_PROPERTIES_SUPPORT` | Support setting and removing namespace properties. Does not require an automatically populated `namespace_id`. |
| `NESTED_NAMESPACE_SUPPORT` | Create, list and drop namespaces with more than one level, and tables in them. Declared for the mock and the standard fixture; omitted for the other configurations pending validation. |
| `CASE_SENSITIVE_TABLE_NAMES_SUPPORT` | Support distinct table names differing only in case. |
| `VIEW_SUPPORT` | Expose the Iceberg REST view endpoints, so views can be created and loaded. Omitted for S3 Tables, whose endpoint set has none. |
| `ATOMIC_COMMIT_CONFLICT_SUPPORT` | Reject concurrent commits with stale parent state so retries preserve every successful write. Declared for Lakekeeper and S3 Tables; omitted for the standard fixture, which lacks support, and for the other configurations pending validation. |
| `ETAG_SUPPORT` | Return a nonempty HTTP `ETag` on LoadTable, honor `If-None-Match` with HTTP 304 for unchanged metadata, and change the validator when table metadata changes. Independent of scan-planning mode. |
| `SCAN_PLANNING_MODE` | `client` or `server`. Tests asserting client pruning logs or request counts require `client`; fixture-latest uses `server`. |

Transaction-start reconstruction can require both `METADATA_LOG_SUPPORT` and
`METADATA_FILE_READ_SUPPORT`. Do not label these tests as time travel merely
because they read an older transaction state. Tests using V3 types/defaults
declare the particular feature as well as format support where applicable.

## Testing Spark-written V4 snapshots

`v4_fixture.reference_append` has two Spark appends with a renamed column and a
partition-spec change between them. The generator checks the Parquet root and
reads the rows and their lineage in Spark. DuckDB checks the same values, the
first snapshot, partition and metrics pruning, and the scan tasks.

`v4_fixture.reference_leaf` stages a Spark append with 2,052 files. Iceberg's
JVM manifest writer publishes those files through a mixed root, then commits a
second root that masks positions 0 and 2,048 in the same leaf. Spark and DuckDB
read both snapshots and check row IDs and sequence numbers across the mask.
The generator compiles its helper against the Spark driver's Iceberg jar using
the JDK's `javac`. The helper uses Iceberg's internal write method for the mask
because its `modify` method currently accepts only data-file deletion vectors.

`v4_fixture.reference_upgrade` starts with a V3 append. Spark upgrades the table
to V4 and appends again, carrying the original Avro data manifest into the new
root. The JVM writer then masks the first Avro file entry and puts the direct data
file in a Parquet leaf. DuckDB reads all three snapshots and checks the surviving
files' row IDs, sequence numbers, and scan tasks.

`v4_fixture.reference_delete_manifest` carries V2 position and equality deletes
and a V3 Puffin deletion vector into a V4 root. A later root masks one of two
entries in the same Avro equality-delete manifest. DuckDB checks both snapshots
with the manifest cache enabled and disabled and reads the planned scan tasks.

The native planner's concurrency test reads two JVM-written leaves from
`data/persistent/leaf_planning_manifests`. Regeneration instructions are in
`scripts/persistent/LeafPlanningManifests.java`.

`fixture-latest.json` enables server-side scan planning. On the verified image,
`POST .../reference_append/plan` returned HTTP 406 with
`Cannot read using unregistered internal data format: PARQUET`. DuckDB selects
client-side planning for snapshots with a Parquet root.

```sh
docker pull apache/iceberg-rest-fixture:latest
TEST=v4_fixture make fixture-latest-data
./build/reldebug/test/unittest --test-config "$(scripts/catalog_test_config.sh)" \
  'test/sql/local/catalog_test_config_setup/catalog_interop/reads/test_v4_reference*'
```

To regenerate just these tables with an already-running `fixture-latest` and its
PySpark 4.1 environment, run `python -m pytest scripts/data_generators/test_generate_data.py -k v4_fixture`
from the repository root.

| Writer or catalog | Evidence as of December 2, 2026 |
| --- | --- |
| Apache Java and Spark 4.1.0 on `fixture-latest` | Both wrote a V4 root manifest and read their rows with Iceberg `1.13.0-SNAPSHOT` at `d2e525b`. The fixture image digest was `sha256:49d4674d16344599ac804926ac6a743dbc4fbdb65785891241caf929e7b6315e`. The `fixture-latest` profile selects the Apache nightly for PySpark 4.1. The generator prints the writer revision. [Reference append implementation](https://github.com/apache/iceberg/pull/19030) |
| Released Java clients | Iceberg 1.11.0 successfully committed to the same server with `"format-version": 4` and an Avro `manifest-list`. Iceberg 1.12.0 also predates the root-manifest append implementation. A version number alone cannot validate this fixture. [Upstream implementation history](https://github.com/apache/iceberg/pull/19021) |
| PyIceberg and Trino | The pinned PyIceberg 0.11.1 table metadata model ends at V3. Trino's Iceberg connector caps table creation at V3. [PyIceberg metadata types](https://github.com/apache/iceberg-python/blob/pyiceberg-0.11.1/pyiceberg/table/metadata.py) · [Trino format version limits](https://github.com/trinodb/trino/blob/master/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/IcebergConfig.java) |
| Other configured REST catalogs | The standard fixture uses Iceberg 1.10.1. The pinned Polaris, Nessie and Gravitino builds use Iceberg 1.11.0. Lakekeeper's pinned image defaults its allowed formats to 1, 2 and 3. V4 root-manifest commits on these deployments remain unverified. [Polaris](https://github.com/apache/polaris/blob/c6a42c47007f1515308ff63cc3c4da392a2c7c7d/gradle/libs.versions.toml) · [Nessie](https://github.com/projectnessie/nessie/blob/d33d8fe635b9d9b9d1a0687009092ad4d2fcd629/gradle/libs.versions.toml) · [Gravitino](https://github.com/apache/gravitino/blob/v1.3.1-rc3/gradle/libs.versions.toml) · [Lakekeeper warehouse policy](https://github.com/lakekeeper/lakekeeper/blob/v0.14.1/crates/lakekeeper-storage-postgres/migrations/20260529120000_warehouse_format_version_policy.sql) |

`test/python/test_v4_root_append.py` checks DuckDB and Spark appending to the same V4 table. DuckDB reads upgraded tables with legacy deletes, and the JVM manifest reader verifies the original data and delete manifest references in each new root. The tested Spark nightly cannot plan row scans of V4 roots containing legacy delete manifests.

The tested `fixture-latest` image omits `root-size-in-bytes` from its persisted metadata, including when DuckDB supplies it in the commit. The native catalog verifies that the committed size matches the Parquet file on disk. The verified reference writer predates this draft field. Its
Spark append path writes new data files directly into the root. [Reference append implementation](https://github.com/apache/iceberg/pull/19030) · [V4 snapshot spec change](https://github.com/apache/iceberg/pull/18780)

## Absence coverage

`catalog_agnostic/capabilities/no_*.test` exercises configurations that omit a
capability. Each test keeps `require-env CATALOG_TEST_CONFIG_SETUP` and uses
`require-env-not <FEATURE>_SUPPORT` without a value. Ordinary control operations
must succeed before the unsupported operation is checked. Unexpected success
fails the test: verify the behavior and add the support declaration instead of
adding a catalog-name restriction or a skip.

The probes cover type creation, integer and nanosecond timestamp defaults,
metadata-log and snapshot history, historical snapshot reads, direct metadata
file access, namespace properties, case-sensitive table names, multi-table
commits, view creation, and non-staged table visibility/rollback. Existing tests cover V3/default
rejection and cleanup failure. Type-specific default probes require the type,
V3, and general default support; when these prerequisites are absent, the
corresponding broader absence probes apply instead.

Absence need not mean an error: metadata/history probes check missing history,
and the staging probe checks that a table is already remotely visible before
commit and is dropped again on rollback. Multi-table rejection also checks
that rollback preserves both tables.

`ATOMIC_COMMIT_CONFLICT_SUPPORT` remains an explicit coverage gap. A catalog
without atomic conflict detection can still serialize a particular run's writes;
asserting that a race must lose data would make a flaky negative test. The
existing concurrent commit test validates the positive guarantee. Catalogs
currently marked unverified need a controlled REST-level race before this
capability can be declared or its absence reproducibly tested.

`iceberg_catalog_etag.test` checks the `ETAG_SUPPORT` guarantee, including the
unchanged-table log and fresh metadata after a write. `capabilities/no_etag.test`
checks that configurations without the flag return full LoadTable responses
without ETags. Both filter HTTP logs to the table's LoadTable endpoint, excluding
storage and scan-planning requests. The native `load_table_etag.test` supplies
scripted response headers itself, so it does not require the configured catalog
to advertise `ETAG_SUPPORT`.

The ETag assessment verified support for fixture-latest, Gravitino, Lakekeeper,
and Polaris. The standard fixture (also used by `fixture_duckdb_tests.json`),
Nessie, and both mock backends return no ETags. S3 Tables remains undeclared
pending validation. These results apply to the versions and modes selected by
the current make targets and configs.

## Maintaining the declarations

When adding a test, declare the capabilities it actually exercises. Keep
`CATALOG_TEST_CONFIG_SETUP` for catalog initialization and genuinely
catalog-specific tests; prefer capabilities over catalog-name allowlists in
`catalog_agnostic`. When a catalog gains support, update its flag and run the
affected tests. Review all configs when adding a flag, including
`fixture_duckdb_tests.json`, which can also run extension tests, and declare it
only where support is verified. Remove the declaration when support is absent.

Keep `skip_tests` for known bugs, unexplained failures, hardcoded fixture paths,
and unavailable generated data. These are not evidence of absent capabilities.
For example, the S3 Tables UNKNOWN skips describe acceptance behavior that
differs from test expectations.
The existing server-planning bug exceptions also remain explicit skips.

Capability gates apply to whole files. Split tests when unrelated assertions
would otherwise lose useful coverage; in particular, client-planning assertions
can eventually be separated from result checks to run the latter in both modes.

Python capability declarations are independent and unchanged by this migration.
This document and the JSON flags govern sqllogictests only.

Validate JSON with `jq empty test/configs/*.json`, and run affected tests serially
with the active catalog config. Do not start or switch catalogs just to validate
documentation. Review changes to skip coverage as well as JSON syntax: a removed
path must have an equivalent capability gate (or be an obsolete path).
