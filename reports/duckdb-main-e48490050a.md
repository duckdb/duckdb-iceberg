# DuckDB main compatibility report

The extension base is `d44753fc9291a666046e0122411af02d77dda072`. The original DuckDB pin was `8d78114e90a53823803660bf821f6073ac87da8c`. The first bump to `e48490050ac6ebb86afe4ea99cfec78ade31c3dc` exposed the wrong result below. The second pin was `b8dc36f9631be6ad43ac50c46fa08830860255eb`, the main commit that merged the optimizer fix and its Parquet regression test. [Optimizer fix](https://github.com/duckdb/duckdb/commit/b8dc36f9631be6ad43ac50c46fa08830860255eb) · [Core diff through the second pin](https://github.com/duckdb/duckdb/compare/8d78114e90a53823803660bf821f6073ac87da8c...b8dc36f9631be6ad43ac50c46fa08830860255eb)

**The second pin restores the missing rows.** With optimizations enabled, the `b8dc36f963` build returned `(1000, 1000)` both from the original Parquet file and from an Iceberg table populated from that file. The fixture’s three vended-credential SQL tests also passed on this revision. The following sections describe the first bump where they name `e48490050a` or compare the two original builds. [First core diff](https://github.com/duckdb/duckdb/compare/8d78114e90a53823803660bf821f6073ac87da8c...e48490050ac6ebb86afe4ea99cfec78ade31c3dc)

## DuckDB main at `e621ee2946`

Iceberg now pins `e621ee2946fb328dd1c57c3be3a8737949cf2a10`. It contains `7bbe1c3c7d`, which preserves the target CRS in geometry cast statistics, as well as the earlier Parquet optimizer fix. The CI-tools revision is `7ab636a59975d063a324b1b3b97ffaf39304fe8c`. The bump selects 1,623 upstream SQL test paths against the original gitlink, with 36 added or changed since the second pin. [Geometry fix and regression test](https://github.com/duckdb/duckdb/commit/7bbe1c3c7db444660003ff875eaf64cd014a03d2) · [Full core diff](https://github.com/duckdb/duckdb/compare/8d78114e90a53823803660bf821f6073ac87da8c...e621ee2946fb328dd1c57c3be3a8737949cf2a10)

Before this update, all three failed Iceberg CI jobs reported the same two tests, `test_create_geometry_type.test` and `test_geometry_type_nested.test`. Each hit the DuckDB statistics type assertion. Nine checks passed, including the Linux and Windows standalone tests. Fifteen checks were skipped, including suites gated on the fixture smoke test. [Catalog jobs](https://github.com/duckdb/duckdb-iceberg/actions/runs/47924140059) · [Distribution jobs](https://github.com/duckdb/duckdb-iceberg/actions/runs/47924140645)

The new pin built on macOS arm64 as `v2.1.0-dev97830` with the existing Iceberg port. Both nested-geometry tests passed on the native mock, and DuckDB’s regression test passed for nested `GEOMETRY` and `GEOGRAPHY`. The regex reproducer returned `(1000, 1000)` through both Iceberg and plain Parquet. Of the 36 upstream SQL tests touched since `b8dc36f963`, 21 passed, 13 hit existing error-message rules, one required the legacy parser, and one was excluded by path. Enabling that last test reproduced the missing schema after `USE db`, before it reached its changed row-group assertion. [Changed tests](../build/bump-report/e621-followup-tests.txt) · [Geometry results](../build/bump-report/e621-iceberg-geo.log) · [Regex results](../build/bump-report/e621-optimizer.log)

On a fresh REST fixture, the first pass over the full 1,623-path selection recorded 895 passes, 416 error-message skips, 19 unmet requirements, 290 config exclusions and the three previously reproduced failures. The fixture config now excludes those three exact paths. The common-subplan test asserts one shared join, while Iceberg plans two on both revisions. The checkpoint test assumes DuckDB’s block, WAL and index behavior. Its first failure also exposes an existing Iceberg limitation. A transaction that creates a table with CTAS can read it but cannot drop it before committing. The parser test expects `USE nodb` to fail immediately, while the Iceberg extension’s own `test_request_nonexistent_table.test` explicitly expects `USE` of an unknown namespace to succeed. All three remain covered by DuckDB’s native suite. [Initial run](../build/bump-report/e621-all-fixture.log) · [Iceberg namespace expectations](../test/sql/local/catalog_test_config_setup/catalog_agnostic/create/test_request_nonexistent_table.test)

The complete changed-test rerun on a fresh warehouse passed 895 tests. The fixture skipped 416 on existing error-message rules and 19 on runtime requirements, and excluded 293 paths. All 1,623 paths are accounted for. The six native API executables passed 4,194 assertions in 103 cases. [Per-test outcomes](../build/bump-report/e621-final-outcomes.tsv) · [Changed-test list](../build/bump-report/e621-changed-tests.txt) · [Runner log](../build/bump-report/e621-final-fixture.log)

**Cold-read scheduling changed on Iceberg.** Testing the other 4,320 upstream SQL paths exposed two unchanged prefetch tests. On the same million-row Iceberg table, the original binary logged one `ASYNC` or `READ_AHEAD` task, depending on `read_ahead_depth`. The new binary returned the same count of 1,000,000 and sum of 499,999,500,000 without scheduling either task when the requested Parquet ranges were already resident. Turning off the external file cache restored one task in each mode. Both tests passed with native storage on both revisions. The fixture workflow runs these two tests with caching disabled so each checks a real cold read. The separate resident-read test passes with caching enabled. [DuckDB implementation](https://github.com/duckdb/duckdb/commit/a13e5d60ff8887eb26a059134a303cb0580ff706) · [Paired scheduling results](../build/bump-report/e621-scheduling-cache.log) · [Cold-read tests](../build/bump-report/e621-cold-tests.log)

### Performance at `e621ee2946`

Median elapsed time in milliseconds, using four alternating old/new pairs and 12 warm samples per revision. Both binaries read identical data and returned the same results.

| Workload | `8d78114e90` (ms) | `e621ee2946` (ms) | Change |
| --- | ---: | ---: | ---: |
| Lineitem sum | 1.581 | 1.584 | +0.2% |
| Filtered lineitem sum | 1.713 | 1.741 | +1.6% |
| Lineitem top 10 | 2.969 | 2.516 | −15.2% |
| Lineitem metadata | 0.980 | 1.020 | +4.1% |
| COUNT over 2,048 tasks | 0.188 | 0.179 | −4.5% |
| 2,048 tiny tasks, 1 thread | 534.237 | 543.120 | +1.7% |
| 2,048 tiny tasks, 8 threads | 540.370 | 514.141 | −4.9% |
| 64 multi-row-group tasks, 1 thread | 181.038 | 173.863 | −4.0% |
| 64 multi-row-group tasks, 8 threads | 43.639 | 42.367 | −2.9% |
| REST orphan-file dry run | 14.080 | 20.055 | +42.4% |

Lineitem metadata was 0.04 ms slower, with all four pairs 2–6% slower. Top 10 was 7–25% faster across pairs. The eight-thread tiny-task scan, which slowed down on the second pin, was faster in each pair on this pin. REST orphan cleanup took 5.98 ms longer at the median. Individual pairs ranged from 3% faster to 111% slower and include REST and object-storage latency. [Scan samples](../build/bump-report/e621-bench/samples.json) · [REST samples](../build/bump-report/e621-bench/orphan.json)

## Validation at `b8dc36f963`

The second pin builds as `v2.1.0-dev97706` on macOS arm64. It changes 36 upstream SQL tests relative to the first pin, bringing the full selection to 1,598. The original Iceberg regex test and the new Parquet regression test both passed on the fixture. [Selected tests](../build/bump-report/b8dc-changed-tests.txt) · [Parquet and Iceberg reproducer results](../build/bump-report/b8dc-optimizer.log)

| Final upstream fixture outcome | Paths |
| --- | ---: |
| Passed | 878 |
| Failed | 3 |
| Skipped on an existing error-message rule | 410 |
| Skipped on a runtime requirement | 18 |
| Excluded by an exact config path | 289 |
| **Selected** | **1,598** |

The three failures left enabled are the missing-namespace `USE` described below, the common-subplan test that expects one shared join, and the checkpoint test that drops a table created in the same transaction. Each behavior reproduced with the original DuckDB pin. The final run started with a fresh catalog and exited with status 1. [All per-test outcomes](../build/bump-report/b8dc-fixture-outcomes.tsv) · [Final run log](../build/bump-report/b8dc-final-fixture.log)

Three new parser cases passed on native storage and failed individually on a clean Iceberg fixture. Both the original and second pins gave the same results for the underlying SQL. Two exact fixture exclusions cover corrected `CREATE TABLE` statements that require native diagnostics. Iceberg quotes the missing target schema in the first case and reports the missing CTAS source table first in the second. In the third case, `USE nodb_1875` succeeded and `current_schema()` reported that name despite the namespace being absent. Iceberg assumes that a non-default namespace exists on first lookup to save a REST round trip. That case stays enabled. [Individual runs and comparison](../build/bump-report/b8dc-parser-controls.log)

The fixture’s Python interoperability suite passed with both CI runtimes. Spark 4.0.1 and PyIceberg 0.11.1 had 220 passes, seven skips and one expected failure. Spark 3.5.2 and PyIceberg 0.9.1 had 124 passes and 104 skips. The fixture generator completed 58 cases with two skips. [Spark 4 log](../build/bump-report/b8dc-python-spark4.log) · [Spark 3 log](../build/bump-report/b8dc-python-spark3.log)

The six native API executables passed 4,194 assertions in 103 cases. The local-storage workflow passed 138 SQL tests with 999 skips. The five SigV4 mock tests passed. On GitHub, the Linux and Windows standalone tests and the Wasm build passed. The native mock, HTTP mock and fixture catalog jobs each failed the same two nested-geometry tests in the geometry-statistics assertion described below. The fixture smoke gate then skipped the dependent jobs. [Distribution results](https://github.com/duckdb/duckdb-iceberg/actions/runs/47918013051) · [Catalog results](https://github.com/duckdb/duckdb-iceberg/actions/runs/47918012356)

## Build changes

| Area | What changed and which behavior the port preserves |
| --- | --- |
| Transactions and writes | DuckDB starts transactions with a `Context`. Iceberg passes the active `ClientContext` into table copies, metadata reads and commit. MERGE collectors, snapshot coalescing and scan serialization obtain their query ID from the connection’s transaction context. This keeps independent MERGE statements separate and limits serialized scans to the statement that created them. The changes cover replacement CTAS, copy-on-write, overwrite and maintenance writers added since DuckDB’s own Iceberg patch base. |
| Metadata and credentials | DuckDB separates the context-bound `FileSystem` from `BaseFileSystem` implementations. Immutable remote metadata reads use DuckDB’s caching file handle directly after the context-bound access check, carrying the original `OpenFileInfo` through to storage. This preserves named secrets, full-download hints and explicit validation choices. Puffin writers pass the execution context to the buffered writer for query I/O accounting. |
| Orphan-file cleanup | Avro requests DuckDB’s external file cache on every open. DuckDB removed the overridable connection file-system hook that cleanup used to bypass it. Cleanup decodes manifests in a private, single-threaded in-memory database with the cache disabled. File opens still go through the storage connection’s access checks, routing and credentials. This protects the deletion decision from same-path entries cached by another connection. |
| Scan filters and optimizer | DuckDB admits multi-column pruning filters and finalizes filter batches explicitly. Iceberg uses single-column predicates for file pruning and rejects multi-column predicates for equality-delete generation. Task scans remap descriptor filters to physical column positions while keeping filters supplied by the outer scan. The late-materialization and scan-order hooks obtain writable bind data through DuckDB’s copy-on-write interface. Catalog-mutating scan functions declare their side effects through `FunctionStability::VOLATILE`. |
| Casts and nested data | Partition time transforms bind the built-in UTC cast explicitly and retain floor rounding for nanosecond timestamps before the epoch. Avro schema evolution accesses nested casts through `BoundCastInfo`. VARIANT bound evaluation uses the logical type of the root node. |
| Dependencies and runner | The build uses DuckDB main’s HTTPFS and AWS pins and their patches. It selects Avro `b7b157f50d` with the core’s patches to preserve signed decimal partitions. CI tools move from `c286b12cee2aa16b714e76d0b46e530fcdb6dc05` to `7ab636a59975d063a324b1b3b97ffaf39304fe8c`. The SQL runner is now a Python wrapper around the CLI and a loadable test extension. Catalog workflows use its discovery and exclusion syntax. The Python test helper writes the SQL logic script to a temporary file and executes it when the context manager exits. |

## Confirmed wrong result in DuckDB main

A filtered aggregate over a regex-derived string drops matching rows. The fixture case is `test/sql/function/string/regex_replace_dictionary.test`. The same input through `read_parquet` reproduces it without Iceberg or a catalog. The following read returned `(1000, 1000)` with core `8d78114e90` and `(0, 0)` with `e48490050a` on the same Parquet file.

```sql
COPY (
    SELECT CASE i % 3 WHEN 0 THEN 'abcdefghijklé://foo'
                      WHEN 1 THEN 'äabcdefghijk://bar' END AS s
    FROM range(3000) t(i)
) TO 'strings.parquet' (FORMAT PARQUET);

SELECT count(*) FILTER (WHERE k = 'abcdefghijklé'),
       count(*) FILTER (WHERE k = 'äabcdefghijk')
FROM (SELECT regexp_replace(s, '://.*$', '') AS k FROM read_parquet('strings.parquet'));
```

The `e48490050a` plan puts `optional: ((s = 'abcdefghijklé') OR (s = 'äabcdefghijk'))` on the Parquet scan. Those comparisons are valid for the transformed value `k`. The stored strings still contain their `://…` suffixes. Native-table execution on that revision returned both expected counts. Disabling `filter_pushdown` alone or `expression_rewriter` alone also restored them. At `b8dc36f963` the optional filter retains the projected expression, so Parquet can no longer discard that row group using the raw strings.

## Validation environment

The builds use RelWithDebInfo on macOS arm64. The baseline is a separate checkout of the exact extension base and old DuckDB gitlink. Fixture testing uses the repository’s `apache/iceberg-rest-fixture:1.10.1` and SeaweedFS images in an isolated Compose project. Only the local host ports change in the fixture config. The local report directory is `build/bump-report/`.

## Compatibility findings

* **Cached delete planning could read a freed connection.** DuckDB main creates a hash expression executor during `GroupedAggregateHashTable::LookupGroups`. A delete-manifest index can stay in the database cache after its creating connection closes. The existing lifetime test passed in the initial macOS build, but Linux ASan detected the stale access. The index now owns DuckDB-encoded binary partition keys and the entry lists they identify. Construction still encodes keys in batches. Typed equality, concurrent readers, connection closure and cache eviction are covered by the native planning tests. [Linux sanitizer failure](https://github.com/duckdb/duckdb-iceberg/actions/runs/47848016338/job/146728901665)
* **The optimizer changed two scan-task estimates visible in `EXPLAIN`.** The join-order optimizer rounds the saturated `BIGINT` maximum from `2^63 − 1` to `2^63` through `double`. It also floors an estimate of zero to one unless the provider supplies a proven upper bound. Iceberg now supplies an exact upper bound of zero for a null or empty task list. Counts from nonempty descriptors remain estimates, since files can contain more rows than the caller declares. The SQL test checks the displayed estimates, actual results and join-filter file reads. [Linux distribution failure](https://github.com/duckdb/duckdb-iceberg/actions/runs/47848016722/job/146729290550)
* **The Windows catalog suite could not start.** The new runner generates `test/unittest.py` on Windows. The mock catalog targets now invoke that script with Python on Windows and use the generated executable wrapper on Unix. [Windows distribution failure](https://github.com/duckdb/duckdb-iceberg/actions/runs/47848016722/job/146729290770)
* **Testing the downloaded extension exposed two setup problems.** With no staged DuckDB binary for this SHA, Linux built a core-only test shell but tried to install Iceberg’s vcpkg dependencies. The Makefile now derives the manifest from the selected extensions when building a custom configuration. On Windows the shell started, but eleven tests used an Iceberg function or setting absent from DuckDB’s autoload registry as their first Iceberg operation. Those tests now explicitly load the downloaded extension. [Linux test job](https://github.com/duckdb/duckdb-iceberg/actions/runs/47852589702/job/146750148377) · [Windows test job](https://github.com/duckdb/duckdb-iceberg/actions/runs/47852589702/job/146753401982)
* **Rejected S3 range reads now appear in the HTTP log with their status.** On the old pin, a controlled credential refresh logged `HEAD 200`, a ranged `GET` with `NULL` status, then `GET 206` with the refreshed credential. The first bump logged `403 Forbidden` for the rejected request. The fixture test now checks the `403` both when refreshing succeeds and when the replacement credential also fails. All three credential-refresh SQL tests passed against the isolated fixture after this change.
* **An assertion build can reject an insert into a struct containing `GEOMETRY`.** Iceberg gives an unqualified geometry column the default CRS `OGC:CRS84`. When a struct with an unqualified geometry value is cast to the table’s struct type, DuckDB’s optimizer copies geometry statistics carrying the source CRS. `StructStats::SetChildStats` then asserts that the copied type matches the destination field. Both the native and HTTP mock catalog jobs reported this in the same two nested-geometry tests. [Native catalog job](https://github.com/duckdb/duckdb-iceberg/actions/runs/47852588958/job/146750872070) · [HTTP mock job](https://github.com/duckdb/duckdb-iceberg/actions/runs/47852588958/job/146750872143)
* **A previously valid aggregate CTAS can now fail.** For `v DECIMAL(38,0)`, the old core types both `v * 1` and `sum(v * 1)` as `DECIMAL(38,0)`. Main infers `DECIMAL(48,0)` and `DECIMAL(68,0)`. The fixture rejects the inferred output type even when every value fits in 38 digits. This reproduced in `sparse_clustered_aggregation.test`. Where the result fits, an explicit cast of the aggregate result to an Iceberg-supported precision makes the output schema representable. The broadening also affects tests that deliberately create very wide decimals.
* **A warm remote metadata read acquired a redundant HTTP request during the port.** DuckDB’s new generic cached open asks the cached handle for its file type. That reopens the underlying HTTP handle. The first port made one extra `HEAD` across two connections for plain and gzip metadata. The fixed native test observes one `GET` and zero `HEAD`s across both reads, and a fresh `GET` when the metadata location changes. The test also covers explicit validation, disabled caching and version hints.
* **GEOGRAPHY errors now come from Iceberg.** The target core recognizes the SQL type, so `CREATE TABLE` and `ALTER TABLE … ADD COLUMN` reach the extension’s unsupported-type check. The native-catalog test now asserts that error and continues to exercise existing tables with geography fields.
* **Several fixture differences predate this bump.** With Iceberg selected, `USE fragments` after attaching a native database named `fragments` selects `my_datalake.fragments` on both binaries. Both returned `NULL` for the tested Iceberg column comment in `duckdb_columns()`. Both staged a stale `DELETE` and then rejected it at `COMMIT` after another writer updated a matching row. The committed rows stayed intact. These observations account for failures in new core tests that assume native name resolution, introspection or immediate tuple conflicts.

* **Decimal partition reads required a different Avro pin.** Trying DuckDB main’s Avro pin, `4d95356ce9`, lost the sign bit when sizing fixed-width decimal fields in Avro manifests. An identity partition containing `99999.99::DECIMAL(7,2)` and a truncate partition containing `9223372036854775850::DECIMAL(19,0)` each returned zero rows for an equality predicate that should return one. The selected pin, `b7b157f50d`, retains Avro’s signed-width fix and accepts all six patches from the target core. Both Iceberg boundary tests pass for their full precision and scale matrices. [Avro sign-bit fix](https://github.com/duckdb/duckdb-avro/commit/5e8f27d)
* **Two optimizer improvements changed existing extension test expectations.** A `database_name` filter on `duckdb_schemas()` now avoids the root request for an unrelated catalog. A global `count(*) OVER ()` can now be planned as an aggregate and a cross product. The scan-serialization test uses a moving window frame for its positive `WINDOW` control. The independent negative and query-result assertions remain covered.

* **The 80 MB memory-limit test changed outcome.** The old fixture build raised the expected out-of-memory error for `APPROX_QUANTILE` over 100,000 groups. The target fixture completed that query, while the target native-table control still raised the expected error. This establishes a difference at the configured limit. The run did not measure peak process memory.

## Fixture failures on the first pin

| Test | What the comparison established |
| --- | --- |
| `function/string/regex_replace_dictionary.test` | Filtered counts are wrong on the target. The minimal Parquet reproducer above isolates the regression. |
| `optimizer/test_common_subplan_matching_plan.test` | The native plan shares a join across two filtered aggregates. In a reduced Iceberg case both revisions planned two joins, returned the same counts and sums, and omitted the shared CTE. This is a missed optimization exposed by the new assertion. |
| `storage/create_table_checkpoint_lock.test` | `DROP TABLE` cannot find a table just created in the same transaction. On both revisions a minimal `BEGIN`, CTAS, `SELECT`, `DROP` reproduced the failure even without a checkpoint. The preceding `SELECT` saw the new row. |

## Upstream SQL test results at `e48490050a`

The skill selected 1,571 added or changed `.test` and `.test_coverage` paths. A direct-reference review of changed data and test includes found no additional unchanged SQL tests referencing them. Slow tests were outside the fixture workflow selection. Each run used one worker.

| Outcome | Initial fixture | Final fixture |
| --- | ---: | ---: |
| Passed | 852 | 855 |
| Failed | 102 | 3 |
| Skipped on an existing error-message rule | 408 | 408 |
| Skipped on a runtime requirement | 18 | 18 |
| Excluded by an exact config path | 191 | 287 |
| **Selected paths** | **1,571** | **1,571** |

99 exact paths were added for reproduced fixture incompatibilities. Of 26 existing exclusions re-examined, three passed without their exclusion, 20 still failed and three encountered an existing runtime skip. All 102 initial failures reproduced individually on a clean fixture and passed with native storage on the target core, including one partially skipped native test. Of the 13 pre-existing paths, 12 passed their old test text on the old fixture build. `export_legacy_options.test` already failed there. The full per-test reasons are in the [fixture appendix](duckdb-main-e48490050a-fixture.md).

## Performance measurements at `b8dc36f963`

Each cell is median elapsed time in milliseconds. The builds alternated in four old/new pairs on the same host. Each revision contributed 12 warm samples per workload. The short local queries used 10 executions per sample. The local scan-task workloads used the repository benchmark SQL and the same baseline-generated Parquet bytes. Both binaries returned identical measured query results. The cleanup workload used two snapshots on the same isolated fixture table and dry-run mode.

| Workload | `8d78114e90` (ms) | `b8dc36f963` (ms) | Change |
| --- | ---: | ---: | ---: |
| Lineitem sum | 1.411 | 1.302 | −7.7% |
| Filtered lineitem sum | 1.536 | 1.474 | −4.0% |
| Lineitem top 10 | 3.083 | 2.350 | −23.8% |
| Lineitem metadata | 0.887 | 0.837 | −5.6% |
| COUNT over 2,048 tasks | 0.195 | 0.187 | −4.0% |
| 2,048 tiny tasks, 1 thread | 534.295 | 543.009 | +1.6% |
| 2,048 tiny tasks, 8 threads | 536.899 | 561.536 | +4.6% |
| 64 multi-row-group tasks, 1 thread | 178.089 | 173.981 | −2.3% |
| 64 multi-row-group tasks, 8 threads | 44.023 | 41.664 | −5.4% |
| REST orphan-file dry run | 15.584 | 16.323 | +4.7% |

Scanning 2,048 tiny tasks on eight threads took 24.6 ms longer on the second pin. All four pairs slowed down, by 0.1% to 8.5%. Lineitem top 10 ran 20% to 27% faster in all four pairs, and the larger multi-row-group scans improved at both thread counts. The REST orphan dry-run median rose by 0.74 ms, with individual pairs ranging from 14% faster to 49% slower. It includes REST and object-storage latency. Both versions returned `SUCCESS`, found nine referenced files and deleted zero files. [Scan samples](../build/bump-report/b8dc-bench/samples.json) · [Orphan-cleanup samples](../build/bump-report/b8dc-bench/orphan.json)

## Extension validation and evidence

* The six native API binaries passed **4,194 assertions in 103 cases**. This includes transaction replacement, serialization, manifest planning, metadata-cache request counts and publication failure recovery. A syntax-only compiler check also passed for all four translation units guarded by the optional equality-delete write setting.
* The native REST catalog passed **79 of 79** dedicated cases. The catalog-agnostic SQL group passed **696** and skipped **64** on runtime requirements. One passing catalog-agnostic case also reported a partial skip. The local scan selection passed **45** of 46, with one configuration requirement skip and one partial skip. A Python helper smoke test created, read and dropped a table on the real fixture.
* `make format-check`, `git diff --check` and JSON parsing of every test config passed. The initial local run covered RelWithDebInfo on macOS arm64. The subsequent Linux sanitizer and distribution jobs and the Windows distribution job exposed the issues described above. The initial run excluded the Spark interoperability suite, other REST catalog products and slow suites.

The first pin produced the same three failures through the standard `test/unittest` wrapper and exited with status 1. The ignored `build/` directory holds the [first changed-test list](../build/bump-report/changed-tests.txt), [all 1,571 first-pin outcomes](../build/bump-report/fixture-outcomes.tsv), [individual fixture reproductions](../build/bump-report/repro.log), [native control results](../build/bump-report/native-control.log), [old fixture results](../build/bump-report/baseline-fixture.log) and [first-pin fixture log](../build/bump-report/final-build-fixture.log).
