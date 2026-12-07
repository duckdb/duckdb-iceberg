# DuckDB main compatibility report

The extension base is `d44753fc9291a666046e0122411af02d77dda072`. The original DuckDB pin was `8d78114e90a53823803660bf821f6073ac87da8c`. The first bump to `e48490050ac6ebb86afe4ea99cfec78ade31c3dc` exposed the wrong result below. The Iceberg PR now pins `b8dc36f9631be6ad43ac50c46fa08830860255eb`, the main commit that merged the optimizer fix and its Parquet regression test. [Optimizer fix](https://github.com/duckdb/duckdb/commit/b8dc36f9631be6ad43ac50c46fa08830860255eb) · [Full core diff](https://github.com/duckdb/duckdb/compare/8d78114e90a53823803660bf821f6073ac87da8c...b8dc36f9631be6ad43ac50c46fa08830860255eb)

The build, fixture counts and benchmarks below describe the first bump unless a different revision is named. On that revision three upstream fixture checks failed. A same-file comparison isolated the wrong counts to the DuckDB optimizer. The other two cases behaved the same way on the old Iceberg build. [First core diff](https://github.com/duckdb/duckdb/compare/8d78114e90a53823803660bf821f6073ac87da8c...e48490050ac6ebb86afe4ea99cfec78ade31c3dc)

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

The target plan puts `optional: ((s = 'abcdefghijklé') OR (s = 'äabcdefghijk'))` on the Parquet scan. Those comparisons are valid for the transformed value `k`. The stored strings still contain their `://…` suffixes. Native-table execution on the target returned both expected counts. Disabling `filter_pushdown` alone or `expression_rewriter` alone also restored them. The port leaves this failure visible.

## Validation environment

The builds use RelWithDebInfo on macOS arm64. The baseline is a separate checkout of the exact extension base and old DuckDB gitlink. Fixture testing uses the repository’s `apache/iceberg-rest-fixture:1.10.1` and SeaweedFS images in an isolated Compose project. Only the local host ports change in the fixture config. The local report directory is `build/bump-report/`.

## Compatibility findings

* **Cached delete planning could read a freed connection.** DuckDB main creates a hash expression executor during `GroupedAggregateHashTable::LookupGroups`. A delete-manifest index can stay in the database cache after its creating connection closes. The existing lifetime test passed in the initial macOS build, but Linux ASan detected the stale access. The index now owns DuckDB-encoded binary partition keys and the entry lists they identify. Construction still encodes keys in batches. Typed equality, concurrent readers, connection closure and cache eviction are covered by the native planning tests. [Linux sanitizer failure](https://github.com/duckdb/duckdb-iceberg/actions/runs/47848016338/job/146728901665)
* **The optimizer changed two scan-task estimates visible in `EXPLAIN`.** The join-order optimizer rounds the saturated `BIGINT` maximum from `2^63 − 1` to `2^63` through `double`. It also floors an estimate of zero to one unless the provider supplies a proven upper bound. Iceberg now supplies an exact upper bound of zero for a null or empty task list. Counts from nonempty descriptors remain estimates, since files can contain more rows than the caller declares. The SQL test checks the displayed estimates, actual results and join-filter file reads. [Linux distribution failure](https://github.com/duckdb/duckdb-iceberg/actions/runs/47848016722/job/146729290550)
* **The Windows catalog suite could not start.** The new runner generates `test/unittest.py` on Windows. The mock catalog targets now invoke that script with Python on Windows and use the generated executable wrapper on Unix. [Windows distribution failure](https://github.com/duckdb/duckdb-iceberg/actions/runs/47848016722/job/146729290770)
* **Testing the downloaded extension exposed two setup problems.** With no staged DuckDB binary for this SHA, Linux built a core-only test shell but tried to install Iceberg’s vcpkg dependencies. The Makefile now derives the manifest from the selected extensions when building a custom configuration. On Windows the shell started, but eleven tests used an Iceberg function or setting absent from DuckDB’s autoload registry as their first Iceberg operation. Those tests now explicitly load the downloaded extension. [Linux test job](https://github.com/duckdb/duckdb-iceberg/actions/runs/47852589702/job/146750148377) · [Windows test job](https://github.com/duckdb/duckdb-iceberg/actions/runs/47852589702/job/146753401982)
* **An assertion build can reject an insert into a struct containing `GEOMETRY`.** Iceberg gives an unqualified geometry column the default CRS `OGC:CRS84`. When a struct with an unqualified geometry value is cast to the table’s struct type, DuckDB’s optimizer copies geometry statistics carrying the source CRS. `StructStats::SetChildStats` then asserts that the copied type matches the destination field. Both the native and HTTP mock catalog jobs reported this in the same two nested-geometry tests. [Native catalog job](https://github.com/duckdb/duckdb-iceberg/actions/runs/47852588958/job/146750872070) · [HTTP mock job](https://github.com/duckdb/duckdb-iceberg/actions/runs/47852588958/job/146750872143)
* **A previously valid aggregate CTAS can now fail.** For `v DECIMAL(38,0)`, the old core types both `v * 1` and `sum(v * 1)` as `DECIMAL(38,0)`. Main infers `DECIMAL(48,0)` and `DECIMAL(68,0)`. The fixture rejects the inferred output type even when every value fits in 38 digits. This reproduced in `sparse_clustered_aggregation.test`. Where the result fits, an explicit cast of the aggregate result to an Iceberg-supported precision makes the output schema representable. The broadening also affects tests that deliberately create very wide decimals.
* **A warm remote metadata read acquired a redundant HTTP request during the port.** DuckDB’s new generic cached open asks the cached handle for its file type. That reopens the underlying HTTP handle. The first port made one extra `HEAD` across two connections for plain and gzip metadata. The fixed native test observes one `GET` and zero `HEAD`s across both reads, and a fresh `GET` when the metadata location changes. The test also covers explicit validation, disabled caching and version hints.
* **GEOGRAPHY errors now come from Iceberg.** The target core recognizes the SQL type, so `CREATE TABLE` and `ALTER TABLE … ADD COLUMN` reach the extension’s unsupported-type check. The native-catalog test now asserts that error and continues to exercise existing tables with geography fields.
* **Several fixture differences predate this bump.** With Iceberg selected, `USE fragments` after attaching a native database named `fragments` selects `my_datalake.fragments` on both binaries. Both returned `NULL` for the tested Iceberg column comment in `duckdb_columns()`. Both staged a stale `DELETE` and then rejected it at `COMMIT` after another writer updated a matching row. The committed rows stayed intact. These observations account for failures in new core tests that assume native name resolution, introspection or immediate tuple conflicts.

* **Decimal partition reads required a different Avro pin.** Trying DuckDB main’s Avro pin, `4d95356ce9`, lost the sign bit when sizing fixed-width decimal fields in Avro manifests. An identity partition containing `99999.99::DECIMAL(7,2)` and a truncate partition containing `9223372036854775850::DECIMAL(19,0)` each returned zero rows for an equality predicate that should return one. The selected pin, `b7b157f50d`, retains Avro’s signed-width fix and accepts all six patches from the target core. Both Iceberg boundary tests pass for their full precision and scale matrices. [Avro sign-bit fix](https://github.com/duckdb/duckdb-avro/commit/5e8f27d)
* **Two optimizer improvements changed existing extension test expectations.** A `database_name` filter on `duckdb_schemas()` now avoids the root request for an unrelated catalog. A global `count(*) OVER ()` can now be planned as an aggregate and a cross product. The scan-serialization test uses a moving window frame for its positive `WINDOW` control. The independent negative and query-result assertions remain covered.

* **The 80 MB memory-limit test changed outcome.** The old fixture build raised the expected out-of-memory error for `APPROX_QUANTILE` over 100,000 groups. The target fixture completed that query, while the target native-table control still raised the expected error. This establishes a difference at the configured limit. The run did not measure peak process memory.

## Remaining fixture failures

| Test | What the comparison established |
| --- | --- |
| `function/string/regex_replace_dictionary.test` | Filtered counts are wrong on the target. The minimal Parquet reproducer above isolates the regression. |
| `optimizer/test_common_subplan_matching_plan.test` | The native plan shares a join across two filtered aggregates. In a reduced Iceberg case both revisions planned two joins, returned the same counts and sums, and omitted the shared CTE. This is a missed optimization exposed by the new assertion. |
| `storage/create_table_checkpoint_lock.test` | `DROP TABLE` cannot find a table just created in the same transaction. On both revisions a minimal `BEGIN`, CTAS, `SELECT`, `DROP` reproduced the failure even without a checkpoint. The preceding `SELECT` saw the new row. |

## Upstream SQL test results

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

## Performance measurements

Each cell is median elapsed time in milliseconds. The builds alternated in four old/new pairs on the same host. Each revision contributed 12 warm samples per workload. The short local queries used 10 executions per sample. The local scan-task workloads used the repository benchmark SQL and the same baseline-generated Parquet bytes. Both binaries returned identical measured query results. The cleanup workload used two snapshots on the same isolated fixture table and dry-run mode.

| Workload | Old (ms) | Main (ms) | Change |
| --- | ---: | ---: | ---: |
| Lineitem sum | 1.699 | 1.802 | +6.0% |
| Filtered lineitem sum | 1.715 | 1.729 | +0.8% |
| Lineitem top 10 | 3.015 | 2.387 | -20.8% |
| Lineitem metadata | 0.899 | 0.877 | -2.4% |
| COUNT over 2,048 tasks | 0.205 | 0.205 | +0.2% |
| 2,048 tiny tasks, 1 thread | 548.615 | 555.319 | +1.2% |
| 2,048 tiny tasks, 8 threads | 533.198 | 551.854 | +3.5% |
| 64 multi-row-group tasks, 1 thread | 183.275 | 174.979 | -4.5% |
| 64 multi-row-group tasks, 8 threads | 43.322 | 42.911 | -0.9% |
| REST orphan-file dry run | 18.232 | 20.652 | +13.3% |

The top-10 query was faster in all four pairs (20% to 25%), as was the single-threaded multi-row-group scan (1% to 10%). The orphan dry-run median rose by 2.42 ms, or 13.3%, across two snapshots and nine referenced files. Pairwise cleanup timing ranged from 2.5% faster to 92.6% slower. It includes REST and object-storage latency, so these timings do not isolate the cost of the private Avro decoder. Both versions returned `SUCCESS` and deleted zero files.

## Extension validation and evidence

* The six native API binaries passed **4,194 assertions in 103 cases**. This includes transaction replacement, serialization, manifest planning, metadata-cache request counts and publication failure recovery. A syntax-only compiler check also passed for all four translation units guarded by the optional equality-delete write setting.
* The native REST catalog passed **79 of 79** dedicated cases. The catalog-agnostic SQL group passed **696** and skipped **64** on runtime requirements. One passing catalog-agnostic case also reported a partial skip. The local scan selection passed **45** of 46, with one configuration requirement skip and one partial skip. A Python helper smoke test created, read and dropped a table on the real fixture.
* `make format-check`, `git diff --check` and JSON parsing of every test config passed. The initial local run covered RelWithDebInfo on macOS arm64. The subsequent Linux sanitizer and distribution jobs and the Windows distribution job exposed the issues described above. The initial run excluded the Spark interoperability suite, other REST catalog products and slow suites.

The final build produced the same three failures through the standard `test/unittest` wrapper and exited with status 1. The build tree contains the [original changed-test list](../build/bump-report/changed-tests.txt), [all 1,571 per-test outcomes](../build/bump-report/fixture-outcomes.tsv), [individual fixture reproductions](../build/bump-report/repro.log), [native control results](../build/bump-report/native-control.log), [old fixture results](../build/bump-report/baseline-fixture.log) and [final fixture log](../build/bump-report/final-build-fixture.log). Raw timing samples are available for the [scan workloads](../build/bump-report/bench/samples.json) and [orphan cleanup](../build/bump-report/bench/orphan.json). These local artifacts are in the ignored `build/` directory.
