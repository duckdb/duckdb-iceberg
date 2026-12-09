# Fixture results by failing test

All 102 tests listed below initially failed on the REST fixture at the first DuckDB pin, `e48490050a`, and failed again in individual processes. That core passed each with native DuckDB storage. One native control, `test_update_from.test`, had an instability-marked section skipped. The 13 paths that also existed on the old commit were run on the old binary using their **old test text**. For results after the pin advanced to `b8dc36f963`, see the [compatibility report](duckdb-main-e48490050a.md).


## Failures at `e48490050a`

* `test/sql/function/string/regex_replace_dictionary.test` — Wrong filtered counts over a regex projection, also reproduced with plain Parquet.
* `test/sql/optimizer/test_common_subplan_matching_plan.test` — Expected a shared join producer across two differently filtered branches.
* `test/sql/storage/create_table_checkpoint_lock.test` — DROP TABLE cannot find a table created in the same transaction across a checkpoint.

## New fixture exclusions


Assertions require native column compression segments in pragma_storage_info, which Iceberg's Parquet-backed tables do not expose.

* `test/sql/filter/storage_dictionary_filter_cache.test`
* `test/sql/join/hash_join/hash_join_probe_filter.test`
* `test/sql/storage/compression/alp/alp_sampling_ratio.test`
* `test/sql/storage/compression/bitpacking/bitpacking_delta_for_sparse_update.test`
* `test/sql/storage/compression/constant/constant_nan_sign.test`
* `test/sql/storage/compression/dict_fsst/dict_fsst_boolean_selection.test`
* `test/sql/storage/compression/dict_fsst/dict_fsst_sparse_filter.test`
* `test/sql/storage/compression/rle/rle_bool.test` · old test passed
* `test/sql/storage/compression/rle/rle_null_placeholders.test`
* `test/sql/storage/compression/rle/struct_rle.test` · old test passed
* `test/sql/storage/compression/roaring/roaring_reused_container_state.test`
* `test/sql/storage/compression/string/inlined_string_comparison.test`
* `test/sql/storage/types/variant/variant_shredding_depth_limit.test`
* `test/sql/storage/update/dictionary_reset_updates.test`
* `test/sql/types/geo/geometry_shred_filter.test`

Creates an Iceberg column with a declared or inferred DECIMAL precision greater than the Iceberg maximum of 38.

* `test/sql/aggregate/sparse_clustered_aggregation.test` · old test passed
* `test/sql/copy/csv/csv_wide_decimal_separator.test`
* `test/sql/settings/max_decimal_width.test`
* `test/sql/types/decimal/wide_decimal_arithmetic.test`
* `test/sql/types/decimal/wide_decimal_bounded_statistics.test`
* `test/sql/types/decimal/wide_decimal_cast_inversion.test`
* `test/sql/types/decimal/wide_decimal_casts.test`
* `test/sql/types/decimal/wide_decimal_division_fixed_width_session.test`
* `test/sql/types/decimal/wide_decimal_literals.test`
* `test/sql/types/decimal/wide_decimal_review.test`
* `test/sql/types/decimal/wide_decimal_statistics.test`
* `test/sql/types/decimal/wide_decimal_storage.test`
* `test/sql/types/decimal/wide_decimal_to_float_rounding.test`
* `test/sql/types/decimal/wide_decimal_unbounded_statistics.test`
* `test/sql/types/decimal/wide_decimal_unbounded_width.test`

Asserts the native scan’s aggregate rewrite, physical operator or filter placement in EXPLAIN; the Iceberg scan produces a different plan.

* `test/sql/aggregate/distinct/rewrite/distinct_ungrouped_filter_plan.test`
* `test/sql/aggregate/group/perfect_ht_state_layout.test`
* `test/sql/join/inner/distinctness_statistics_filter.test`
* `test/sql/optimizer/aggregate_filter_pushdown_plan.test`
* `test/sql/optimizer/cse_volatile_aggregate_filter.test`
* `test/sql/optimizer/distinctness_statistics_plan.test`
* `test/sql/optimizer/join_condition_verification_stats.test` · old test passed
* `test/sql/optimizer/join_key_timestamp_domain_order.test`
* `test/sql/optimizer/predicate_factoring.test` · old test passed
* `test/sql/optimizer/scalar_aggregate_merge_plan.test`

USE of a newly attached native database resolves to a namespace under the fixture catalog, so the subsequent unqualified table creation fails.

* `test/sql/filter/rle_filter_fragments.test`
* `test/sql/function/string/regex_extract_dictionary.test` · old test passed
* `test/sql/index/art/insert_update_delete/test_art_delete_empties_buffers.test`
* `test/sql/join/inner/adaptive_minmax_native_cache.test`
* `test/sql/join/inner/adaptive_minmax_nullable_cache.test`
* `test/sql/optimizer/regex_range_filter.test` · old test passed
* `test/sql/table_function/duckdb_columns_wide_decimal.test`
* `test/sql/types/decimal/wide_decimal_division.test`
* `test/sql/types/variant/variant_stats_merge_constant.test`

Iceberg does not provide the native list-length, string-length or timestamp bounds required by these statistics and constant-folding assertions.

* `test/sql/optimizer/statistics/list_aggregate_stats_propagation.test`
* `test/sql/optimizer/statistics/list_length_stats_functions.test`
* `test/sql/optimizer/statistics/list_length_stats_propagation.test`
* `test/sql/optimizer/statistics/timestamp_to_time_ns_stats.test`
* `test/sql/storage/list_length_stats.test`
* `test/sql/storage/list_length_stats_checkpoint.test`
* `test/sql/storage/list_length_stats_old_version.test`
* `test/sql/storage/total_string_length_multi_row_group.test`

Expects a concurrent write to fail at the DML statement; Iceberg stages the write and uses optimistic catalog commits. A stale DELETE after a committed UPDATE is rejected at COMMIT on both core revisions.

* `test/sql/transactions/alter_by_other_transaction_local_storage.test`
* `test/sql/transactions/delete_update_conflict.test`
* `test/sql/transactions/update_marker_mask.test`
* `test/sql/update/test_update_snapshot_versions.test`
* `test/sql/update/update_unordered_row_ids.test`

Asserts native checkpoint block counts or native storage read-ahead task metrics, which Iceberg’s Parquet-backed scan does not publish.

* `test/sql/storage/checkpoint_freed_blocks_await_readers.test`
* `test/sql/storage/checkpoint_freed_metadata_awaits_readers.test`
* `test/sql/storage/prefetch/async_native_scan_read_ahead_pruning.test` · old test passed
* `test/sql/storage/prefetch/scan_affinity_execution_order.test`

Opens a read-only database while the fixture on_init creates a namespace.

* `test/sql/order/sort_key_exceeds_statistics.test`
* `test/sql/storage/compression/dict_fsst/dict_fsst_corrupt_string_length.test`
* `test/sql/types/enum/enum_corrupt_nested_value.test`
* `test/sql/types/enum/enum_corrupt_value.test`

TPC-H dbgen / multi-table CTAS in one transaction - Iceberg REST has no atomic multi-table commit.

* `test/sql/cte/recursive_inline_blocked_source.test`
* `test/sql/tpch/dbgen_target_tables.test`
* `test/sql/tpch/dbgen_transaction.test`
* `test/sql/tpch/tpch_queries_sf.test`

Injects a failure in the native commit or WAL fsync path; the Iceberg REST commit succeeds.

* `test/sql/storage/attach/attach_invalidation_commit.test`
* `test/sql/storage/drop_commit_failure.test`
* `test/sql/storage/wal/wal_fsync_failure.test`

The fixture default schema changes the database and schema names returned by catalog introspection and SQL export.

* `test/sql/catalog/system_functions/system_catalog_scanner_functions.test`
* `test/sql/sql_export/write_statements.test`
* `test/sql/tpch/dbgen_search_path_shorthand.test`

Iceberg rejects a struct default for a list field with a cast error; the test requires DuckDB’s native struct-mapping binder message.

* `test/sql/alter/struct/add_col_struct_list_default.test`
* `test/sql/alter/struct/add_col_struct_list_default_checkpoint.test`

JSON statement execution in a separate connection cannot resolve the unqualified table in the fixture test namespace.

* `test/sql/json/test_execute_serialized_inner_statement.test`
* `test/sql/json/test_json_deserialize_invalid_shapes.test`

Requires native scan and table names or row-group and intermediate-row metrics in the profiling plan.

* `test/sql/join/runtime_filter_nested_build_scheduling.test`
* `test/sql/optimizer/interval_arithmetic_zonemap_pruning.test`

The fixture schema and native attached database resolve differently from two objects in the native default catalog.

* `test/sql/attach/attach_qualifier_schema_or_database.test`
* `test/sql/catalog/nested_schema/schema_setting_dotted_name_roundtrip.test`

An unsigned integer in JSON-backed VARIANT round-trips through Parquet VARIANT as a signed integer.

* `test/sql/function/variant/variant_structure.test`

Asserts common-subplan sharing for pragma_table_info on a native table; an Iceberg table definition produces two scans.

* `test/sql/optimizer/test_common_subplan_repeatability_system.test`

Equal output rows produce different Parquet column-chunk metadata when the source table is Iceberg instead of native DICT_FSST storage.

* `test/sql/copy/parquet/writer/parquet_write_compact_vectors.test`

Expects an Iceberg column comment in duckdb_columns(); the fixture returns NULL on both core revisions.

* `test/sql/peg_parser/escape_string.test` · old test passed

Expects an unqualified macro from a reopened native database; with the fixture search path the macro is only found under olddb.

* `test/sql/collate/collated_cast_rendering_storage.test`

Expects approximate quantile aggregation on a native table to exceed the 80 MB memory limit; the fixture query completes.

* `test/sql/aggregate/aggregates/test_approx_quantile.test` · old test passed

Iceberg stores aggregate-state values as ordinary types without the AGGREGATE_STATE alias and function metadata required by finalize/combine.

* `test/sql/aggregate/aggregate_state_export/interval_sum_export_state.test`

Parquet VARIANT cannot persist the 40-digit DECIMAL value created by this test.

* `test/sql/types/variant/variant_wide_decimal.test`

The Iceberg scan returns a shredded VARIANT vector where the native storage test requires FLAT_VECTOR.

* `test/sql/storage/types/variant/variant_shredding_long_field_names.test`

The fixture default catalog exports no t.csv at the native database export path asserted by the test.

* `test/sql/export/export_legacy_options.test` · old test failed

Upstream tests assume insertion order without ORDER BY; Iceberg returns the rows in a different order.

* `test/sql/update/test_update_from.test` · old test passed

## Re-enabled tests

These changed tests passed with their old path exclusion removed and passed again in the final fixture run.

* `test/sql/aggregate/aggregates/approx_top_k.test`
* `test/sql/join/inner/test_range_join.test`
* `test/sql/update/test_stress_update_issue_19688.test`
