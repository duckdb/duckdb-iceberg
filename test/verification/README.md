# Apache Iceberg verification coverage

At the pinned upstream revision, the corpus contains 155 specification cases and 10 expected snapshot scans from six Java-written tables. DuckDB passed **151 of 165** checks. The local suite already covered **55** behaviors, partially covered **65**, and had **45** for which no equivalent assertion was found. The baseline is duckdb-iceberg `6fed7e91c8`. [Pinned upstream corpus](https://github.com/apache/iceberg-verification/tree/ee87d1e8b9a24d192f7dc9e9c276622925bb7e38)

| Surface | Covered before | Partial before | Missing before | Passed | Differed |
| --- | ---: | ---: | ---: | ---: | ---: |
| partition-transforms | 23 | 35 | 17 | 75 | 0 |
| schema | 10 | 3 | 10 | 13 | 10 |
| types | 20 | 19 | 18 | 53 | 4 |
| reference-tables | 2 | 8 | 0 | 10 | 0 |

## Where the reader differs

* **Nine identifier-field checks.** Schema parsing accepts a nonexistent field, an optional field, a float, a double, a struct, and identifiers inside a list, map value, map key or optional struct. Existing ALTER tests protect identifiers on a table loaded with a valid schema. [Parser](../../src/core/metadata/schema/iceberg_table_schema.cpp) [DDL coverage][identifier DDL]
* **Required `unknown`.** The schema reader accepts an external field with `type: "unknown"` and `required: true`. The type can contain only null. Existing tests cover optional unknown fields, version restrictions and defaults. [Column decoder](../../src/core/metadata/schema/iceberg_column_definition.cpp) [Existing unknown tests][unknown]
* **Four geography checks.** The schema stores an opaque alias. It retains a bare `geography`, retains `geography(OGC:CRS84)` without the omitted algorithm, and accepts `bogus`. Upstream requires both defaults on read and rejection of the invalid algorithm. Canonical writing of bare geography and accepting/expanding the one-argument form are advisory. For the five explicit supported algorithm spellings the tests check the metadata alias and its serialization. Geography value I/O is outside these cases. [Type representation](../../src/common/iceberg_geography_type.cpp) [Upstream cases](https://github.com/apache/iceberg-verification/blob/ee87d1e8b9a24d192f7dc9e9c276622925bb7e38/table-spec/types/geospatial/cases.json)

The 11 accepted invalid schemas/types above also loaded through `iceberg_schemas` when placed in otherwise valid v3 table metadata. The 14 differences comprise 12 mandatory cases and two advisory cases.

## Coverage gained on passing cases

* **17 void-transform bindings** had no equivalent assertion. The old v1 tests exercised retired integer and string slots. The new vectors check that every input yields null and that the bound result type is one of those allowed for its source type. [Void cases](#partition-transformsvoid)
* **Parser cases** add rejection tests for missing struct, element, key and value IDs, an empty type string, an unrecognized type name and `variant(x)`. An empty nested struct and the advisory decimal spelling `decimal( 9 , 2 )` both parse successfully. [Nested cases](#typesnested) [Primitive cases](#typesprimitive) [Variant cases](#typesvariant)
* **Temporal and numeric vectors** pin negative month ordinals, leap-day boundaries, offset-equivalent instants, nanosecond precision and decimal hashing across scales. The public bucket/truncate functions and all other transform cases returned the expected values and types. [Bucket cases](#partition-transformsbucket) [Month cases](#partition-transformsmonth)
* **Eight reference scans** extend partial coverage. They compare every row and column for the nested, partitioned, deletion-vector and initial-default snapshots. [Snapshot-by-snapshot evidence](#reference-tables)

## Running and reseeding

From the extension root, build a unittest binary with Iceberg linked, then run the converted suite. The normal run exercises 149 mandatory cases. `ICEBERG_VERIFY_ALL` adds the 12 known mandatory differences and all four advisory cases. Each gets its own test file so a mismatch in one leaves the others runnable. The full run is expected to return nonzero at this revision.

```sh
make reldebug
./build/reldebug/test/unittest --test-dir . 'test/sql/local/iceberg_verification/*'
ICEBERG_VERIFY_ALL=1 ./build/reldebug/test/unittest --test-dir . --env-passthrough ICEBERG_VERIFY_ALL 'test/sql/local/iceberg_verification/*'
```

The tests run offline. The reference scans use the committed Parquet, Avro, Puffin and metadata files, the version named by the upstream index, and `allow_moved_paths=true`. Upstream intentionally leaves the first initial-default snapshot without an expected result because its historical projection is unspecified. [Upstream table scope](https://github.com/apache/iceberg-verification/blob/ee87d1e8b9a24d192f7dc9e9c276622925bb7e38/reference-tables/v3/initial-default-parquet-data/README.md)

The seeder copies the six tables and translates upstream `input`, `decoded`, `canonical` and `expected/scan.json` into committed sqllogictests. Bucket and truncate use the public SQL scalar functions. The unittest-only helper exposes the production schema decoder's ordered field tree and the production partition transform for operations without a public scalar. Expected values come from Apache's fixtures. [Seeder](seed.py) [Test adapter](../extension/iceberg_verification/iceberg_verification.cpp) [Generated SQL](../sql/local/iceberg_verification)

```sh
git clone https://github.com/apache/iceberg-verification.git /tmp/apache-iceberg-verification
git -C /tmp/apache-iceberg-verification checkout ee87d1e8b9a24d192f7dc9e9c276622925bb7e38
python3 test/verification/seed.py /tmp/apache-iceberg-verification
```

## Per-case evidence

**Covered** means an earlier assertion checks the same behavior. Equivalent data, an independently pinned hash before the bucket modulus, or complementary reader and writer checks can establish coverage. **Partial** identifies the specific edge, direction or combination the earlier tests leave open. **Missing** means the search of the extension's SQL, native and Python tests found no assertion for the rule. Links in those rows identify the nearest related tests where available. The run column gives the outcome against Apache’s expected value, independent of the prior-coverage assessment.

### partition-transforms/bucket

| Upstream case | Prior coverage | Full run | Earlier assertion or gap |
| --- | --- | --- | --- |
| [`bucket-int-100`](../sql/local/iceberg_verification/transform_bucket.test#L14) | Covered | Pass | Appendix B values are already asserted as masked hashes, with null propagation and INTEGER result. This fixture takes the same hash modulo 100. [bucket vectors] |
| [`bucket-long-100`](../sql/local/iceberg_verification/transform_bucket.test#L24) | Covered | Pass | Appendix B values are already asserted as masked hashes, with null propagation and INTEGER result. This fixture takes the same hash modulo 100. [bucket vectors] |
| [`bucket-decimal-9-2-100`](../sql/local/iceberg_verification/transform_bucket.test#L34) | Covered | Pass | Appendix B values are already asserted as masked hashes, with null propagation and INTEGER result. This fixture takes the same hash modulo 100. [bucket vectors] |
| [`bucket-decimal-10-3-100`](../sql/local/iceberg_verification/transform_bucket.test#L44) | Partial | Pass | Earlier vectors vary physical precision for 14.20. The new case hashes 1.420 at scale 3, which has the same unscaled value. [bucket vectors] |
| [`bucket-date-100`](../sql/local/iceberg_verification/transform_bucket.test#L54) | Covered | Pass | Appendix B values are already asserted as masked hashes, with null propagation and INTEGER result. This fixture takes the same hash modulo 100. [bucket vectors] |
| [`bucket-time-100`](../sql/local/iceberg_verification/transform_bucket.test#L64) | Covered | Pass | Appendix B values are already asserted as masked hashes, with null propagation and INTEGER result. This fixture takes the same hash modulo 100. [bucket vectors] |
| [`bucket-timestamp-100`](../sql/local/iceberg_verification/transform_bucket.test#L74) | Covered | Pass | Appendix B values are already asserted as masked hashes, with null propagation and INTEGER result. This fixture takes the same hash modulo 100. [bucket vectors] |
| [`bucket-timestamptz-100`](../sql/local/iceberg_verification/transform_bucket.test#L84) | Partial | Pass | Earlier offset inputs have known hashes. This case pairs them directly with the equivalent Z inputs at both precisions. [bucket vectors] |
| [`bucket-timestamp-ns-100`](../sql/local/iceberg_verification/transform_bucket.test#L94) | Partial | Pass | Prior checks cover fractional nanos and negative floor division. The new cases pair distinct nanos in one microsecond and pin an exactly representable pre-epoch microsecond. [bucket vectors] |
| [`bucket-timestamptz-ns-100`](../sql/local/iceberg_verification/transform_bucket.test#L104) | Partial | Pass | Prior checks cover fractional nanos and negative floor division. The new cases pair distinct nanos in one microsecond and pin an exactly representable pre-epoch microsecond. [bucket vectors] |
| [`bucket-string-100`](../sql/local/iceberg_verification/transform_bucket.test#L114) | Covered | Pass | Appendix B values are already asserted as masked hashes, with null propagation and INTEGER result. This fixture takes the same hash modulo 100. [bucket vectors] |
| [`bucket-uuid-100`](../sql/local/iceberg_verification/transform_bucket.test#L124) | Covered | Pass | Appendix B values are already asserted as masked hashes, with null propagation and INTEGER result. This fixture takes the same hash modulo 100. [bucket vectors] |
| [`bucket-fixed-4-100`](../sql/local/iceberg_verification/transform_bucket.test#L134) | Partial | Pass | Bucket tests pin the binary hash and exercise fixed columns in partitions. The new vector checks that same hash with an `ICEBERG_FIXED(4)` argument. [bucket vectors] [fixed DDL] |
| [`bucket-binary-100`](../sql/local/iceberg_verification/transform_bucket.test#L144) | Covered | Pass | Appendix B values are already asserted as masked hashes, with null propagation and INTEGER result. This fixture takes the same hash modulo 100. [bucket vectors] |

### partition-transforms/day

| Upstream case | Prior coverage | Full run | Earlier assertion or gap |
| --- | --- | --- | --- |
| [`day-date`](../sql/local/iceberg_verification/transform_day.test#L16) | Partial | Pass | The vector pins logical dates across two pre-epoch years and the leap-day to March transition. [null temporal] |
| [`day-timestamp`](../sql/local/iceberg_verification/transform_day.test#L26) | Partial | Pass | The vector pins logical dates across two pre-epoch years and the leap-day to March transition. [before epoch] |
| [`day-timestamptz`](../sql/local/iceberg_verification/transform_day.test#L36) | Partial | Pass | The vector pins logical dates across two pre-epoch years and the leap-day to March transition. It includes offset-equivalent instants. [UTC boundaries] |
| [`day-timestamp-ns`](../sql/local/iceberg_verification/transform_day.test#L46) | Partial | Pass | The vector pins logical dates across two pre-epoch years and the leap-day to March transition. Boundaries retain nanosecond resolution. [ns boundaries] |
| [`day-timestamptz-ns`](../sql/local/iceberg_verification/transform_day.test#L56) | Partial | Pass | The vector pins logical dates across two pre-epoch years and the leap-day to March transition. It includes offset-equivalent instants. Boundaries retain nanosecond resolution. [ns boundaries] |

### partition-transforms/hour

| Upstream case | Prior coverage | Full run | Earlier assertion or gap |
| --- | --- | --- | --- |
| [`hour-timestamp`](../sql/local/iceberg_verification/transform_hour.test#L16) | Partial | Pass | The vector checks either side of a pre-epoch hour and the leap-day to March transition. [negative hour] |
| [`hour-timestamptz`](../sql/local/iceberg_verification/transform_hour.test#L26) | Partial | Pass | The vector checks either side of a pre-epoch hour and the leap-day to March transition. It includes offset-equivalent instants. [UTC boundaries] |
| [`hour-timestamp-ns`](../sql/local/iceberg_verification/transform_hour.test#L36) | Partial | Pass | The vector checks either side of a pre-epoch hour and the leap-day to March transition. Boundaries retain nanosecond resolution. [ns boundaries] |
| [`hour-timestamptz-ns`](../sql/local/iceberg_verification/transform_hour.test#L46) | Partial | Pass | The vector checks either side of a pre-epoch hour and the leap-day to March transition. It includes offset-equivalent instants. Boundaries retain nanosecond resolution. [ns boundaries] |

### partition-transforms/identity

| Upstream case | Prior coverage | Full run | Earlier assertion or gap |
| --- | --- | --- | --- |
| [`identity-unknown`](../sql/local/iceberg_verification/transform_identity.test#L16) | Covered | Pass | The partition is an Avro null and its manifest value is NULL. [unknown partition] |
| [`identity-boolean`](../sql/local/iceberg_verification/transform_identity.test#L26) | Covered | Pass | Typed partition constants are checked against independent expected values including NULL, across pending and committed files. [identity values] |
| [`identity-int`](../sql/local/iceberg_verification/transform_identity.test#L36) | Covered | Pass | Typed partition constants are checked against independent expected values including NULL, across pending and committed files. [identity values] |
| [`identity-long`](../sql/local/iceberg_verification/transform_identity.test#L46) | Covered | Pass | Both signed BIGINT limits occur in identity scans, alongside null-aware partition-constant tests. [long extremes] [identity values] |
| [`identity-float`](../sql/local/iceberg_verification/transform_identity.test#L56) | Covered | Pass | Typed partition constants are checked against independent expected values including NULL, across pending and committed files. [identity values] |
| [`identity-double`](../sql/local/iceberg_verification/transform_identity.test#L66) | Covered | Pass | Typed partition constants are checked against independent expected values including NULL, across pending and committed files. [identity values] |
| [`identity-decimal-9-2`](../sql/local/iceberg_verification/transform_identity.test#L76) | Covered | Pass | Typed partition constants are checked against independent expected values including NULL, across pending and committed files. [identity values] |
| [`identity-date`](../sql/local/iceberg_verification/transform_identity.test#L86) | Covered | Pass | Typed partition constants are checked against independent expected values including NULL, across pending and committed files. [identity values] |
| [`identity-time`](../sql/local/iceberg_verification/transform_identity.test#L96) | Covered | Pass | Typed partition constants are checked against independent expected values including NULL, across pending and committed files. [identity values] |
| [`identity-timestamp`](../sql/local/iceberg_verification/transform_identity.test#L106) | Covered | Pass | Typed partition constants are checked against independent expected values including NULL, across pending and committed files. [identity values] |
| [`identity-timestamptz`](../sql/local/iceberg_verification/transform_identity.test#L116) | Partial | Pass | Typed constants are tested in a non-UTC session. The fixture also compares two offset spellings of the same instant. [identity values] |
| [`identity-timestamp-ns`](../sql/local/iceberg_verification/transform_identity.test#L126) | Partial | Pass | The unzoned Spark identity fixtures use whole seconds. The new check retains the last nanosecond before epoch and a sub-microsecond value. [Spark partition reads] |
| [`identity-timestamptz-ns`](../sql/local/iceberg_verification/transform_identity.test#L136) | Covered | Pass | Partition values and constants retain nanoseconds, NULL and the instant across zone offsets. [zoned nanos] |
| [`identity-string`](../sql/local/iceberg_verification/transform_identity.test#L146) | Partial | Pass | Prior constants cover empty, null and accented text. The new vector also preserves a supplementary-plane character and a CJK character together. [identity values] |
| [`identity-uuid`](../sql/local/iceberg_verification/transform_identity.test#L156) | Partial | Pass | Typed UUID constants and NULL already have checks. The all-zero UUID is now asserted as a distinct non-null identity value. [identity values] |
| [`identity-fixed-4`](../sql/local/iceberg_verification/transform_identity.test#L166) | Partial | Pass | Existing fixed partition tests exercise four bytes, binary zeroes and NULL. The new comparison checks the bound fixed length and the all-FF value. [fixed DDL] |
| [`identity-binary`](../sql/local/iceberg_verification/transform_identity.test#L176) | Covered | Pass | Typed partition constants are checked against independent expected values including NULL, across pending and committed files. [identity values] |

### partition-transforms/month

| Upstream case | Prior coverage | Full run | Earlier assertion or gap |
| --- | --- | --- | --- |
| [`month-date`](../sql/local/iceberg_verification/transform_month.test#L16) | Partial | Pass | The vector pins negative month ordinals (-12 and -13) and the leap-day to March transition. [date pruning] |
| [`month-timestamp`](../sql/local/iceberg_verification/transform_month.test#L26) | Partial | Pass | The vector pins negative month ordinals (-12 and -13) and the leap-day to March transition. [before epoch] |
| [`month-timestamptz`](../sql/local/iceberg_verification/transform_month.test#L36) | Partial | Pass | The vector pins negative month ordinals (-12 and -13) and the leap-day to March transition. It includes offset-equivalent instants. [UTC boundaries] |
| [`month-timestamp-ns`](../sql/local/iceberg_verification/transform_month.test#L46) | Partial | Pass | The vector pins negative month ordinals (-12 and -13) and the leap-day to March transition. Boundaries retain nanosecond resolution. [ns boundaries] |
| [`month-timestamptz-ns`](../sql/local/iceberg_verification/transform_month.test#L56) | Partial | Pass | The vector pins negative month ordinals (-12 and -13) and the leap-day to March transition. It includes offset-equivalent instants. Boundaries retain nanosecond resolution. [ns boundaries] |

### partition-transforms/truncate

| Upstream case | Prior coverage | Full run | Earlier assertion or gap |
| --- | --- | --- | --- |
| [`truncate-int-width-10`](../sql/local/iceberg_verification/transform_truncate.test#L14) | Covered | Pass | Integer null, result type, width multiples, and negative floor boundaries are checked directly. [truncate vectors] |
| [`truncate-long-width-10`](../sql/local/iceberg_verification/transform_truncate.test#L24) | Partial | Pass | BIGINT has null, type and representative signed values. The full exact negative multiple and neighbouring BIGINT values were only asserted on INTEGER. [truncate vectors] |
| [`truncate-decimal-9-2-width-10`](../sql/local/iceberg_verification/transform_truncate.test#L34) | Partial | Pass | Partition pruning exercises signed unscaled truncation, including 10.65 at width 50. The new assertion checks the scalar result directly, including scale and null propagation. [decimal partitions] [decimal boundaries] |
| [`truncate-decimal-9-2-width-50`](../sql/local/iceberg_verification/transform_truncate.test#L44) | Partial | Pass | Partition pruning exercises signed unscaled truncation, including 10.65 at width 50. The new assertion checks the scalar result directly, including scale and null propagation. [decimal partitions] [decimal boundaries] |
| [`truncate-string-length-3`](../sql/local/iceberg_verification/transform_truncate.test#L54) | Covered | Pass | The scalar tests separate Unicode code points from graphemes and UTF-8 bytes, with empty, short and null strings. [truncate vectors] |
| [`truncate-binary-length-3`](../sql/local/iceberg_verification/transform_truncate.test#L64) | Partial | Pass | Byte truncation and pruning on split UTF-8 prefixes exist. The new vector asserts empty, exact-width and split-code-point byte outputs together. [truncate vectors] [binary prefixes] |

### partition-transforms/void

| Upstream case | Prior coverage | Full run | Earlier assertion or gap |
| --- | --- | --- | --- |
| [`void-unknown`](../sql/local/iceberg_verification/transform_void.test#L16) | Missing | Pass | No earlier void binding and allowed-result-type assertion found for this null-only source. [retired slots] |
| [`void-boolean`](../sql/local/iceberg_verification/transform_void.test#L26) | Missing | Pass | No earlier typed void vector found for both a null and a non-null source value. [retired slots] |
| [`void-int`](../sql/local/iceberg_verification/transform_void.test#L36) | Partial | Pass | Retired integer slots are checked in v1 specs and there is an integer fallback for a missing source. The new test binds a present int source to NULL and 34. [v1 evolution] [retired slots] |
| [`void-long`](../sql/local/iceberg_verification/transform_void.test#L46) | Missing | Pass | No earlier typed void vector found for both a null and a non-null source value. [retired slots] |
| [`void-float`](../sql/local/iceberg_verification/transform_void.test#L56) | Missing | Pass | No earlier typed void vector found for both a null and a non-null source value. [retired slots] |
| [`void-double`](../sql/local/iceberg_verification/transform_void.test#L66) | Missing | Pass | No earlier typed void vector found for both a null and a non-null source value. [retired slots] |
| [`void-decimal-9-2`](../sql/local/iceberg_verification/transform_void.test#L76) | Missing | Pass | No earlier typed void vector found for both a null and a non-null source value. [retired slots] |
| [`void-date`](../sql/local/iceberg_verification/transform_void.test#L86) | Missing | Pass | No earlier typed void vector found for both a null and a non-null source value. [retired slots] |
| [`void-time`](../sql/local/iceberg_verification/transform_void.test#L96) | Missing | Pass | No earlier typed void vector found for both a null and a non-null source value. [retired slots] |
| [`void-timestamp`](../sql/local/iceberg_verification/transform_void.test#L106) | Missing | Pass | No earlier typed void vector found for both a null and a non-null source value. [retired slots] |
| [`void-timestamptz`](../sql/local/iceberg_verification/transform_void.test#L116) | Missing | Pass | No earlier typed void vector found for both a null and a non-null source value. [retired slots] |
| [`void-timestamp-ns`](../sql/local/iceberg_verification/transform_void.test#L126) | Missing | Pass | No earlier typed void vector found for both a null and a non-null source value. [retired slots] |
| [`void-timestamptz-ns`](../sql/local/iceberg_verification/transform_void.test#L136) | Missing | Pass | No earlier typed void vector found for both a null and a non-null source value. [retired slots] |
| [`void-string`](../sql/local/iceberg_verification/transform_void.test#L146) | Partial | Pass | The retired string slot has an allowed type and NULL output after dropping its source. The new test also applies void to a live non-null string. [retired slots] |
| [`void-uuid`](../sql/local/iceberg_verification/transform_void.test#L156) | Missing | Pass | No earlier typed void vector found for both a null and a non-null source value. [retired slots] |
| [`void-fixed-4`](../sql/local/iceberg_verification/transform_void.test#L166) | Missing | Pass | No earlier typed void vector found for both a null and a non-null source value. [retired slots] |
| [`void-binary`](../sql/local/iceberg_verification/transform_void.test#L176) | Missing | Pass | No earlier typed void vector found for both a null and a non-null source value. [retired slots] |
| [`void-geometry`](../sql/local/iceberg_verification/transform_void.test#L186) | Missing | Pass | No earlier void binding and allowed-result-type assertion found for this null-only source. [retired slots] |
| [`void-geography`](../sql/local/iceberg_verification/transform_void.test#L196) | Missing | Pass | No earlier void binding and allowed-result-type assertion found for this null-only source. [retired slots] |

### partition-transforms/year

| Upstream case | Prior coverage | Full run | Earlier assertion or gap |
| --- | --- | --- | --- |
| [`year-date`](../sql/local/iceberg_verification/transform_year.test#L16) | Partial | Pass | The vector pins 1968/1969, leap day 2000 and the epoch year. [year on dates] |
| [`year-timestamp`](../sql/local/iceberg_verification/transform_year.test#L26) | Partial | Pass | The vector pins 1968/1969, leap day 2000 and the epoch year. [year scan] |
| [`year-timestamptz`](../sql/local/iceberg_verification/transform_year.test#L36) | Partial | Pass | The vector pins 1968/1969, leap day 2000 and the epoch year. It includes offset-equivalent instants. [UTC boundaries] |
| [`year-timestamp-ns`](../sql/local/iceberg_verification/transform_year.test#L46) | Partial | Pass | The vector pins 1968/1969, leap day 2000 and the epoch year. Boundaries retain nanosecond resolution. [ns boundaries] |
| [`year-timestamptz-ns`](../sql/local/iceberg_verification/transform_year.test#L56) | Partial | Pass | The vector pins 1968/1969, leap day 2000 and the epoch year. It includes offset-equivalent instants. Boundaries retain nanosecond resolution. [ns boundaries] |

### schema/core

| Upstream case | Prior coverage | Full run | Earlier assertion or gap |
| --- | --- | --- | --- |
| [`flat-required-and-optional`](../sql/local/iceberg_verification/schema_core.test#L11) | Covered | Pass | Field names, IDs, logical types, required and optional flags are asserted on catalog schemas. [schema reader] [moved columns] |
| [`fields-not-in-id-order`](../sql/local/iceberg_verification/schema_core.test#L19) | Covered | Pass | A move keeps IDs while changing document and projected column order. [moved columns] [time travel] |
| [`nested-struct`](../sql/local/iceberg_verification/schema_core.test#L28) | Covered | Pass | An optional struct retains required children and their identities across a schema change. [nested flags] [nested IDs] |
| [`list-of-primitive`](../sql/local/iceberg_verification/schema_core.test#L38) | Covered | Pass | The external round trip compares the full original fields, including synthetic child IDs and optionality. [external schema] |
| [`map-of-primitive`](../sql/local/iceberg_verification/schema_core.test#L47) | Covered | Pass | The external round trip compares the full original fields, including synthetic child IDs and optionality. [external schema] |
| [`list-of-struct`](../sql/local/iceberg_verification/schema_core.test#L57) | Partial | Pass | Nested ID paths and element flags have tests. The required element struct with one required and one optional child adds a combined reader assertion. [nested IDs] [nested flags] |
| [`map-with-struct-value`](../sql/local/iceberg_verification/schema_core.test#L68) | Partial | Pass | The external map-of-struct round trip varies value and child requiredness together. The verification schema has an optional map value with a required member. [external schema] |
| [`schema-id-and-identifier-fields`](../sql/local/iceberg_verification/schema_core.test#L79) | Covered | Pass | Schema evolution preserves identifier membership and schema IDs, including multiple identifiers. [moved columns] [identifier DDL] [nested IDs] |
| [`field-doc`](../sql/local/iceberg_verification/schema_core.test#L88) | Covered | Pass | The reader distinguishes a column comment from an absent doc. [column docs] |
| [`all-primitive-types`](../sql/local/iceberg_verification/schema_core.test#L96) | Partial | Pass | Broad primitive mappings and fixed lengths are checked separately. The new case asserts the ordered IDs, flags and logical types of the complete external schema. [schema reader] [type evolution] [fixed reader] |
| [`decimal-max-precision`](../sql/local/iceberg_verification/schema_core.test#L116) | Covered | Pass | A precision-38 metadata field is decoded with its scale, including (38,10) in type evolution. [decimal reader] [type evolution] |
| [`reject-identifier-field-does-not-exist`](../sql/local/iceberg_verification/full/schema_reject_identifier_field_does_not_exist.test#L13) | Missing | **Difference** | The reader accepts an absent ID as an identifier. The earlier DDL checks start with valid identifiers. [identifier DDL] |
| [`reject-identifier-optional-field`](../sql/local/iceberg_verification/full/schema_reject_identifier_optional_field.test#L13) | Missing | **Difference** | The reader accepts an optional field as an identifier. The earlier DDL checks start with valid identifiers. [identifier DDL] |
| [`reject-identifier-double-field`](../sql/local/iceberg_verification/full/schema_reject_identifier_double_field.test#L13) | Missing | **Difference** | The reader accepts a double as an identifier. The earlier DDL checks start with valid identifiers. [identifier DDL] |
| [`reject-identifier-float-field`](../sql/local/iceberg_verification/full/schema_reject_identifier_float_field.test#L13) | Missing | **Difference** | The reader accepts a float as an identifier. The earlier DDL checks start with valid identifiers. [identifier DDL] |
| [`reject-identifier-non-primitive-field`](../sql/local/iceberg_verification/full/schema_reject_identifier_non_primitive_field.test#L13) | Missing | **Difference** | The reader accepts a struct as an identifier. The earlier DDL checks start with valid identifiers. [identifier DDL] |
| [`reject-identifier-nested-in-list`](../sql/local/iceberg_verification/full/schema_reject_identifier_nested_in_list.test#L13) | Missing | **Difference** | The reader accepts a field inside a list as an identifier. The earlier DDL checks start with valid identifiers. [identifier DDL] |
| [`reject-identifier-nested-in-map-value`](../sql/local/iceberg_verification/full/schema_reject_identifier_nested_in_map_value.test#L13) | Missing | **Difference** | The reader accepts a field inside a map value as an identifier. The earlier DDL checks start with valid identifiers. [identifier DDL] |
| [`reject-identifier-map-key`](../sql/local/iceberg_verification/full/schema_reject_identifier_map_key.test#L13) | Missing | **Difference** | The reader accepts the key of a map as an identifier. The earlier DDL checks start with valid identifiers. [identifier DDL] |
| [`identifier-nested-in-required-struct`](../sql/local/iceberg_verification/schema_core.test#L124) | Covered | Pass | External identifier fields nested in required structs are loaded and protected during ALTER. [identifier DDL] |
| [`reject-identifier-nested-in-optional-struct`](../sql/local/iceberg_verification/full/schema_reject_identifier_nested_in_optional_struct.test#L13) | Missing | **Difference** | The reader accepts a required child of an optional struct as an identifier. The earlier DDL checks start with valid identifiers. [identifier DDL] |

### schema/unknown

| Upstream case | Prior coverage | Full run | Earlier assertion or gap |
| --- | --- | --- | --- |
| [`unknown-optional`](../sql/local/iceberg_verification/schema_unknown.test#L11) | Covered | Pass | An optional unknown field survives binding and yields typed NULLs. [unknown] |
| [`reject-unknown-required`](../sql/local/iceberg_verification/full/schema_reject_unknown_required.test#L13) | Missing | **Difference** | Checked for invalid defaults and version gating. A required unknown in an external schema is accepted. [unknown] |

### types/geospatial

| Upstream case | Prior coverage | Full run | Earlier assertion or gap |
| --- | --- | --- | --- |
| [`geometry-crs84`](../sql/local/iceberg_verification/types_geospatial.test#L11) | Covered | Pass | Explicit CRS84 is retained by CTAS, and the exact Iceberg spelling is used to locate and replace it in the read-back schema. [geometry CRS] [geography alias] |
| [`geometry-srid`](../sql/local/iceberg_verification/types_geospatial.test#L18) | Missing | Pass | Earlier CRS cases use OGC identifiers. The Appendix C `srid:4326` spelling now has read and canonical-write assertions. [geometry CRS] |
| [`geometry-default-crs`](../sql/local/iceberg_verification/types_geospatial.test#L25) | Partial | Pass | CTAS checks the default CRS of a DuckDB geometry. The new input is the bare Iceberg metadata string `geometry`. [geometry CRS] |
| [`geometry-default-crs-write`](../sql/local/iceberg_verification/full/types_geometry_default_crs_write.test#L13) | Partial | Pass (advisory) | The omitted CRS is already exercised by CTAS. The new advisory case inspects the exact canonical string after reading bare `geometry`. [geometry CRS] |
| [`geography-crs84-spherical`](../sql/local/iceberg_verification/types_geospatial.test#L32) | Covered | Pass | DESCRIBE and schema read-back assert preservation of the explicit CRS84/spherical alias. [geography alias] |
| [`geography-default`](../sql/local/iceberg_verification/full/types_geography_default.test#L13) | Missing | **Difference** | Bare `geography` stays bare in the schema. No default CRS or algorithm is exposed. [geography alias] |
| [`geography-default-write`](../sql/local/iceberg_verification/full/types_geography_default_write.test#L13) | Missing | **Difference** (advisory) | The writer reproduces the bare alias. The advisory oracle expands both defaults. [geography alias] |
| [`geography-crs-only`](../sql/local/iceberg_verification/full/types_geography_crs_only.test#L13) | Missing | **Difference** (advisory) | The one-argument alias retains the CRS but omits `spherical` on read and write. This case is advisory. [geography alias] |
| [`geography-vincenty`](../sql/local/iceberg_verification/types_geospatial.test#L39) | Missing | Pass | Earlier read-back checks use spherical. The new check verifies preservation of this explicit algorithm in the type alias and its serialized spelling. [geography alias] |
| [`geography-thomas`](../sql/local/iceberg_verification/types_geospatial.test#L46) | Missing | Pass | Earlier read-back checks use spherical. The new check verifies preservation of this explicit algorithm in the type alias and its serialized spelling. [geography alias] |
| [`geography-andoyer`](../sql/local/iceberg_verification/types_geospatial.test#L53) | Missing | Pass | Earlier read-back checks use spherical. The new check verifies preservation of this explicit algorithm in the type alias and its serialized spelling. [geography alias] |
| [`geography-karney`](../sql/local/iceberg_verification/types_geospatial.test#L60) | Missing | Pass | Earlier read-back checks use spherical. The new check verifies preservation of this explicit algorithm in the type alias and its serialized spelling. [geography alias] |
| [`geography-unknown-algorithm`](../sql/local/iceberg_verification/full/types_geography_unknown_algorithm.test#L13) | Missing | **Difference** | The reader accepts `bogus` as an algorithm. The earlier test uses a valid explicit algorithm. [geography alias] |

### types/nested

| Upstream case | Prior coverage | Full run | Earlier assertion or gap |
| --- | --- | --- | --- |
| [`struct-single-field`](../sql/local/iceberg_verification/types_nested.test#L11) | Covered | Pass | Required and optional struct children survive reload with field IDs and types intact. [nested flags] [external schema] |
| [`struct-empty`](../sql/local/iceberg_verification/types_nested.test#L19) | Missing | Pass | A valid empty struct used as a field type has a distinct oracle. The baseline rejects an empty top-level table schema. [metadata validation] |
| [`struct-optional-field`](../sql/local/iceberg_verification/types_nested.test#L26) | Covered | Pass | Required and optional struct children survive reload with field IDs and types intact. [nested flags] [external schema] |
| [`list-required-element`](../sql/local/iceberg_verification/types_nested.test#L34) | Covered | Pass | External container schemas preserve IDs, logical child types and both choices of element/value requiredness. [external schema] [required children] |
| [`list-optional-element`](../sql/local/iceberg_verification/types_nested.test#L42) | Covered | Pass | External container schemas preserve IDs, logical child types and both choices of element/value requiredness. [external schema] [required children] |
| [`map-string-double`](../sql/local/iceberg_verification/types_nested.test#L50) | Covered | Pass | External container schemas preserve IDs, logical child types and both choices of element/value requiredness. [external schema] [required children] |
| [`struct-nested-list`](../sql/local/iceberg_verification/types_nested.test#L59) | Covered | Pass | The external schema includes a struct with a list field and checks its full field tree for both requiredness settings. [external schema] |
| [`struct-field-missing-id`](../sql/local/iceberg_verification/types_nested.test#L68) | Missing | Pass | The prior malformed-ID tests use supplied, invalid IDs. This case omits a required ID member from the nested type document. [metadata validation] |
| [`map-string-double-required`](../sql/local/iceberg_verification/types_nested.test#L74) | Covered | Pass | External container schemas preserve IDs, logical child types and both choices of element/value requiredness. [external schema] [required children] |
| [`list-missing-element-id`](../sql/local/iceberg_verification/types_nested.test#L83) | Missing | Pass | The prior malformed-ID tests use supplied, invalid IDs. This case omits a required ID member from the nested type document. [metadata validation] |
| [`map-missing-key-id`](../sql/local/iceberg_verification/types_nested.test#L89) | Missing | Pass | The prior malformed-ID tests use supplied, invalid IDs. This case omits a required ID member from the nested type document. [metadata validation] |
| [`map-missing-value-id`](../sql/local/iceberg_verification/types_nested.test#L95) | Missing | Pass | The prior malformed-ID tests use supplied, invalid IDs. This case omits a required ID member from the nested type document. [metadata validation] |

### types/primitive

| Upstream case | Prior coverage | Full run | Earlier assertion or gap |
| --- | --- | --- | --- |
| [`boolean`](../sql/local/iceberg_verification/types_primitive.test#L11) | Partial | Pass | Typed reads and writes exist. The conversion explicitly compares the string emitted from the parsed type byte for byte. [type evolution] |
| [`int`](../sql/local/iceberg_verification/types_primitive.test#L18) | Covered | Pass | The decoded integer and the exact Iceberg type spelling are both asserted. [schema reader] [int spelling] |
| [`long`](../sql/local/iceberg_verification/types_primitive.test#L25) | Covered | Pass | A re-emitted schema contains the exact primitive type spelling, with the matching reader type. [moved columns] [schema reader] |
| [`float`](../sql/local/iceberg_verification/types_primitive.test#L32) | Partial | Pass | Typed reads and writes exist. The conversion explicitly compares the string emitted from the parsed type byte for byte. [type evolution] |
| [`double`](../sql/local/iceberg_verification/types_primitive.test#L39) | Partial | Pass | Typed reads and writes exist. The conversion explicitly compares the string emitted from the parsed type byte for byte. [type evolution] |
| [`date`](../sql/local/iceberg_verification/types_primitive.test#L46) | Partial | Pass | Typed reads and writes exist. The conversion explicitly compares the string emitted from the parsed type byte for byte. [type evolution] |
| [`time`](../sql/local/iceberg_verification/types_primitive.test#L53) | Partial | Pass | Typed reads and writes exist. The conversion explicitly compares the string emitted from the parsed type byte for byte. [type evolution] |
| [`timestamp`](../sql/local/iceberg_verification/types_primitive.test#L60) | Partial | Pass | Typed reads and writes exist. The conversion explicitly compares the string emitted from the parsed type byte for byte. [type evolution] |
| [`timestamptz`](../sql/local/iceberg_verification/types_primitive.test#L67) | Partial | Pass | Typed reads and writes exist. The conversion explicitly compares the string emitted from the parsed type byte for byte. [type evolution] |
| [`timestamp_ns`](../sql/local/iceberg_verification/types_primitive.test#L74) | Partial | Pass | Typed reads and writes exist. The conversion explicitly compares the string emitted from the parsed type byte for byte. [type evolution] |
| [`timestamptz_ns`](../sql/local/iceberg_verification/types_primitive.test#L81) | Partial | Pass | Typed reads and writes exist. The conversion explicitly compares the string emitted from the parsed type byte for byte. [type evolution] |
| [`string`](../sql/local/iceberg_verification/types_primitive.test#L88) | Covered | Pass | A re-emitted schema contains the exact primitive type spelling, with the matching reader type. [moved columns] [schema reader] |
| [`uuid`](../sql/local/iceberg_verification/types_primitive.test#L95) | Partial | Pass | Typed reads and writes exist. The conversion explicitly compares the string emitted from the parsed type byte for byte. [type evolution] |
| [`binary`](../sql/local/iceberg_verification/types_primitive.test#L102) | Partial | Pass | Typed reads and writes exist. The conversion explicitly compares the string emitted from the parsed type byte for byte. [type evolution] |
| [`unknown`](../sql/local/iceberg_verification/types_primitive.test#L109) | Partial | Pass | The existing test checks the DuckDB null type. The conversion also checks its canonical Iceberg spelling. [unknown] |
| [`fixed-1`](../sql/local/iceberg_verification/types_primitive.test#L116) | Partial | Pass | Length preservation is exercised at several widths. The new assertions pair the decoded length with the exact serialized spelling at this width. [fixed DDL] [external schema] |
| [`fixed-16`](../sql/local/iceberg_verification/types_primitive.test#L123) | Partial | Pass | Length preservation is exercised at several widths. The new assertions pair the decoded length with the exact serialized spelling at this width. [fixed DDL] [external schema] |
| [`decimal-9-2`](../sql/local/iceberg_verification/types_primitive.test#L130) | Partial | Pass | Conventional decimal spellings are accepted. The exact spaced canonical spelling after parsing each input is new. [metadata validation] [primitive scan] |
| [`decimal-9-2-spaced`](../sql/local/iceberg_verification/types_primitive.test#L137) | Partial | Pass | Conventional decimal spellings are accepted. The exact spaced canonical spelling after parsing each input is new. [metadata validation] [primitive scan] |
| [`decimal-9-2-spaced-params`](../sql/local/iceberg_verification/full/types_decimal_9_2_spaced_params.test#L13) | Missing | Pass (advisory) | Whitespace inside both parentheses and on both sides of the comma is an advisory read case. Earlier whitespace coverage uses a space after the comma. [metadata validation] |
| [`decimal-38-0`](../sql/local/iceberg_verification/types_primitive.test#L144) | Covered | Pass | The zero-scale maximum-precision spelling is read from metadata and the logical type is exercised at that precision. [metadata validation] [decimal reader] |
| [`decimal-precision-over-38`](../sql/local/iceberg_verification/types_primitive.test#L151) | Covered | Pass | An external decimal with the corresponding malformed parameter or parameter count is rejected. [metadata validation] [decimal reader] |
| [`decimal-missing-scale`](../sql/local/iceberg_verification/types_primitive.test#L157) | Covered | Pass | An external decimal with the corresponding malformed parameter or parameter count is rejected. [metadata validation] [decimal reader] |
| [`decimal-empty-params`](../sql/local/iceberg_verification/types_primitive.test#L163) | Covered | Pass | An external decimal with the corresponding malformed parameter or parameter count is rejected. [metadata validation] [decimal reader] |
| [`decimal-non-numeric`](../sql/local/iceberg_verification/types_primitive.test#L169) | Covered | Pass | An external decimal with the corresponding malformed parameter or parameter count is rejected. [metadata validation] [decimal reader] |
| [`fixed-empty-length`](../sql/local/iceberg_verification/types_primitive.test#L175) | Covered | Pass | The metadata reader rejects empty, unclosed and nonnumeric fixed lengths. [fixed reader] |
| [`fixed-unterminated`](../sql/local/iceberg_verification/types_primitive.test#L181) | Covered | Pass | The metadata reader rejects empty, unclosed and nonnumeric fixed lengths. [fixed reader] |
| [`fixed-non-numeric`](../sql/local/iceberg_verification/types_primitive.test#L187) | Covered | Pass | The metadata reader rejects empty, unclosed and nonnumeric fixed lengths. [fixed reader] |
| [`empty-type`](../sql/local/iceberg_verification/types_primitive.test#L193) | Missing | Pass | No prior schema-reader assertion found for this invalid primitive spelling. The converted test rejects it. [metadata validation] |
| [`unknown-type-name`](../sql/local/iceberg_verification/types_primitive.test#L199) | Missing | Pass | No prior schema-reader assertion found for this invalid primitive spelling. The converted test rejects it. [metadata validation] |

### types/variant

| Upstream case | Prior coverage | Full run | Earlier assertion or gap |
| --- | --- | --- | --- |
| [`variant`](../sql/local/iceberg_verification/types_variant.test#L11) | Partial | Pass | The external schema test checks the decoded VARIANT and a list of variants. The new case also checks the canonical string. [variant reader] |
| [`variant-with-params`](../sql/local/iceberg_verification/types_variant.test#L18) | Missing | Pass | No prior rejection of parameterized variant found. [variant reader] |

### reference-tables

| Upstream case | Prior coverage | Full run | Earlier assertion or gap |
| --- | --- | --- | --- |
| [`v2/simple-append-parquet-data @ 7973649908883454602`](../sql/local/iceberg_verification/reference_tables.test#L14) | Covered | Pass | A point-in-time all-column scan returns the original v2 append. [time travel] |
| [`v2/simple-append-parquet-data @ 8192414647100221600`](../sql/local/iceberg_verification/reference_tables.test#L24) | Covered | Pass | A later full scan includes both appends, with values checked row by row. [time travel] |
| [`v2/nested-types-parquet-data @ 9153710085634724558`](../sql/local/iceberg_verification/reference_tables.test#L36) | Partial | Pass | The existing populated struct/list/map scan gains a single external oracle for null containers, empty containers, a null element and a null map value. [nested scan] |
| [`v1/partitioned-parquet-data @ 1602692989443393359`](../sql/local/iceberg_verification/reference_tables.test#L48) | Partial | Pass | Existing v1 time travel checks filtered counts and tasks. The full first identity/day snapshot is new. [v1 scans] |
| [`v1/partitioned-parquet-data @ 5699608042525680694`](../sql/local/iceberg_verification/reference_tables.test#L58) | Partial | Pass | The second v1 scan checks both disjoint partitions and every projected column by snapshot ID. [v1 scans] |
| [`v2/partitioned-parquet-data @ 464121021900750417`](../sql/local/iceberg_verification/reference_tables.test#L69) | Partial | Pass | Identity/day partition pruning and historical reads exist. The complete first snapshot of an external v2 table with this spec is new. [date pruning] [time travel] |
| [`v2/partitioned-parquet-data @ 8206603330787222691`](../sql/local/iceberg_verification/reference_tables.test#L79) | Partial | Pass | The second external snapshot adds another partition and checks the exact row multiset across both appends. [date pruning] [time travel] |
| [`v3/deletion-vector-parquet-data @ 3058094349975032504`](../sql/local/iceberg_verification/reference_tables.test#L90) | Partial | Pass | The new historical scan verifies every original row in both files before the DV exists. [DV history] [DV scan] |
| [`v3/deletion-vector-parquet-data @ 6825234479002165805`](../sql/local/iceberg_verification/reference_tables.test#L105) | Partial | Pass | DV scoping and historical reads exist. The external oracle checks the precise survivors of a non-contiguous DV and every untouched row of the second file. [DV history] [DV scan] |
| [`v3/initial-default-parquet-data @ 2708989935476517968`](../sql/local/iceberg_verification/reference_tables.test#L118) | Partial | Pass | Old rows already retain an initial default after a write-default change. This external scan combines a required and an optional initial default, a missing optional field and a later stored NULL. [defaults] [external defaults] |

[schema reader]: ../../test/sql/local/iceberg_scans/iceberg_schemas.test
[column docs]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/functions/iceberg_schemas.test
[moved columns]: ../../test/sql/local/native_catalog/move_column_native.test
[nested flags]: ../../test/sql/local/native_catalog/not_null_metadata_nested.test
[nested IDs]: ../../test/native_catalog/test_schema_field_ids.cpp
[external schema]: ../../test/python/test_schema_round_trip_on_alter.py
[required children]: ../../test/python/test_schema_round_trip.py
[identifier DDL]: ../../test/sql/local/native_catalog/alter_identifier_fields.test
[unknown]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/create/test_create_unknown_type.test
[type evolution]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/alter/alter_unknown_type.test
[primitive scan]: ../../test/sql/local/iceberg_scans/iceberg_scan.test
[decimal reader]: ../../test/sql/local/iceberg_scans/invalid_decimal_type.test
[metadata validation]: ../../test/sql/local/iceberg_scans/metadata_validation.test
[fixed reader]: ../../test/sql/local/iceberg_scans/fixed_type.test
[fixed DDL]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/create/test_create_fixed_type.test
[int spelling]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/maintenance/manifest_compaction_partition_schema.test
[long spelling]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/maintenance/rewrite_data_files_partition_schema.test
[variant reader]: ../../test/sql/local/iceberg_scans/variant_schema.test
[geometry CRS]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/create/test_create_geo.test
[geography alias]: ../../test/sql/local/native_catalog/geography_column.test
[bucket vectors]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/functions/test_iceberg_bucket.test
[truncate vectors]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/functions/test_iceberg_truncate.test
[decimal partitions]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/reads/partitioned_reads/truncate/truncate_decimal.test
[decimal boundaries]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/reads/partitioned_reads/truncate/truncate_decimal_boundaries.test
[binary prefixes]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/reads/partitioned_reads/truncate/truncate_binary.test
[identity values]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/scan_planning/scan_partition_constants_types.test
[long extremes]: ../../test/sql/local/partitioning/identity/identity_bigint.test
[unknown partition]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/insert/partitions/null_values/test_unknown_partition_avro_schema.test
[Spark partition reads]: ../../test/python/test_spark_read_partitioned_tables.py
[zoned nanos]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/partitioning/identity/identity_timestamptz_ns.test
[year on dates]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/insert/partitions/temporal/test_year_date.test
[date pruning]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/scan_planning/scan_tasks_partition_pruning.test
[null temporal]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/insert/partitions/null_values/test_null_temporal_partition.test
[year scan]: ../../test/sql/local/partitioning/year/year_timestamp.test
[before epoch]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/insert/partitions/temporal/test_timestamp_pre_epoch.test
[negative hour]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/insert/partitions/temporal/test_hour_timestamp_pre_epoch.test
[UTC boundaries]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/insert/partitions/temporal/test_timestamptz_utc.test
[ns boundaries]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/insert/partitions/temporal/test_timestamp_ns_boundary.test
[retired slots]: ../../test/sql/local/native_catalog/alter_void_partition_source.test
[v1 evolution]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/create/test_create_or_replace_v1_repeated_void.test
[time travel]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/alter/move_column/move_column_time_travel.test
[v1 scans]: ../../test/sql/local/scan_tasks_v1_partition_field_ids.test
[nested scan]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/irc_nested_types.test
[DV history]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/delete/test_deletion_vector_invalidation_versions.test
[DV scan]: ../../test/sql/local/iceberg_scans/deletion_vector_bitmap_count.test
[defaults]: ../../test/sql/local/catalog_test_config_setup/catalog_agnostic/alter/alter_default.test
[external defaults]: ../../test/sql/local/initial_default_all_types.test
