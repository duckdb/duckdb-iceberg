#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/named_parameter_map.hpp"
#include "planning/snapshot/iceberg_snapshot_lookup.hpp"

namespace duckdb {

static constexpr const char *VERSION_GUESSING_CONFIG_VARIABLE = "unsafe_enable_version_guessing";
static constexpr const char *ENABLE_MANIFEST_CACHE_CONFIG_VARIABLE = "iceberg_enable_manifest_cache";

// The Iceberg format version used when creating a new table without an explicit
// 'format-version' property. Valid values are 2 and 3. Version 1 is not supported
// for writing (NotImplementedException); anything outside [2, 3] is rejected
// (InvalidConfigurationException).
static constexpr const char *DEFAULT_FORMAT_VERSION_CONFIG_VARIABLE = "iceberg_default_format_version";
static constexpr uint64_t DEFAULT_ICEBERG_FORMAT_VERSION = 2;
// The highest Iceberg format version this extension can read and write
static constexpr int32_t MAX_ICEBERG_FORMAT_VERSION = 3;

static constexpr const char *METADATA_LOG_CLOCK_SKEW_CONFIG_VARIABLE = "iceberg_metadata_log_clock_skew_ms";
static constexpr int64_t DEFAULT_METADATA_LOG_CLOCK_SKEW_MS = 0;

// The number of manifest entries a manifest-list count may reserve up front for a single manifest
static constexpr const char *MAX_RESERVED_MANIFEST_ENTRIES_CONFIG_VARIABLE = "iceberg_max_reserved_manifest_entries";
static constexpr uint64_t DEFAULT_MAX_RESERVED_MANIFEST_ENTRIES = 1000000;
static constexpr uint64_t MAX_MAX_RESERVED_MANIFEST_ENTRIES = 100000000;

// Controls whether eligible iceberg_scan_tasks descriptor lists share one Parquet
// multi-file executor. Lists with equality deletes or distinct residual filters
// retain one-task-at-a-time execution.
static constexpr const char *ENABLE_MULTI_FILE_SCAN_TASKS_CONFIG_VARIABLE = "iceberg_enable_multi_file_scan_tasks";
static constexpr bool DEFAULT_ENABLE_MULTI_FILE_SCAN_TASKS = true;

// Controls metadata-only execution for ordinary iceberg_scan data files whose requested columns are all identity
// partition constants and whose manifest record counts need no delete adjustment.
static constexpr const char *ENABLE_METADATA_ONLY_SCANS_CONFIG_VARIABLE = "iceberg_enable_metadata_only_scans";
static constexpr bool DEFAULT_ENABLE_METADATA_ONLY_SCANS = true;

// Operational kill switch for statement-local copies of catalog-backed Iceberg scans.
static constexpr const char *ENABLE_SCAN_SERIALIZATION_CONFIG_VARIABLE = "iceberg_enable_scan_serialization";
static constexpr bool DEFAULT_ENABLE_SCAN_SERIALIZATION = true;
// Whether a scan gives the optimizer the distinct counts recorded in the table's statistics files.
static constexpr const char *ENABLE_TABLE_STATISTICS_CONFIG_VARIABLE = "iceberg_enable_table_statistics";
static constexpr bool DEFAULT_ENABLE_TABLE_STATISTICS = true;
// Which rows INSERT OVERWRITE replaces: 'static' or 'dynamic'.
static constexpr const char *PARTITION_OVERWRITE_MODE_CONFIG_VARIABLE = "iceberg_partition_overwrite_mode";

// Controls structural Puffin footer verification for deletion-vector files. When skipping is
// enabled the deletion vector is read by the manifest's offset and length, which permits
// reading Delta deletion-vector files referenced by UniForm and legacy DuckDB bare-blob files.
static constexpr const char *SKIP_PUFFIN_VERIFICATION_CONFIG_VARIABLE = "iceberg_unsafe_skip_puffin_verification";
static constexpr bool DEFAULT_SKIP_PUFFIN_VERIFICATION = true;

// When this is true, a DELETE on a v2, v3 Iceberg table whose WHERE clause is a pure
// conjunction of equality predicates writes an Iceberg equality-delete file instead
// of a positional delete (v2) or deletion vector (v3). This exists only to exercise
// the equality-delete read path.
static constexpr const char *ENABLE_EQUALITY_DELETES_CONFIG_VARIABLE = "__iceberg_unsafe_enable_equality_deletes";

static constexpr const char *UNSAFE_STRUCT_NULL_DEFAULT_INTERP_CONFIG_VARIABLE =
    "__iceberg_unsafe_struct_null_default_interp";

// Explicit '?' opts into version guessing for one call. Omitted versions require
// unsafe_enable_version_guessing before globbing. The lexicographically greatest
// metadata filename is selected, which may violate ACID constraints.
static string UNKNOWN_TABLE_VERSION = "?";

// First arg is version string, arg is either empty or ".gz" if gzip
// Allows for both "v###.gz.metadata.json" and "###.metadata.json" styles
static string DEFAULT_TABLE_VERSION_FORMAT = "v%s%s.metadata.json,%s%s.metadata.json";

// This isn't explicitly in the standard, but is a commonly used technique
static string DEFAULT_VERSION_HINT_FILE = "version-hint.text";

// By default we will use the unknown version behavior mentioned above
static string DEFAULT_TABLE_VERSION = UNKNOWN_TABLE_VERSION;

struct IcebergOptions {
public:
	IcebergOptions();
	IcebergOptions(named_argument_map_t &named_parameters);
	IcebergOptions(const IcebergOptions &) = default;
	IcebergOptions &operator=(const IcebergOptions &other);

public:
	bool allow_moved_paths = false;
	string metadata_compression_codec = "none";
	bool infer_schema = true;
	string table_version = DEFAULT_TABLE_VERSION;
	bool version_explicitly_set = false;
	string version_name_format = DEFAULT_TABLE_VERSION_FORMAT;

	optional<IcebergSnapshotLookup> snapshot_lookup;
};

} // namespace duckdb
