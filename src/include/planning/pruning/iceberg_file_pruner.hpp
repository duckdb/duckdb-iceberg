#pragma once

#include "core/metadata/manifest/iceberg_manifest.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "planning/pruning/iceberg_predicate.hpp"
#include "planning/pruning/iceberg_table_filter.hpp"

namespace duckdb {

//! Delete-side bounds shared by all data files in one scan. An empty initialized
//! entry also caches the absence of usable statistics.
struct IcebergEqualityDeleteBounds {
	struct ColumnBounds {
		reference<const IcebergColumnDefinition> column;
		Value lower_bound;
		Value upper_bound;
		bool may_contain_null;
		bool may_contain_nan;
	};

	//! Only lazy initialization takes this lock. Columns are immutable afterwards.
	mutex lock;
	bool initialized = false;
	vector<ColumnBounds> columns;
};

struct IcebergFilePruner {
public:
	IcebergFilePruner(ClientContext &context, const IcebergTableMetadata &metadata, const IcebergTableSchema &schema,
	                  const IcebergTableFilters &table_filters)
	    : context(context), metadata(metadata), schema(schema), table_filters(table_filters) {
	}

	bool ManifestMatchesFilter(const IcebergManifestListEntry &entry) const;
	//! Inclusive test used only when enumerating files for a scan.
	bool DataFileMayMatchDisjunctions(const IcebergDataFile &data_file) const;
	//! Scans only need the inclusive answer; ROWS_MUST_MATCH is only returned when `evaluate_strict`.
	IcebergMetricsMatch FileMatchesFilter(const IcebergManifest &manifest_file,
	                                      const IcebergManifestEntry &manifest_entry,
	                                      bool evaluate_strict = false) const;
	bool DeleteManifestMatchesDataFile(const IcebergManifest &delete_manifest, const IcebergManifest &data_manifest,
	                                   const IcebergManifestEntry &data_manifest_entry) const;
	bool DeleteFileMatchesDataFile(const IcebergManifest &delete_manifest,
	                               const IcebergManifestEntry &delete_manifest_entry,
	                               const IcebergManifest &data_manifest,
	                               const IcebergManifestEntry &data_manifest_entry,
	                               const partition_value_map_t &data_partition_values,
	                               optional_ptr<IcebergEqualityDeleteBounds> delete_bounds) const;
	//! Built once per data file: every delete file considered for it is matched against the same values.
	static partition_value_map_t PartitionValueMap(const IcebergDataFile &data_file);
	//! Iceberg partition equality normalizes NaNs and distinguishes positive and negative zero.
	static bool PartitionValuesMatch(const Value &left, const Value &right);
	//! Whether any row of a data file of partition spec `spec_id`, whose partition tuple is `partition_info`, can pass
	//! the filters, judged by its partition values alone: the first test of FileMatchesFilter, for a file known only
	//! by its tuple (a scan task's partition_values). No NaN counts: an identity value is exact, and no other
	//! transform applies to a floating-point column.
	bool PartitionMatchesFilter(int32_t spec_id, const vector<IcebergPartitionInfo> &partition_info,
	                            const string &file_path) const;

private:
	bool FilePartitionMatchesFilter(const IcebergDataFile &data_file, const IcebergManifest &manifest_file,
	                                bool evaluate_strict, vector<ColumnIndex> &covered_columns) const;
	bool PartitionValuesMatchFilter(int32_t spec_id, const vector<IcebergPartitionInfo> &partition_info,
	                                const unordered_map<int32_t, int64_t> &nan_value_counts, const string &file_path,
	                                bool evaluate_strict, vector<ColumnIndex> &covered_columns) const;
	void InitializeEqualityDeleteBounds(const IcebergDataFile &delete_file, IcebergEqualityDeleteBounds &bounds) const;
	bool EqualityDeleteMatchesDataFile(const IcebergDataFile &delete_file, const IcebergDataFile &data_file,
	                                   const IcebergEqualityDeleteBounds &bounds) const;

private:
	ClientContext &context;
	const IcebergTableMetadata &metadata;
	const IcebergTableSchema &schema;
	const IcebergTableFilters &table_filters;
};

} // namespace duckdb
