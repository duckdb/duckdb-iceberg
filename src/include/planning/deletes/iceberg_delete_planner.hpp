#pragma once

#include "iceberg_options.hpp"
#include "planning/metadata_io/manifest_list/bound_iceberg_manifest_list_entry.hpp"
#include "planning/pruning/iceberg_table_filter.hpp"

namespace duckdb {

class FileSystem;
class IcebergScanPlanProvider;
struct IcebergTableMetadata;
class IcebergTableSchema;
struct IcebergFilePruner;
struct IcebergEqualityDeleteBounds;
struct IcebergDeleteManifestHandle;
struct IcebergOptions;

struct IcebergDeletePlanningContext {
	ClientContext &context;
	FileSystem &fs;
	const string &table_path;
	const IcebergOptions &options;
	const IcebergTableMetadata &metadata;
	const IcebergTableSchema &schema;
	const IcebergTableFilters &table_filters;
	const vector<BoundIcebergManifestListEntry> &delete_manifests;
	const vector<bool> &delete_manifest_matches;
	IcebergScanPlanProvider &provider;
	bool complete_delete_files;
};

struct IcebergDeletePlanner {
	static vector<idx_t> GetDeleteManifestsForDataFile(const IcebergDeletePlanningContext &context,
	                                                   const IcebergResolvedDataFile &data);
	static bool DeleteEntryMatchesFilters(const IcebergDeletePlanningContext &context,
	                                      const IcebergDeleteManifestHandle &handle,
	                                      const IcebergManifestEntry &delete_manifest_entry);
	//! Cheap reference/provider guard, before query predicates or equality-bound decoding.
	static bool DeleteEntryMatchesDataFileReference(const IcebergDeletePlanningContext &context,
	                                                const IcebergManifestEntry &delete_manifest_entry,
	                                                const IcebergResolvedDataFile &data, bool qualify_delete_paths);
	//! Apply partition, sequence, and bounds rules after the reference/provider guard.
	static bool DeleteEntryAppliesToDataFile(const IcebergDeletePlanningContext &context,
	                                         const IcebergDeleteManifestHandle &handle,
	                                         const IcebergManifestEntry &delete_manifest_entry,
	                                         const IcebergResolvedDataFile &data,
	                                         const partition_value_map_t &data_partition_values,
	                                         optional_ptr<IcebergEqualityDeleteBounds> delete_bounds);
};

} // namespace duckdb
