#include "planning/deletes/iceberg_delete_planner.hpp"

#include "core/metadata/iceberg_table_metadata.hpp"
#include "planning/pruning/iceberg_file_pruner.hpp"
#include "planning/scan_plan/iceberg_scan_plan_provider.hpp"

namespace duckdb {

vector<idx_t> IcebergDeletePlanner::GetDeleteManifestsForDataFile(const IcebergDeletePlanningContext &context,
                                                                  const IcebergResolvedDataFile &data) {
	vector<idx_t> result;
	auto file_pruner = IcebergFilePruner(context.context, context.metadata, context.schema, context.table_filters);
	for (idx_t manifest_idx = 0; manifest_idx < context.delete_manifests.size(); manifest_idx++) {
		if (!context.delete_manifest_matches[manifest_idx]) {
			continue;
		}
		auto &entry = context.delete_manifests[manifest_idx].entry;
		if (!file_pruner.DeleteManifestMatchesDataFile(entry, data)) {
			continue;
		}
		result.push_back(manifest_idx);
	}
	return result;
}

bool IcebergDeletePlanner::DeleteEntryMatchesFilters(const IcebergDeletePlanningContext &context,
                                                     const IcebergDeleteManifestHandle &handle,
                                                     const IcebergManifestEntry &delete_manifest_entry) {
	if (!context.delete_manifest_matches[handle.manifest_idx]) {
		return false;
	}
	if (!context.table_filters.HasFilters()) {
		return true;
	}
	// Coverage is irrelevant for delete files; only a proven non-match can exclude one.
	return IcebergFilePruner(context.context, context.metadata, context.schema, context.table_filters)
	           .FileMatchesFilter(handle.index->PartitionSpecId(), delete_manifest_entry.data_file) !=
	       IcebergMetricsMatch::ROWS_CANNOT_MATCH;
}

bool IcebergDeletePlanner::DeleteEntryMatchesDataFileReference(const IcebergDeletePlanningContext &context,
                                                               const IcebergManifestEntry &delete_manifest_entry,
                                                               const IcebergResolvedDataFile &data,
                                                               bool qualify_delete_paths) {
	auto &delete_file = delete_manifest_entry.data_file;
	// Reads can use the colocated vector alone. A writer also needs any file-scoped position deletes it retires.
	if (!context.complete_delete_files && data.deletion_vector &&
	    delete_file.content == IcebergManifestEntryContentType::POSITION_DELETES && !delete_file.IsDeletionVector()) {
		return false;
	}
	// The shared index groups by qualified path. Only a historical snapshot needs a stricter comparison.
	if (!qualify_delete_paths) {
		auto referenced = delete_file.SingleReferencedDataFile();
		if (referenced && *referenced != data.file.file_path) {
			return false;
		}
	}
	return context.provider.DeleteFileAppliesToDataFile(data.file.file_path,
	                                                    {delete_file.file_path, delete_file.content_offset});
}

bool IcebergDeletePlanner::DeleteEntryAppliesToDataFile(const IcebergDeletePlanningContext &context,
                                                        const IcebergDeleteManifestHandle &handle,
                                                        const IcebergManifestEntry &delete_manifest_entry,
                                                        const IcebergResolvedDataFile &data,
                                                        const partition_value_map_t &data_partition_values,
                                                        optional_ptr<IcebergEqualityDeleteBounds> delete_bounds) {
	auto &delete_manifest = context.delete_manifests[handle.manifest_idx].entry.GetManifest();
	return IcebergFilePruner(context.context, context.metadata, context.schema, context.table_filters)
	    .DeleteFileMatchesDataFile(delete_manifest_entry.data_file, handle.index->PartitionSpecId(),
	                               delete_manifest_entry.TryGetSequenceNumber(delete_manifest), data.file,
	                               data.partition_spec_id, data.sequence_number, data_partition_values, delete_bounds,
	                               true /* reference_checked */);
}

} // namespace duckdb
