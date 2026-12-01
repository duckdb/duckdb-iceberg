#pragma once

#include "core/deletes/iceberg_delete_file.hpp"
#include "planning/metadata_io/manifest_list/bound_iceberg_manifest_list_entry.hpp"
#include "planning/scan_plan/iceberg_scan_task.hpp"

namespace duckdb {

//! Count policy for a pruned manifest view. Does not load manifests or advance scan cursors.
//! Estimates may account for delete counts; exact counts require no matching delete manifests. A scan whose only
//! deletes are deletion vectors counts exactly in IcebergScanPlanner, which reads the entries of those manifests.
class IcebergScanStatistics {
public:
	IcebergScanStatistics(const vector<BoundIcebergManifestListEntry> &data_manifests,
	                      const vector<bool> &data_manifest_matches,
	                      const vector<BoundIcebergManifestListEntry> &delete_manifests,
	                      const vector<bool> &delete_manifest_matches);

	optional<idx_t> EstimateCardinality() const;
	optional<idx_t> ExactRowCount() const;

	//! The rows a data file has left once the deletes that apply to it are taken off, when the deletes are a single
	//! deletion vector (or none): its record count is the number of rows it removes. A position delete file can repeat
	//! a position and an equality delete file removes rows by value, so with those the rows are unknown.
	//! This is exact, unlike the estimate of the scan task rows (EstimateTaskRows), which clamps a deletion vector
	//! that claims too many rows and goes on: a count that is served from the manifests has to refuse instead.
	static optional<idx_t> RowsAfterDeletionVector(const IcebergDataFileDescriptor &file,
	                                               const vector<IcebergDeleteFile> &delete_files);

private:
	optional<idx_t> CountDataRows() const;

	const vector<BoundIcebergManifestListEntry> &data_manifests;
	const vector<bool> &data_manifest_matches;
	const vector<BoundIcebergManifestListEntry> &delete_manifests;
	const vector<bool> &delete_manifest_matches;
};

} // namespace duckdb
