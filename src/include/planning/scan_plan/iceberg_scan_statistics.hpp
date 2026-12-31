#pragma once

#include "planning/metadata_io/manifest_list/bound_iceberg_manifest_list_entry.hpp"
#include "planning/scan_plan/iceberg_scan_task.hpp"

namespace duckdb {

//! Manifest summaries for optimizer estimates and legacy manifest-list counts.
class IcebergScanStatistics {
public:
	IcebergScanStatistics(const vector<BoundIcebergManifestListEntry> &data_manifests,
	                      const vector<bool> &data_manifest_matches,
	                      const vector<BoundIcebergManifestListEntry> &delete_manifests,
	                      const vector<bool> &delete_manifest_matches);

	optional<idx_t> EstimateCardinality(idx_t parquet_rows) const;
	//! An upper bound on the rows of the scan: the data rows of the matching manifests. Deletes only remove rows.
	optional<idx_t> MaxCardinality(idx_t parquet_rows) const;
	optional<idx_t> ExactManifestListRowCount() const;
	//! Count one visible file after the planner has resolved all applicable deletes for this snapshot.
	static optional<int64_t> ExactTaskRowCount(const IcebergFileScanTask &task);

private:
	optional<idx_t> CountDataRows(idx_t parquet_rows) const;

	const vector<BoundIcebergManifestListEntry> &data_manifests;
	const vector<bool> &data_manifest_matches;
	const vector<BoundIcebergManifestListEntry> &delete_manifests;
	const vector<bool> &delete_manifest_matches;
};

} // namespace duckdb
