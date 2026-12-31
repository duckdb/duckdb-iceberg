#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "planning/scan_plan/iceberg_scan_statistics.hpp"

#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "execution/scan/iceberg_multi_file_reader.hpp"

namespace duckdb {

static constexpr idx_t MAX_ROW_COUNT = NumericLimits<int64_t>::Maximum();

static optional<idx_t> ManifestLiveRows(const IcebergManifestListEntry &entry) {
	if (auto ref = entry.GetRootReference()) {
		return ref->manifest_info.LiveRowCount();
	}
	auto &counts = entry.GetManifest().counts;
	if (!counts || !counts->added_rows_count || !counts->existing_rows_count) {
		return nullopt;
	}
	auto added = *counts->added_rows_count;
	auto existing = *counts->existing_rows_count;
	if (added > MAX_ROW_COUNT || existing > MAX_ROW_COUNT - added) {
		return nullopt;
	}
	return added + existing;
}

IcebergScanStatistics::IcebergScanStatistics(const vector<BoundIcebergManifestListEntry> &data_manifests_p,
                                             const vector<bool> &data_manifest_matches_p,
                                             const vector<BoundIcebergManifestListEntry> &delete_manifests_p,
                                             const vector<bool> &delete_manifest_matches_p)
    : data_manifests(data_manifests_p), data_manifest_matches(data_manifest_matches_p),
      delete_manifests(delete_manifests_p), delete_manifest_matches(delete_manifest_matches_p) {
	// A Parquet root and its leaves follow the Avro manifests in the view's match vector.
	D_ASSERT(data_manifests.size() <= data_manifest_matches.size());
	D_ASSERT(delete_manifests.size() == delete_manifest_matches.size());
}

optional<idx_t> IcebergScanStatistics::CountDataRows(idx_t count) const {
	for (idx_t i = 0; i < data_manifests.size(); i++) {
		if (!data_manifest_matches[i]) {
			continue;
		}
		auto rows = ManifestLiveRows(data_manifests[i].entry);
		if (!rows || *rows > MAX_ROW_COUNT - count) {
			return nullopt;
		}
		count += *rows;
	}
	return count;
}

optional<idx_t> IcebergScanStatistics::EstimateCardinality(idx_t parquet_rows) const {
	auto cardinality = CountDataRows(parquet_rows);
	if (!cardinality) {
		return nullopt;
	}
	for (idx_t i = 0; i < delete_manifests.size(); i++) {
		if (!delete_manifest_matches[i]) {
			continue;
		}
		auto rows = ManifestLiveRows(delete_manifests[i].entry);
		if (!rows) {
			return nullopt;
		}
		// Deletes can overlap, so clamp the estimate at zero.
		*cardinality -= MinValue(*cardinality, *rows);
	}
	return cardinality;
}

optional<idx_t> IcebergScanStatistics::MaxCardinality(idx_t parquet_rows) const {
	return CountDataRows(parquet_rows);
}

optional<idx_t> IcebergScanStatistics::ExactManifestListRowCount() const {
	D_ASSERT(data_manifests.size() == data_manifest_matches.size());
	for (auto matches : delete_manifest_matches) {
		if (matches) {
			return nullopt;
		}
	}
	return CountDataRows(0);
}

optional<int64_t> IcebergScanStatistics::ExactTaskRowCount(const IcebergFileScanTask &task) {
	if (!IcebergMultiFileReader::SupportsDataFileFormat(task.file_format) || task.record_count < 0) {
		return nullopt;
	}
	if (task.delete_files.empty()) {
		return task.record_count;
	}
	// One applicable DV covers all positional deletes for this file. Counts of ordinary position
	// deletes can overlap, and equality delete keys do not say how many data rows they remove.
	optional<int64_t> dv_count;
	for (auto &file : task.delete_files) {
		if (file.content != IcebergManifestEntryContentType::POSITION_DELETES) {
			return nullopt;
		}
		if (StringUtil::CIEquals(file.file_format, "parquet")) {
			continue;
		}
		// A colocated DV omits the container size. Execution opens its Puffin file to verify the blob range.
		if (dv_count || !StringUtil::CIEquals(file.file_format, "puffin") || !file.file_size_in_bytes ||
		    !file.HasValidDeletionVectorFields() || file.record_count < 0 || file.record_count > task.record_count) {
			return nullopt;
		}
		dv_count = file.record_count;
	}
	if (!dv_count) {
		return nullopt;
	}
	return task.record_count - *dv_count;
}

} // namespace duckdb
