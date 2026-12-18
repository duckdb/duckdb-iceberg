#include "core/metadata/manifest/iceberg_root_manifest.hpp"

#include "duckdb/common/operator/add.hpp"

namespace duckdb {

void IcebergManifestInfo::CountEntry(IcebergTrackingStatus status, int64_t rows, bool remove) {
	auto adjust = [&](int32_t &file_count, int64_t &row_count) {
		if (rows < 0 || !TryAddOperator::Operation(file_count, remove ? -1 : 1, file_count) || file_count < 0 ||
		    !TryAddOperator::Operation(row_count, remove ? -rows : rows, row_count) || row_count < 0) {
			throw InvalidConfigurationException("Invalid file or row count in Iceberg manifest");
		}
	};
	switch (status) {
	case IcebergTrackingStatus::EXISTING:
		return adjust(existing_files_count, existing_rows_count);
	case IcebergTrackingStatus::ADDED:
		return adjust(added_files_count, added_rows_count);
	case IcebergTrackingStatus::MODIFIED:
		return adjust(modified_files_count, modified_rows_count);
	case IcebergTrackingStatus::REPLACED:
		return adjust(replaced_files_count, replaced_rows_count);
	case IcebergTrackingStatus::DELETED:
		return adjust(deleted_files_count, deleted_rows_count);
	default:
		throw InternalException("Unknown Iceberg tracking status");
	}
}

optional<int64_t> IcebergManifestInfo::LiveRowCount() const {
	int64_t rows;
	if (!TryAddOperator::Operation(added_rows_count, existing_rows_count, rows) ||
	    !TryAddOperator::Operation(rows, modified_rows_count, rows)) {
		return nullopt;
	}
	return rows;
}

optional<IcebergTracking> IcebergDataManifestRef::ResolveLiveTracking(const IcebergTrackedDataFile &file,
                                                                      idx_t position, int64_t &next_row_id) const {
	auto resolved = file.tracking;
	if (!resolved.IsLive()) {
		return nullopt;
	}
	// A masked entry consumes inherited IDs in physical file order, just as it did in the original root.
	if (!resolved.first_row_id) {
		resolved.first_row_id = next_row_id;
		if (!TryAddOperator::Operation(next_row_id, file.record_count, next_row_id)) {
			throw InvalidInputException("Inherited row ID overflows in leaf manifest '%s'", location);
		}
	}
	if (manifest_info.IsMasked(position)) {
		return nullopt;
	}
	if (resolved.status == IcebergTrackingStatus::ADDED || resolved.status == IcebergTrackingStatus::MODIFIED) {
		resolved.sequence_number = resolved.sequence_number.value_or(*tracking.sequence_number);
	}
	if (resolved.status == IcebergTrackingStatus::ADDED) {
		resolved.file_sequence_number = resolved.file_sequence_number.value_or(*tracking.sequence_number);
	}
	if (!resolved.sequence_number || !resolved.file_sequence_number) {
		throw InvalidInputException("Missing sequence number for V4 data file '%s'", file.location);
	}
	resolved.snapshot_id = resolved.snapshot_id.value_or(*tracking.snapshot_id);
	if (!resolved.snapshot_timestamp) {
		resolved.snapshot_timestamp = tracking.snapshot_timestamp;
	}
	return resolved;
}

} // namespace duckdb
