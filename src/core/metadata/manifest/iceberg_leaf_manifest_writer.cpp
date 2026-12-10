#include "core/metadata/manifest/iceberg_leaf_manifest_writer.hpp"

#include "common/iceberg_utils.hpp"
#include "core/metadata/manifest/iceberg_parquet_manifest_writer.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/types/uuid.hpp"

namespace duckdb {

IcebergDataManifestRef WriteIcebergLeafManifest(const ParquetManifestWriteContext &write,
                                                array_ptr<BufferedManifestDataFile> files, int64_t first_new_row_id) {
	if (files.empty() || files.size() > MUMBLING_MAX_POSITIONS) {
		throw InternalException("Iceberg leaf manifest must contain between 1 and %d entries", MUMBLING_MAX_POSITIONS);
	}
	auto &fs = FileSystem::GetFileSystem(write.context);
	auto path = fs.JoinPath(write.metadata.GetMetadataPath(fs),
	                        "leaf-" + UUID::ToString(UUID::GenerateRandomUUID()) + ".parquet");
	ParquetManifestWriter leaf(write, path, ParquetManifestKind::LEAF);
	IcebergDataManifestRef ref;
	ref.target = IcebergLeafManifestRef {};
	ref.spec_id = files[0].spec_id;
	auto &info = ref.manifest_info;
	info.min_sequence_number = *files[0].tracking.sequence_number;
	// Newly added entries inherit their sequences and row IDs from the leaf reference.
	IcebergTracking inherited;
	inherited.status = IcebergTrackingStatus::ADDED;
	inherited.snapshot_id = write.snapshot.snapshot_id;
	for (auto &file : files) {
		info.min_sequence_number = MinValue(info.min_sequence_number, *file.tracking.sequence_number);
		if (file.spec_id != ref.spec_id) {
			ref.spec_id.reset();
		}
		const bool added = file.tracking.status == IcebergTrackingStatus::ADDED;
		D_ASSERT(added || file.tracking.status == IcebergTrackingStatus::EXISTING);
		auto &rows = added ? info.added_rows_count : info.existing_rows_count;
		D_ASSERT(file.record_count >= 0);
		if (!TryAddOperator::Operation(rows, file.record_count, rows)) {
			throw InvalidConfigurationException("Iceberg leaf manifest row count overflow");
		}
		if (added) {
			info.added_files_count++;
			if (!ref.tracking.first_row_id) {
				ref.tracking.first_row_id = file.tracking.first_row_id;
			}
		} else {
			info.existing_files_count++;
		}
		leaf.Append(std::move(file.row), added ? inherited : file.tracking);
	}
	ref.file_size_in_bytes = leaf.Finish();
	ref.file_format = "parquet";
	ref.location = IcebergUtils::RelativizeLocation(write.metadata.location, path);
	ref.record_count = NumericCast<int64_t>(files.size());
	ref.tracking.status = IcebergTrackingStatus::ADDED;
	ref.tracking.snapshot_id = write.snapshot.snapshot_id;
	ref.tracking.sequence_number = write.snapshot.sequence_number;
	ref.tracking.file_sequence_number = write.snapshot.sequence_number;
	// A leaf of existing files consumes no new IDs. All of its entries carry explicit identities.
	if (!ref.tracking.first_row_id) {
		ref.tracking.first_row_id = first_new_row_id;
	}
	return ref;
}

} // namespace duckdb
