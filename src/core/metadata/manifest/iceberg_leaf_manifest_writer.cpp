#include "core/metadata/manifest/iceberg_leaf_manifest_writer.hpp"

#include "common/iceberg_utils.hpp"
#include "core/metadata/manifest/iceberg_parquet_manifest_writer.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "planning/metadata_io/parquet/parquet_manifest_reader.hpp"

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
		D_ASSERT(file.tracking.IsLive());
		info.min_sequence_number = MinValue(info.min_sequence_number, *file.tracking.sequence_number);
		if (file.spec_id != ref.spec_id) {
			ref.spec_id.reset();
		}
		const bool added = file.tracking.status == IcebergTrackingStatus::ADDED;
		info.CountEntry(file.tracking.status, file.record_count);
		if (added && !ref.tracking.first_row_id) {
			ref.tracking.first_row_id = file.tracking.first_row_id;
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

optional<IcebergDataManifestRef> UpdateIcebergLeafManifest(const ParquetManifestWriteContext &write,
                                                           IcebergDataManifestRef &ref) {
	auto path = IcebergUtils::ResolveTableRelativeLocation(write.metadata.location, ref.location);
	vector<MultiFileColumnDefinition> columns;
	ParquetManifestReader reader(write.context, OpenFileInfo(path), &columns);
	// The modified entries retain the source leaf's typed statistics and partition fields.
	ParquetManifestWriteSchema schema(write.context, write.metadata, reader.header.schema_id, columns, false, true);
	ParquetManifestWriteContext leaf_write {write.context, write.copy,          write.metadata, write.snapshot,
	                                        schema,        write.created_files, write.delta};
	auto next_row_id = *ref.tracking.first_row_id;
	auto min_sequence = *write.snapshot.sequence_number;
	auto &info = ref.manifest_info;
	roaring::Roaring replaced;
	vector<BufferedManifestDataFile> modified;
	vector<IcebergTrackedDataFile> entries;
	idx_t position = 0;
	while (auto chunk = reader.ReadLeafChunk(entries)) {
		for (idx_t i = 0; i < entries.size(); i++, position++) {
			auto &file = entries[i];
			auto tracking = ref.ResolveLiveTracking(file, position, next_row_id);
			if (!tracking) {
				continue;
			}
			auto dv = leaf_write.TakeDeletionVector(file);
			if (!dv) {
				min_sequence = MinValue(min_sequence, *tracking->sequence_number);
				continue;
			}
			if (position >= MUMBLING_MAX_POSITIONS) {
				throw InvalidConfigurationException("Cannot mask entry %llu of leaf manifest '%s'", position, path);
			}
			replaced.add(NumericCast<uint32_t>(position));
			info.CountEntry(tracking->status, file.record_count, true);
			info.CountEntry(IcebergTrackingStatus::REPLACED, file.record_count);
			auto row = schema.FileRow(file.CONTENT, file);
			schema.CopyParentFields(row, *chunk, i);
			leaf_write.ModifyDataFile(*tracking, row, *dv);
			modified.push_back({std::move(row), *tracking, file.record_count, file.spec_id});
		}
	}
	if (reader.RowsRead() != NumericCast<idx_t>(ref.record_count)) {
		throw InvalidConfigurationException("Leaf manifest '%s' entry count does not match its reference", path);
	}
	if (modified.empty()) {
		return nullopt;
	}
	if (!info.dv) {
		info.dv.emplace();
	}
	*info.dv |= replaced;
	info.min_sequence_number = min_sequence;
	ref.tracking.status = IcebergTrackingStatus::MODIFIED;
	ref.tracking.modified_snapshot_id = write.snapshot.snapshot_id;
	ref.tracking.deleted_positions.reset();
	ref.tracking.replaced_positions = std::move(replaced);
	return WriteIcebergLeafManifest(leaf_write, {modified.data(), modified.size()}, *write.snapshot.first_row_id);
}

} // namespace duckdb
