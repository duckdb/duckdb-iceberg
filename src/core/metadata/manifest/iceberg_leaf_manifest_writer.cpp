#include "core/metadata/manifest/iceberg_leaf_manifest_writer.hpp"

#include "common/iceberg_utils.hpp"
#include "core/metadata/manifest/iceberg_parquet_manifest_writer.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/string_util.hpp"
#include "planning/metadata_io/manifest/iceberg_manifest_reader.hpp"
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

namespace {

// Both kinds of immutable manifest use the same physical positions, tracking counts and replacement leaf.
class LeafReplacements {
public:
	LeafReplacements(const ParquetManifestWriteContext &root, const ParquetManifestWriteSchema &schema,
	                 IcebergDataManifestRef &ref_p)
	    : write {root.context, root.copy, root.metadata, root.snapshot, schema, root.created_files, root.delta},
	      ref(ref_p), next_row_id(*ref.tracking.first_row_id), min_sequence(*root.snapshot.sequence_number) {
	}

	template <class MAKE_ROW>
	void Add(const IcebergTrackedDataFile &file, idx_t position, MAKE_ROW make_row) {
		auto tracking = ref.ResolveLiveTracking(file, position, next_row_id);
		if (!tracking) {
			return;
		}
		auto dv = write.TakeDeletionVector(file);
		if (!dv) {
			min_sequence = MinValue(min_sequence, *tracking->sequence_number);
			return;
		}
		if (position >= MUMBLING_MAX_POSITIONS) {
			throw InvalidConfigurationException("Cannot mask entry %llu of data manifest '%s'", position, ref.location);
		}
		replaced.add(NumericCast<uint32_t>(position));
		ref.manifest_info.CountEntry(tracking->status, file.record_count, true);
		ref.manifest_info.CountEntry(IcebergTrackingStatus::REPLACED, file.record_count);
		auto row = make_row();
		write.ModifyDataFile(*tracking, row, *dv);
		modified.push_back({std::move(row), *tracking, file.record_count, file.spec_id});
	}

	optional<IcebergDataManifestRef> Finish(idx_t entry_count) {
		if (entry_count != NumericCast<idx_t>(ref.record_count)) {
			throw InvalidConfigurationException("Data manifest '%s' entry count does not match its reference",
			                                    ref.location);
		}
		if (modified.empty()) {
			return nullopt;
		}
		auto &info = ref.manifest_info;
		if (!info.dv) {
			info.dv.emplace();
		}
		*info.dv |= replaced;
		info.min_sequence_number = min_sequence;
		ref.tracking.status = IcebergTrackingStatus::MODIFIED;
		ref.tracking.modified_snapshot_id = write.snapshot.snapshot_id;
		ref.tracking.deleted_positions.reset();
		ref.tracking.replaced_positions = std::move(replaced);
		return WriteIcebergLeafManifest(write, {modified.data(), modified.size()}, *write.snapshot.first_row_id);
	}

private:
	ParquetManifestWriteContext write;
	IcebergDataManifestRef &ref;
	int64_t next_row_id;
	int64_t min_sequence;
	roaring::Roaring replaced;
	vector<BufferedManifestDataFile> modified;
};

optional<IcebergDataManifestRef> UpdateAvroDataManifest(const ParquetManifestWriteContext &write,
                                                        IcebergDataManifestRef &ref) {
	auto descriptor = IcebergManifestFile::FromRootReference(write.metadata.location, write.metadata,
	                                                         make_shared_ptr<IcebergManifestRef>(ref),
	                                                         IcebergManifestContentType::DATA);
	auto manifest = manifest_file::ManifestReader::ReadManifest(
	    descriptor, write.metadata, {&write.snapshot, write.schema.schema_id}, write.context);
	auto &spec = write.metadata.partition_specs.at(manifest.manifest_metadata->partition_spec_id);
	// Avro bounds are binary and refer to the original file. The replacement omits optional content stats.
	ParquetManifestWriteOptions options;
	options.write_deletion_vectors = true;
	options.legacy_data_spec = &spec;
	ParquetManifestWriteSchema schema(write.context, write.metadata, write.schema.schema_id, {}, options);
	LeafReplacements replacements(write, schema, ref);
	idx_t position = 0;
	if (!manifest.HasManifestEntries()) {
		return replacements.Finish(0);
	}
	for (const auto &entry : manifest.GetManifestEntries()) {
		write.context.InterruptCheck();
		const auto &data = entry.data_file;
		if (data.content != IcebergManifestEntryContentType::DATA) {
			throw InvalidConfigurationException("Avro data manifest '%s' contains a delete file", ref.location);
		}
		IcebergTrackedDataFile file;
		file.location = IcebergUtils::RelativizeLocation(write.metadata.location, data.file_path);
		file.record_count = data.record_count;
		if (spec.IsPartitioned()) {
			file.spec_id = spec.spec_id;
		}
		// The three Avro status codes have the same meaning in V4. Preserve nulls for inheritance.
		file.tracking.status = static_cast<IcebergTrackingStatus>(entry.status);
		file.tracking.snapshot_id = entry.GetSnapshotId(descriptor);
		file.tracking.sequence_number = entry.ExplicitSequenceNumber();
		file.tracking.file_sequence_number = entry.ExplicitFileSequenceNumber();
		if (data.HasFirstRowId()) {
			file.tracking.first_row_id = data.GetFirstRowId();
		}
		replacements.Add(file, position++, [&] {
			if (data.has_key_metadata) {
				throw NotImplementedException("V4 DELETE of encrypted data file '%s' is not supported", data.file_path);
			}
			file.file_format = StringUtil::Lower(data.file_format);
			file.file_size_in_bytes = data.file_size_in_bytes;
			file.sort_order_id = data.sort_order_id;
			if (!data.split_offsets.empty()) {
				file.split_offsets = data.split_offsets;
			}
			if (file.spec_id) {
				file.partition = data.partition_info;
			}
			return schema.FileRow(file.CONTENT, file);
		});
	}
	return replacements.Finish(position);
}

} // namespace

optional<IcebergDataManifestRef> UpdateIcebergLeafManifest(const ParquetManifestWriteContext &write,
                                                           IcebergDataManifestRef &ref) {
	if (!std::holds_alternative<IcebergLeafManifestRef>(ref.target)) {
		return UpdateAvroDataManifest(write, ref);
	}
	auto path = IcebergUtils::ResolveTableRelativeLocation(write.metadata.location, ref.location);
	vector<MultiFileColumnDefinition> columns;
	ParquetManifestReader reader(write.context, OpenFileInfo(path), &columns);
	ParquetManifestWriteOptions options;
	options.write_deletion_vectors = true;
	ParquetManifestWriteSchema schema(write.context, write.metadata, reader.header.schema_id, columns, options);
	LeafReplacements replacements(write, schema, ref);
	vector<IcebergTrackedDataFile> entries;
	idx_t position = 0;
	while (auto chunk = reader.ReadLeafChunk(entries)) {
		for (idx_t i = 0; i < entries.size(); i++) {
			auto &file = entries[i];
			replacements.Add(file, position++, [&] {
				auto row = schema.FileRow(file.CONTENT, file);
				schema.CopyParentFields(row, *chunk, i);
				return row;
			});
		}
	}
	return replacements.Finish(position);
}

} // namespace duckdb
