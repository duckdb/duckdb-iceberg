#include "duckdb/function/copy_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "storage/metadata/mumbling_bitmap.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "storage/metadata/iceberg_table_metadata_io.hpp"
#include "common/iceberg_location.hpp"
#include "storage/metadata/parquet/iceberg_root_manifest_writer.hpp"

#include "common/iceberg_utils.hpp"
#include "storage/metadata/parquet/iceberg_leaf_manifest_writer.hpp"
#include "storage/metadata/parquet/iceberg_parquet_manifest_writer.hpp"
#include "iceberg_options.hpp"
#include "storage/metadata/parquet/parquet_manifest_reader.hpp"

namespace duckdb {

using namespace tracked_file;

namespace {

template <class REF>
void CarryManifest(const ParquetManifestWriteContext &write, ParquetManifestWriter &root, REF &entry,
                   vector<Value> row) {
	const auto &delta = write.delta;
	if (delta.updated_leaves && !delta.updated_leaves->count(entry.location)) {
		root.Append(std::move(row), entry.tracking);
		return;
	}
	bool modified = false;
	if constexpr (REF::CONTENT == DATA_MANIFEST) {
		if (!delta.deletion_vectors.empty()) {
			auto replacement = UpdateIcebergLeafManifest(write, entry);
			if (replacement) {
				root.Append(
				    write.schema.NewManifestRow(DATA_MANIFEST, *replacement, replacement->GetManifestFormatVersion()),
				    replacement->tracking);
				modified = true;
			}
		}
	} else {
		modified = UpdateIcebergDeleteManifest(write, entry);
	}
	if (modified) {
		write.schema.SetManifestInfo(row, entry.manifest_info, entry.GetManifestFormatVersion());
		write.schema.ClearTightStats(row);
	}
	root.Append(std::move(row), entry.tracking, modified ? &entry.tracking : nullptr);
}

template <class REF>
void WriteLegacyManifest(const ParquetManifestWriteContext &write, ParquetManifestWriter &root,
                         const IcebergManifestListEntry &manifest, timestamp_tz_t parent_timestamp) {
	const auto &file = manifest.GetFile();
	if (file.manifest_length < 0 || file.sequence_number < 0 || file.min_sequence_number.value_or(0) < 0) {
		throw InvalidConfigurationException("Invalid length or sequence number on manifest '%s'", file.manifest_path);
	}
	REF ref;
	ref.location = IcebergLocation::RelativizeLocation(write.metadata.location, file.manifest_path);
	ref.file_format = "avro";
	ref.file_size_in_bytes = file.manifest_length;
	if (ref.file_size_in_bytes == 0) {
		// V1 snapshots can embed just a list of manifest paths.
		ref.file_size_in_bytes = FileSystem::GetFileSystem(write.context)
		                             .OpenFile(file.manifest_path, FileFlags::FILE_FLAGS_READ)
		                             ->GetFileSize();
	}
	ref.record_count = NumericCast<int64_t>(*file.DeclaredEntryCount());
	ref.spec_id = manifest.manifest_metadata ? manifest.manifest_metadata->partition_spec_id : file.partition_spec_id;
	ref.tracking.snapshot_id = file.added_snapshot_id;
	ref.tracking.sequence_number = file.sequence_number;
	ref.tracking.file_sequence_number = file.sequence_number;
	// Pre-v4 manifests have no tracking timestamp. Iceberg uses the parent snapshot's commit time on upgrade.
	ref.tracking.snapshot_timestamp = parent_timestamp;
	if constexpr (REF::CONTENT == DATA_MANIFEST) {
		ref.tracking.first_row_id = file.first_row_id;
	}
	const auto &counts = *file.counts;
	auto &info = ref.manifest_info;
	info.added_files_count = NumericCast<int32_t>(*counts.added_files_count);
	info.existing_files_count = NumericCast<int32_t>(*counts.existing_files_count);
	info.deleted_files_count = NumericCast<int32_t>(*counts.deleted_files_count);
	info.added_rows_count = NumericCast<int64_t>(*counts.added_rows_count);
	info.existing_rows_count = NumericCast<int64_t>(*counts.existing_rows_count);
	info.deleted_rows_count = NumericCast<int64_t>(*counts.deleted_rows_count);
	info.min_sequence_number = file.min_sequence_number.value_or(0);
	auto row = write.schema.NewManifestRow(REF::CONTENT, ref, ref.GetManifestFormatVersion(), file.key_metadata);
	if (!file.key_metadata.IsNull()) {
		auto &key = StringValue::Get(file.key_metadata);
		ref.key_metadata.emplace(key.begin(), key.end());
	}
	CarryManifest(write, root, ref, std::move(row));
}

void FlushLeaves(const ParquetManifestWriteContext &write, ParquetManifestWriter &root,
                 vector<BufferedManifestDataFile> &pending, int64_t first_new_row_id) {
	for (idx_t start = 0; start < pending.size();) {
		// Every physical entry must be addressable by a future manifest DV.
		auto count = MinValue<idx_t>(pending.size() - start, MUMBLING_MAX_POSITIONS);
		auto ref = WriteIcebergLeafManifest(write, {&pending[start], count}, first_new_row_id);
		root.Append(write.schema.NewManifestRow(ref.CONTENT, ref, ref.GetManifestFormatVersion()), ref.tracking);
		start += count;
	}
	pending.clear();
}

void UpdateInlineDeletionVector(const ParquetManifestWriteContext &write, ParquetManifestWriter &root,
                                IcebergTrackedDataFile &file, vector<Value> &row) {
	auto &tracking = file.tracking;
	if (auto dv = write.TakeDeletionVector(file)) {
		auto replaced = tracking;
		replaced.status = IcebergTrackingStatus::REPLACED;
		replaced.snapshot_id = write.snapshot.snapshot_id;
		root.Append(row, replaced);
		write.ModifyDataFile(tracking, row, *dv);
	}
}

} // namespace

int64_t WriteIcebergRootManifest(ClientContext &context, CopyFunction &copy, const string &path,
                                 const IcebergTableMetadata &metadata, IcebergSnapshot &snapshot,
                                 optional_ptr<const IcebergSnapshot> parent,
                                 const vector<IcebergManifestListEntry> &manifests,
                                 const vector<IcebergTrackedDataFile> &files, IcebergRowDelta &delta,
                                 vector<string> &created_metadata_files) {
	unique_ptr<ParquetManifestReader> reader;
	vector<MultiFileColumnDefinition> parent_columns;
	optional<timestamp_tz_t> parent_timestamp;
	if (parent) {
		parent_timestamp = timestamp_tz_t(Timestamp::FromEpochMs(parent->timestamp_ms.value));
	}
	if (parent && parent->root_manifest) {
		auto &ref = *parent->root_manifest;
		if (ref.key_id) {
			throw NotImplementedException("Encrypted Iceberg root manifests are not supported");
		}
		reader = make_uniq<ParquetManifestReader>(
		    context, OpenFileInfo(IcebergLocation::ResolveTableRelativeLocation(metadata.location, ref.location)),
		    &parent_columns);
		metadata.GetSchemaFromId(reader->header.schema_id);
	}
	ParquetManifestWriteOptions options;
	options.has_legacy_manifests = !manifests.empty();
	options.write_deletion_vectors = !delta.deletion_vectors.empty();
	options.write_manifest_masks =
	    options.write_deletion_vectors && (!delta.updated_leaves || !delta.updated_leaves->empty());
	ParquetManifestWriteSchema schema(context, metadata, snapshot.GetSchemaId(), parent_columns, options);
	auto &fs = FileSystem::GetFileSystem(context);
	if (!fs.IsRemoteFile(path)) {
		fs.CreateDirectoriesRecursive(IcebergTableMetadataIO::GetMetadataPath(metadata, fs));
	}
	ParquetManifestWriteContext write {context, copy, metadata, snapshot, schema, created_metadata_files, delta};
	ParquetManifestWriter root(write, path, ParquetManifestKind::ROOT);
	Value setting;
	auto max_inline = DEFAULT_ROOT_MANIFEST_MAX_INLINED_DATA_FILES;
	if (context.TryGetCurrentSetting(ROOT_MANIFEST_MAX_INLINED_DATA_FILES, setting) && !setting.IsNull()) {
		max_inline = setting.GetValue<uint64_t>();
	}
	const auto group_size = max_inline ? max_inline : DEFAULT_ROOT_MANIFEST_MAX_INLINED_DATA_FILES;
	const auto first_new_id = files.empty() ? *snapshot.first_row_id : *files.front().tracking.first_row_id;
	vector<BufferedManifestDataFile> pending;
	auto append_data = [&](const auto &file, vector<Value> row) {
		if (pending.size() == group_size) {
			FlushLeaves(write, root, pending, first_new_id);
		}
		pending.push_back({std::move(row), file.tracking, file.record_count, file.spec_id});
	};
	if (reader) {
		vector<IcebergTrackedFile> entries;
		while (auto chunk = reader->ReadRootChunk(entries)) {
			for (idx_t i = 0; i < entries.size(); i++) {
				std::visit(
				    [&](auto &entry) {
					    auto &tracking = entry.tracking;
					    if (!tracking.IsLive()) {
						    return;
					    }
					    // Materialize the inherited timestamp before moving the entry to a different root or leaf.
					    if (!tracking.snapshot_timestamp) {
						    tracking.snapshot_timestamp = parent_timestamp;
					    }
					    tracking.status = IcebergTrackingStatus::EXISTING;
					    auto row = schema.FileRow(entry.CONTENT, entry);
					    schema.CopyParentFields(row, *chunk, i);
					    if constexpr (std::decay_t<decltype(entry)>::CONTENT == DATA) {
						    UpdateInlineDeletionVector(write, root, entry, row);
						    if (snapshot.operation == IcebergSnapshotOperationType::DELETE) {
							    root.Append(std::move(row), tracking);
						    } else {
							    append_data(entry, std::move(row));
						    }
					    } else {
						    CarryManifest(write, root, entry, std::move(row));
					    }
				    },
				    entries[i]);
			}
		}
	}
	for (const auto &manifest : manifests) {
		if (manifest.GetFile().content == IcebergManifestContentType::DATA) {
			WriteLegacyManifest<IcebergDataManifestRef>(write, root, manifest, parent_timestamp.value());
		} else {
			WriteLegacyManifest<IcebergDeleteManifestRef>(write, root, manifest, parent_timestamp.value());
		}
	}
	if (!delta.deletion_vectors.empty()) {
		throw InvalidConfigurationException(
		    "Could not find a live V4 manifest entry for the new deletion vector on '%s'",
		    delta.deletion_vectors.begin()->first);
	}
	if (!delta.superseded_files.empty()) {
		throw InvalidConfigurationException("Could not find a live V4 manifest entry for superseded delete file '%s'",
		                                    delta.superseded_files.begin()->file_path);
	}
	for (const auto &file : files) {
		append_data(file, schema.FileRow(DATA, file));
	}
	if (max_inline == 0) {
		FlushLeaves(write, root, pending, first_new_id);
	} else {
		for (auto &file : pending) {
			root.Append(std::move(file.row), file.tracking);
		}
	}
	return root.Finish();
}

} // namespace duckdb
