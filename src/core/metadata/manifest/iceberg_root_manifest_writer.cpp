#include "core/metadata/manifest/iceberg_root_manifest_writer.hpp"

#include "common/iceberg_utils.hpp"
#include "core/metadata/manifest/iceberg_leaf_manifest_writer.hpp"
#include "core/metadata/manifest/iceberg_parquet_manifest_writer.hpp"
#include "iceberg_options.hpp"
#include "planning/metadata_io/parquet/parquet_manifest_reader.hpp"

namespace duckdb {

using namespace tracked_file;

namespace {

void WriteLegacyManifest(const ParquetManifestWriteContext &write, ParquetManifestWriter &root,
                         const IcebergManifestListEntry &manifest) {
	const auto &file = manifest.GetFile();
	if (file.manifest_length < 0 || file.sequence_number < 0 || file.min_sequence_number.value_or(0) < 0) {
		throw InvalidConfigurationException("Invalid length or sequence number on manifest '%s'", file.manifest_path);
	}
	IcebergManifestRef ref;
	ref.location = IcebergUtils::RelativizeLocation(write.metadata.location, file.manifest_path);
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
	const bool is_data = file.content == IcebergManifestContentType::DATA;
	if (is_data) {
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
	root.Append(write.schema.NewManifestRow(is_data ? DATA_MANIFEST : DELETE_MANIFEST, ref,
	                                        IcebergAvroDataManifest::MANIFEST_INFO_FORMAT_VERSION, file.key_metadata),
	            ref.tracking);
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

// A row delete changes the data file's metadata. The root records its previous and live versions explicitly.
void WriteDeleteEntry(const ParquetManifestWriteContext &write, ParquetManifestWriter &root, IcebergRowDelta &delta,
                      IcebergTrackedDataFile &file, vector<Value> row) {
	auto &tracking = file.tracking;
	auto path = IcebergUtils::ResolveTableRelativeLocation(write.metadata.location, file.location);
	auto it = delta.deletion_vectors.find(IcebergUtils::DeletePathKey(path));
	if (it == delta.deletion_vectors.end()) {
		root.Append(std::move(row), tracking);
		return;
	}
	const auto &dv = it->second;
	if (dv.cardinality > file.record_count ||
	    dv.cardinality <= (file.deletion_vector ? file.deletion_vector->cardinality : 0)) {
		throw InvalidConfigurationException("Invalid replacement deletion vector cardinality for '%s'", path);
	}
	if (file.deletion_vector) {
		const auto &old = *file.deletion_vector;
		auto old_path = IcebergUtils::ResolveTableRelativeLocation(write.metadata.location, old.location);
		if (!delta.superseded_files.erase({IcebergUtils::DeletePathKey(old_path), old.offset})) {
			throw InvalidConfigurationException("DELETE did not read the previous deletion vector for '%s'", path);
		}
		write.snapshot.metrics.RemoveDeletionVector(old.size_in_bytes, old.cardinality);
	}
	auto replaced = tracking;
	replaced.status = IcebergTrackingStatus::REPLACED;
	replaced.snapshot_id = write.snapshot.snapshot_id;
	root.Append(row, replaced);
	write.schema.SetDeletionVector(row, dv);
	write.schema.ClearTightStats(row);
	tracking.status = IcebergTrackingStatus::MODIFIED;
	tracking.modified_snapshot_id = write.snapshot.snapshot_id;
	delta.deletion_vectors.erase(it);
	root.Append(std::move(row), tracking);
}

} // namespace

int64_t WriteIcebergRootManifest(ClientContext &context, CopyFunction &copy, const string &path,
                                 const IcebergTableMetadata &metadata, IcebergSnapshot &snapshot,
                                 const optional<IcebergRootManifestRef> &parent,
                                 const vector<IcebergManifestListEntry> &manifests,
                                 const vector<IcebergTrackedDataFile> &files, IcebergRowDelta &delta,
                                 vector<string> &created_metadata_files) {
	unique_ptr<ParquetManifestReader> reader;
	vector<MultiFileColumnDefinition> parent_columns;
	if (parent) {
		if (parent->key_id) {
			throw NotImplementedException("Encrypted Iceberg root manifests are not supported");
		}
		reader = make_uniq<ParquetManifestReader>(
		    context, OpenFileInfo(IcebergUtils::ResolveTableRelativeLocation(metadata.location, parent->location)),
		    &parent_columns);
		metadata.GetSchemaFromId(reader->header.schema_id);
	}
	ParquetManifestWriteSchema schema(context, metadata, snapshot.GetSchemaId(), parent_columns, !manifests.empty(),
	                                  !delta.deletion_vectors.empty());
	auto &fs = FileSystem::GetFileSystem(context);
	if (!fs.IsRemoteFile(path)) {
		fs.CreateDirectoriesRecursive(metadata.GetMetadataPath(fs));
	}
	ParquetManifestWriteContext write {context, copy, metadata, snapshot, schema, created_metadata_files};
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
					    if (tracking.status == IcebergTrackingStatus::DELETED ||
					        tracking.status == IcebergTrackingStatus::REPLACED) {
						    return;
					    }
					    tracking.status = IcebergTrackingStatus::EXISTING;
					    auto row = schema.FileRow(entry.CONTENT, entry);
					    schema.CopyParentFields(row, *chunk, i);
					    if constexpr (std::decay_t<decltype(entry)>::CONTENT == DATA) {
						    if (snapshot.operation == IcebergSnapshotOperationType::DELETE) {
							    WriteDeleteEntry(write, root, delta, entry, std::move(row));
						    } else {
							    append_data(entry, std::move(row));
						    }
					    } else {
						    root.Append(std::move(row), tracking);
					    }
				    },
				    entries[i]);
			}
		}
	}
	for (const auto &manifest : manifests) {
		WriteLegacyManifest(write, root, manifest);
	}
	if (!delta.deletion_vectors.empty()) {
		throw NotImplementedException("V4 DELETE requires every target data file to be tracked directly in the root "
		                              "manifest. Could not delete from '%s'",
		                              delta.deletion_vectors.begin()->first);
	}
	if (!delta.superseded_files.empty()) {
		throw NotImplementedException("V4 DELETE cannot replace delete files in legacy manifests");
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
