#include "core/metadata/snapshot/iceberg_snapshot_writer.hpp"

#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/manifest/iceberg_root_manifest_writer.hpp"
#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/main/database.hpp"

namespace duckdb {

static IcebergSnapshot CreateSnapshot(ClientContext &context, const IcebergTableMetadata &metadata, int32_t schema_id,
                                      IcebergSnapshotOperationType operation, sequence_number_t sequence_number,
                                      optional_ptr<const IcebergSnapshot> parent) {
	IcebergSnapshot snapshot(schema_id, IcebergSnapshot::NewSnapshotId());
	snapshot.sequence_number = sequence_number;
	snapshot.operation = operation;
	snapshot.timestamp_ms = Timestamp::GetEpochMs(Timestamp::GetCurrentTimestamp());
	auto &fs = FileSystem::GetFileSystem(context);
	auto uuid = UUID::ToString(UUID::GenerateRandomUUID());
	auto base = fs.JoinPath(metadata.GetMetadataPath(fs), "snap-" + std::to_string(snapshot.snapshot_id) + "-" + uuid);
	if (metadata.iceberg_version >= 4) {
		if (operation != IcebergSnapshotOperationType::APPEND && operation != IcebergSnapshotOperationType::DELETE &&
		    operation != IcebergSnapshotOperationType::OVERWRITE) {
			throw NotImplementedException("Unsupported snapshot operation for Iceberg V4");
		}
		snapshot.root_manifest = IcebergRootManifestRef {
		    IcebergUtils::RelativizeLocation(metadata.location, base + ".parquet"), nullopt, nullopt};
	} else {
		snapshot.manifest_list = base + ".avro";
	}
	if (parent) {
		if (snapshot.root_manifest && snapshot.timestamp_ms.value <= parent->timestamp_ms.value &&
		    !TryAddOperator::Operation(parent->timestamp_ms.value, int64_t(1), snapshot.timestamp_ms.value)) {
			throw InvalidConfigurationException("Iceberg parent snapshot timestamp cannot be advanced");
		}
		snapshot.parent_snapshot_id = parent->snapshot_id;
		snapshot.metrics = IcebergSnapshotMetrics(*parent);
	}
	return snapshot;
}

IcebergSnapshotWriter::IcebergSnapshotWriter(ClientContext &context, const IcebergTableMetadata &table_metadata,
                                             int32_t schema_id, IcebergSnapshotOperationType operation,
                                             sequence_number_t sequence_number, IcebergRowIdAllocator &row_ids,
                                             vector<string> &created_metadata_files,
                                             optional_ptr<const IcebergSnapshot> parent)
    : context(context), table_metadata(table_metadata), db(DatabaseInstance::GetDatabase(context)),
      metadata_copy(
          IcebergUtils::GetCopyFunction(context, table_metadata.iceberg_version >= 4 ? "parquet" : "avro").function),
      created_metadata_files(created_metadata_files),
      snapshot(CreateSnapshot(context, table_metadata, schema_id, operation, sequence_number, parent)),
      manifest_list(snapshot.manifest_list), parent_snapshot(parent), row_ids(row_ids) {
}

void IcebergSnapshotWriter::AddExistingManifest(IcebergManifestListEntry manifest) {
	if (table_metadata.iceberg_version >= 3) {
		row_ids.AssignExistingManifest(manifest.GetManifest());
	}
	manifest_list.AddExistingManifestFile(std::move(manifest));
}

IcebergManifestMetadata IcebergSnapshotWriter::GetWriteMetadata(const IcebergManifestMetadata &source) const {
	return IcebergManifestMetadata(source.schema_id, source.partition_spec_id,
	                               NumericCast<int32_t>(table_metadata.iceberg_version), source.content);
}

IcebergManifestListEntry IcebergSnapshotWriter::WriteManifestFile(const IcebergManifestMetadata &source_metadata,
                                                                  vector<IcebergManifestEntry> entries,
                                                                  optional<int64_t> first_row_id) {
	if (entries.empty()) {
		throw InternalException("Cannot write an empty Iceberg manifest");
	}
	auto metadata = GetWriteMetadata(source_metadata);
	auto manifest = IcebergManifest::CreateFromEntries(context, *snapshot.sequence_number, table_metadata, metadata,
	                                                   entries, first_row_id);
	auto &fs = FileSystem::GetFileSystem(context);
	auto path =
	    fs.JoinPath(table_metadata.GetMetadataPath(fs), UUID::ToString(UUID::GenerateRandomUUID()) + "-m0.avro");
	if (!manifest.min_sequence_number || *manifest.min_sequence_number > manifest.sequence_number) {
		manifest.min_sequence_number = manifest.sequence_number;
	}
	created_metadata_files.push_back(path);
	auto length = manifest_file::WriteToFile(table_metadata, metadata, entries, path, metadata_copy, db, context);
	IcebergManifestFile file(std::move(path), length, snapshot.snapshot_id, std::move(manifest));
	return IcebergManifestListEntry(std::move(file), std::move(metadata), std::move(entries));
}

void IcebergSnapshotWriter::WriteManifest(const IcebergPendingManifest &pending) {
	if (snapshot.root_manifest) {
		snapshot.metrics.AddManifestEntries(pending.GetMetadata().content, pending.GetEntries());
		if (pending.GetMetadata().content == IcebergManifestContentType::DELETE) {
			for (const auto &entry : pending.GetEntries()) {
				const auto &file = entry.data_file;
				if (entry.status != IcebergManifestEntryStatusType::ADDED || !file.IsDeletionVector()) {
					throw InternalException("V4 row deletes require a deletion vector");
				}
				IcebergDeletionVectorRef dv {IcebergUtils::RelativizeLocation(table_metadata.location, file.file_path),
				                             *file.content_offset, *file.content_size_in_bytes, file.record_count,
				                             nullopt};
				if (!row_delta.deletion_vectors
				         .emplace(IcebergUtils::DeletePathKey(*file.referenced_data_file), std::move(dv))
				         .second) {
					throw InternalException("Multiple new deletion vectors for '%s'", *file.referenced_data_file);
				}
			}
			return;
		}
		const auto spec = table_metadata.FindPartitionSpecById(pending.GetMetadata().partition_spec_id);
		if (!spec) {
			throw InvalidConfigurationException("Missing partition spec %d for V4 append",
			                                    pending.GetMetadata().partition_spec_id);
		}
		for (const auto &entry : pending.GetEntries()) {
			if (entry.status != IcebergManifestEntryStatusType::ADDED ||
			    entry.data_file.content != IcebergManifestEntryContentType::DATA) {
				throw InternalException("V4 appends require added data files");
			}
			const auto &file = entry.data_file;
			IcebergTrackedDataFile tracked;
			tracked.location = IcebergUtils::RelativizeLocation(table_metadata.location, file.file_path);
			tracked.file_format = file.file_format;
			tracked.file_size_in_bytes = file.file_size_in_bytes;
			tracked.record_count = file.record_count;
			tracked.sort_order_id = file.sort_order_id;
			if (spec->IsPartitioned()) {
				tracked.spec_id = spec->spec_id;
				tracked.partition = file.partition_info;
			}
			tracked.tracking.status = IcebergTrackingStatus::ADDED;
			tracked.tracking.snapshot_id = snapshot.snapshot_id;
			tracked.tracking.sequence_number = snapshot.sequence_number;
			tracked.tracking.file_sequence_number = snapshot.sequence_number;
			tracked.tracking.first_row_id = row_ids.AllocateDataFile(file.record_count);
			direct_files.push_back(std::move(tracked));
		}
		return;
	}
	optional<int64_t> first_row_id;
	if (table_metadata.iceberg_version >= 3) {
		first_row_id = row_ids.AllocateManifest(pending);
	}
	auto manifest = WriteManifestFile(pending.GetMetadata(), pending.GetEntries(), first_row_id);
	snapshot.metrics.AddManifestEntries(manifest.GetFile().content, manifest.GetManifestEntries());
	AddExistingManifest(std::move(manifest));
}

IcebergManifestListEntry IcebergSnapshotWriter::WriteReplacementManifest(const IcebergManifestMetadata &metadata,
                                                                         vector<IcebergManifestEntry> entries,
                                                                         optional<int64_t> first_row_id) {
	return WriteManifestFile(metadata, std::move(entries), first_row_id);
}

void IcebergSnapshotWriter::RemoveManifestEntry(const IcebergManifestEntry &entry) {
	snapshot.metrics.RemoveManifestEntry(entry);
}

void IcebergSnapshotWriter::SetTotalFilesSize(int64_t total_files_size) {
	snapshot.metrics.SetTotalFilesSize(total_files_size);
}

IcebergWrittenSnapshot IcebergWrittenSnapshot::Create(IcebergSnapshotWriter writer) {
	vector<IcebergManifestListEntry> manifests;
	if (writer.table_metadata.iceberg_version >= 3) {
		writer.row_ids.CompleteSnapshot(writer.snapshot);
	}
	if (writer.snapshot.root_manifest) {
		auto &ref = *writer.snapshot.root_manifest;
		auto path = IcebergUtils::ResolveTableRelativeLocation(writer.table_metadata.location, ref.location);
		ref.size_in_bytes =
		    WriteIcebergRootManifest(writer.context, writer.metadata_copy, path, writer.table_metadata, writer.snapshot,
		                             writer.parent_snapshot, writer.manifest_list.GetManifestFilesConst(),
		                             writer.direct_files, writer.row_delta, writer.created_metadata_files);
	} else {
		writer.created_metadata_files.push_back(writer.snapshot.manifest_list);
		manifest_list::WriteToFile(writer.table_metadata, writer.manifest_list, writer.metadata_copy, writer.db,
		                           writer.context);
		manifests = writer.manifest_list.TakeManifestListEntries();
	}
	return {std::move(writer.snapshot), std::move(manifests)};
}

} // namespace duckdb
