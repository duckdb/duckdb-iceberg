#include "catalog/rest/api/iceberg_table_update.hpp"
#include "catalog/rest/api/iceberg_manifest_merge.hpp"
#include "catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "catalog/rest/transaction/iceberg_transaction_metadata.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/snapshot/iceberg_snapshot_writer.hpp"
#include "maintenance/rewrite_manifests.hpp"
#include "planning/metadata_io/avro/avro_scan.hpp"
#include "planning/metadata_io/manifest_list/iceberg_manifest_list_reader.hpp"

#include <algorithm>

namespace duckdb {

static void AssignManifestFirstRowIds(const IcebergTableMetadata &metadata,
                                      optional_ptr<const IcebergSnapshot> current_snapshot,
                                      vector<IcebergManifestListEntry> &existing_manifest_list,
                                      IcebergRowIdAllocator &row_ids) {
	if (metadata.iceberg_version < 3) {
		return;
	}
	for (auto &manifest_list_entry : existing_manifest_list) {
		auto &manifest_file = manifest_list_entry.GetManifest();
		if (manifest_file.content != IcebergManifestContentType::DATA) {
			continue;
		}
		if (!manifest_file.first_row_id && current_snapshot && current_snapshot->first_row_id) {
			throw InvalidConfigurationException(
			    "Table is corrupted, snapshot has 'first-row-id' but not all 'manifest_file' "
			    "entries have a 'first_row_id'");
		}
		row_ids.AssignExistingManifest(manifest_file);
	}
}

static unique_ptr<IcebergTableMetadata> CreateFormatMetadata(const IcebergTable &table_info) {
	if (table_info.transaction_data) {
		auto &transaction_data = *table_info.transaction_data;
		for (auto &update : transaction_data.updates) {
			if (update->type != IcebergTableUpdateType::UPGRADE_FORMAT_VERSION) {
				continue;
			}
			// Replay local format changes where they occurred, rather than serializing
			// earlier snapshots with the final version already stored on table_info.
			auto format_metadata = make_uniq<IcebergTableMetadata>(table_info.GetMetadata().Copy());
			format_metadata->iceberg_version = transaction_data.initial_format_version;
			if (format_metadata->iceberg_version < 3) {
				format_metadata->next_row_id.reset();
			}
			return format_metadata;
		}
	}
	return nullptr;
}

IcebergCommitState::IcebergCommitState(const IcebergTable &table_info, ClientContext &context)
    : format_metadata(CreateFormatMetadata(table_info)), table_info(table_info), context(context),
      last_sequence_number(GetTableMetadata().last_sequence_number),
      row_ids(GetTableMetadata().iceberg_version >= 3 ? GetTableMetadata().next_row_id.value_or(0) : 0) {
}

IcebergCommitState::~IcebergCommitState() = default;

const IcebergTableMetadata &IcebergCommitState::GetTableMetadata() const {
	return format_metadata ? *format_metadata : table_info.GetMetadata();
}

optional_ptr<const IcebergSnapshot> IcebergCommitState::GetLatestSnapshot() const {
	if (written_snapshot) {
		return *written_snapshot;
	}
	return GetTableMetadata().GetLatestSnapshot();
}

int64_t IcebergCommitState::ReconstructTotalFilesSize(int32_t schema_id) {
	int64_t total_files_size = 0;
	for (const auto &manifest : manifests) {
		auto loaded_manifest = manifest.HasManifestEntries()
		                           ? manifest
		                           : IcebergManifestMerge::ScanManifestEntries(manifest, *this, schema_id);
		for (const auto &entry : loaded_manifest.GetManifestEntries()) {
			if (entry.status == IcebergManifestEntryStatusType::DELETED) {
				continue;
			}
			total_files_size =
			    IcebergUtils::AddFileSizeChecked(total_files_size, entry.data_file.GetContentSizeInBytes());
		}
	}
	return total_files_size;
}

static optional<IcebergManifestListEntry> RewriteManifestFile(const IcebergManifestListEntry &list_entry,
                                                              IcebergSnapshotWriter &writer,
                                                              IcebergCommitState &commit_state, int32_t schema_id,
                                                              const VersionedIcebergManifestDeletes &deletes) {
	auto loaded_manifest = list_entry.HasManifestEntries()
	                           ? list_entry
	                           : IcebergManifestMerge::ScanManifestEntries(list_entry, commit_state, schema_id);
	D_ASSERT(loaded_manifest.manifest_metadata);
	const auto &file = loaded_manifest.GetFile();

	auto rewritten_entries = file.PrepareEntriesForRewrite(loaded_manifest.TakeManifestEntries());
	bool removed_any_entries = false;
	for (auto &manifest_entry : rewritten_entries) {
		if (!deletes.IsInvalidated({manifest_entry.data_file.file_path, manifest_entry.data_file.content_offset})) {
			continue;
		}
		writer.RemoveManifestEntry(manifest_entry);
		//! Both data and delete files need a tombstone in the snapshot that removes them. Other engines use
		//! these entries to discover removed files and perform incremental snapshot-expiration cleanup.
		//! PrepareEntriesForRewrite drops older tombstones; these new ones remain until a later snapshot.
		manifest_entry.status = IcebergManifestEntryStatusType::DELETED;
		manifest_entry.SetSnapshotId(nullopt);
		removed_any_entries = true;
	}
	if (!removed_any_entries) {
		return nullopt;
	}
	return writer.WriteReplacementManifest(*loaded_manifest.manifest_metadata, std::move(rewritten_entries),
	                                       file.first_row_id);
}

//! A manifest whose files were all deleted by earlier snapshots holds only tombstones. Like Apache Iceberg's
//! MergingSnapshotProducer, stop carrying it forward: the snapshot that deleted the files still references it.
//! Manifests with unknown file counts are kept.
static void DropManifestsWithoutLiveFiles(vector<IcebergManifestListEntry> &manifests) {
	auto has_no_live_files = [](const IcebergManifestListEntry &manifest) {
		auto &counts = manifest.GetFile().counts;
		return counts && counts->HasNoLiveFiles();
	};
	manifests.erase(std::remove_if(manifests.begin(), manifests.end(), has_no_live_files), manifests.end());
}

void IcebergCommitState::WriteExistingManifests(IcebergSnapshotWriter &writer, int32_t schema_id,
                                                optional_ptr<const VersionedIcebergManifestDeletes> manifest_deletes) {
	for (auto &manifest : manifests) {
		if (manifest_deletes) {
			auto replacement = RewriteManifestFile(manifest, writer, *this, schema_id, *manifest_deletes);
			if (replacement) {
				writer.AddExistingManifest(std::move(*replacement));
				continue;
			}
		}
		writer.AddExistingManifest(std::move(manifest));
	}
	manifests.clear();
}

IcebergSnapshotWriter
IcebergCommitState::CreateSnapshotWriter(int32_t schema_id, IcebergSnapshotOperationType operation,
                                         optional_ptr<const VersionedIcebergManifestDeletes> manifest_deletes) {
	auto &metadata = GetTableMetadata();
	auto parent = GetLatestSnapshot();
	last_sequence_number = IcebergSnapshot::NextSequenceNumber(last_sequence_number);
	IcebergSnapshotWriter writer(context, metadata, schema_id, operation, last_sequence_number, row_ids,
	                             created_metadata_files, parent);
	DropManifestsWithoutLiveFiles(manifests);
	//! Repack the base manifests once per commit attempt, with this snapshot's identity.
	if (!written_snapshot) {
		IcebergManifestMerge::MergeManifestList(manifests, metadata.GetCurrentSchemaId(), writer, *this);
	}
	if (parent && !parent->metrics.HasTotalFilesSize()) {
		writer.SetTotalFilesSize(ReconstructTotalFilesSize(schema_id));
	}
	WriteExistingManifests(writer, schema_id, manifest_deletes);
	return writer;
}

IcebergSnapshotWriter IcebergCommitState::CreateRewriteManifestsSnapshotWriter(int32_t schema_id,
                                                                               const RewriteManifestsSpec &spec,
                                                                               idx_t output_count) {
	auto &metadata = GetTableMetadata();
	auto parent = GetLatestSnapshot();
	last_sequence_number = IcebergSnapshot::NextSequenceNumber(last_sequence_number);
	IcebergSnapshotWriter writer(context, metadata, schema_id, IcebergSnapshotOperationType::REPLACE,
	                             last_sequence_number, row_ids, created_metadata_files, parent);
	if (parent && !parent->metrics.HasTotalFilesSize()) {
		writer.SetTotalFilesSize(ReconstructTotalFilesSize(schema_id));
	}
	//! No merge pass: this snapshot is the repack, and the manifests it keeps are left exactly as they are.
	vector<IcebergManifestListEntry> selected;
	vector<IcebergManifestListEntry> kept;
	for (auto &manifest : manifests) {
		auto &target = IsRewriteManifestsCandidate(manifest, spec) ? selected : kept;
		target.push_back(std::move(manifest));
	}
	manifests.clear();
	//! Selected manifests holding only tombstones are replaced by nothing and still count as replaced, matching
	//! the planned rewritten_manifests_count. Only the carried-forward manifests need the tombstone-only pruning.
	DropManifestsWithoutLiveFiles(kept);

	auto replaced_count = selected.size();
	idx_t entries_processed = 0;
	auto created =
	    WriteRewrittenManifests(std::move(selected), spec, output_count, writer, *this, schema_id, entries_processed);
	writer.SetManifestRewriteCounts(created.size(), kept.size(), replaced_count, entries_processed);
	for (auto &manifest : created) {
		writer.AddExistingManifest(std::move(manifest));
	}
	for (auto &manifest : kept) {
		writer.AddExistingManifest(std::move(manifest));
	}
	return writer;
}

void IcebergCommitState::AddWrittenSnapshot(IcebergWrittenSnapshot written) {
	rest_api_objects::TableUpdate table_update;
	table_update.add_snapshot_update = rest_api_objects::AddSnapshotUpdate();
	auto &update = *table_update.add_snapshot_update;
	update.base_update.action = "add-snapshot";
	auto &metadata = GetTableMetadata();
	if (metadata.iceberg_version >= 3 && !written.snapshot.first_row_id) {
		throw InvalidConfigurationException("first-row-id required for V3 tables!");
	}
	update.snapshot = written.snapshot.ToRESTObject();
	//! Summary properties besides the operation and the metrics, such as 'replace-partitions'
	for (auto &property : written.snapshot.summary) {
		update.snapshot.summary.additional_properties.emplace(property.first, property.second);
	}
	table_change.updates.push_back(std::move(table_update));

	manifests = std::move(written.manifests);
	written_snapshot.emplace(std::move(written.snapshot));
}

void IcebergCommitState::SetFormatVersion(int32_t format_version) {
	auto previous_version = GetTableMetadata().iceberg_version;
	if (format_version < previous_version) {
		throw InternalException("Cannot replay a format-version downgrade");
	}
	if (format_version == previous_version) {
		return;
	}
	if (!format_metadata) {
		format_metadata = make_uniq<IcebergTableMetadata>(table_info.GetMetadata().Copy());
	}
	format_metadata->iceberg_version = format_version;
	if (previous_version < 3 && format_version >= 3) {
		// This also includes V2 manifests written by earlier snapshots in this
		// attempt. Their first row IDs belong to the new V3 manifest list only.
		AssignManifestFirstRowIds(*format_metadata, GetLatestSnapshot(), manifests, row_ids);
		format_metadata->next_row_id = row_ids.NextRowId();
	}
}

void IcebergCommitState::LoadExistingManifests(DatabaseInstance &db,
                                               vector<IcebergManifestListEntry> &&existing_manifests) {
	manifests = std::move(existing_manifests);
	auto &metadata = GetTableMetadata();
	auto current_snapshot = metadata.GetLatestSnapshot();
	if (manifests.empty() && current_snapshot) {
		IcebergSnapshotScanInfo snapshot_info;
		snapshot_info.snapshot = current_snapshot;
		snapshot_info.schema_id = metadata.GetCurrentSchemaId();

		IcebergManifestList::LoadManifestFiles(snapshot_info, metadata, context, manifests);
	}

	//! In V1 the added/deleted/existing file counts were optional
	//! But even if the attributes are present, they're allowed to be NULL
	//! In both those situations we have to read all the entries of the manifest to materialize these counts on-demand
	for (auto &manifest : manifests) {
		auto &counts = manifest.GetFile().counts;
		if (counts && counts->Complete()) {
			continue;
		}
		manifest = IcebergManifestMerge::ScanManifestEntries(manifest, *this, metadata.GetCurrentSchemaId());
	}

	AssignManifestFirstRowIds(metadata, current_snapshot, manifests, row_ids);
}

IcebergTableUpdate::IcebergTableUpdate(IcebergTableUpdateType type) : type(type) {
}

} // namespace duckdb
