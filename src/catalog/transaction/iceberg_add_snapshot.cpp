#include "catalog/transaction/iceberg_add_snapshot.hpp"

#include "catalog/catalog_entry/table/iceberg_table.hpp"
#include "catalog/transaction/iceberg_transaction_data.hpp"
#include "catalog/transaction/iceberg_commit_state.hpp"
#include "storage/metadata/iceberg_snapshot_writer.hpp"

namespace duckdb {

IcebergAddSnapshot::IcebergAddSnapshot(const IcebergTableMetadata &metadata, IcebergSnapshotOperationType operation,
                                       IcebergSnapshotSource source)
    : IcebergTableUpdate(TYPE), source(source), format_version(metadata.iceberg_version),
      schema_id(metadata.GetCurrentSchemaId()), operation(operation) {
}

IcebergRetryPolicy IcebergAddSnapshot::GetRetryPolicy() const {
	if (source == IcebergSnapshotSource::INSERT && operation == IcebergSnapshotOperationType::APPEND) {
		return IcebergRetryPolicy::REBASE;
	}
	if (source == IcebergSnapshotSource::DELETE && operation == IcebergSnapshotOperationType::DELETE) {
		return IcebergRetryPolicy::VALIDATE_DELETE;
	}
	// A MERGE or INSERT OVERWRITE chose its rows or files against the scanned snapshot.
	return IcebergRetryPolicy::NEVER;
}

void IcebergAddSnapshot::CreateUpdate(DatabaseInstance &db, ClientContext &context,
                                      IcebergCommitState &commit_state) const {
	if (requires_current_schema) {
		commit_state.initial_requirements.insert(AssertCurrentSchemaIdRequirement::TYPE);
	}
	auto writer =
	    commit_state.CreateSnapshotWriter(schema_id, operation, manifest_deletes ? &*manifest_deletes : nullptr);
	// A staged snapshot or a concurrent append may have moved the target files since the scan.
	auto parent = commit_state.GetLatestSnapshot();
	if ((operation == IcebergSnapshotOperationType::DELETE || operation == IcebergSnapshotOperationType::OVERWRITE) &&
	    parent && parent->root_manifest &&
	    parent->snapshot_id == commit_state.table_info.transaction_data->GetBaseSnapshotId()) {
		writer.row_delta.updated_leaves = &updated_leaves;
	}
	for (const auto &manifest : pending_manifests) {
		writer.WriteManifest(manifest);
	}
	auto written = std::move(writer).Finish();
	for (auto &property : summary_properties) {
		written.snapshot.summary[property.first] = property.second;
	}
	commit_state.AddWrittenSnapshot(std::move(written));
}

void IcebergAddSnapshot::AddDataFiles(const IcebergTableMetadata &metadata, vector<IcebergManifestEntry> &&data_files) {
	pending_manifests.emplace_back(
	    IcebergManifestMetadata::FromTableMetadata(metadata, IcebergManifestContentType::DATA), std::move(data_files));
}

void IcebergAddSnapshot::AddDeleteFiles(const IcebergTableMetadata &metadata,
                                        partitioned_manifest_entry_map_t &&delete_files) {
	//! Each delete manifest uses the partition spec of its target files.
	for (auto &entry : delete_files) {
		auto manifest_metadata =
		    IcebergManifestMetadata::FromTableMetadata(metadata, IcebergManifestContentType::DELETE, entry.first);
		pending_manifests.emplace_back(std::move(manifest_metadata), std::move(entry.second));
	}
}

void IcebergAddSnapshot::Merge(IcebergAddSnapshot &other) {
	D_ASSERT(source == IcebergSnapshotSource::MERGE && other.source == source);
	if (schema_id != other.schema_id) {
		throw InternalException("Cannot combine MERGE actions with different schemas");
	}
	// REPLACE describes maintenance, not a row-changing MERGE action.
	D_ASSERT(operation == IcebergSnapshotOperationType::APPEND || operation == IcebergSnapshotOperationType::DELETE ||
	         operation == IcebergSnapshotOperationType::OVERWRITE);
	D_ASSERT(other.operation == IcebergSnapshotOperationType::APPEND ||
	         other.operation == IcebergSnapshotOperationType::DELETE ||
	         other.operation == IcebergSnapshotOperationType::OVERWRITE);
	// AddSnapshotUpdate attaches file invalidations after assigning the shared alter index.
	// The incoming action must not already have versioned invalidations; it may still contain delete manifests.
	D_ASSERT(!other.manifest_deletes);
	// Mixed actions use overwrite semantics, including the conservative overwrite retry policy.
	if (operation != other.operation) {
		operation = IcebergSnapshotOperationType::OVERWRITE;
	}
	requires_current_schema |= other.requires_current_schema;
	updated_leaves.insert(other.updated_leaves.begin(), other.updated_leaves.end());
	pending_manifests.splice(pending_manifests.end(), other.pending_manifests);
}

void IcebergAddSnapshot::SetManifestDeletes(VersionedIcebergManifestDeletes manifest_deletes_p) {
	manifest_deletes.emplace(std::move(manifest_deletes_p));
}

void IcebergAddSnapshot::SetSummaryProperty(const string &key, const string &value) {
	summary_properties[key] = value;
}

const list<IcebergPendingManifest> &IcebergAddSnapshot::GetPendingManifests() const {
	return pending_manifests;
}

} // namespace duckdb
