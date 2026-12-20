#include "common/iceberg_location.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/manifest/iceberg_root_manifest.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/operator/add.hpp"

#include "core/metadata/partition/iceberg_partition_spec.hpp"
#include "core/expression/iceberg_transform.hpp"
#include "common/iceberg_utils.hpp"

#include <cmath>

namespace duckdb {

IcebergManifestFile IcebergManifestFile::FromRootReference(const string &table_location,
                                                           const IcebergTableMetadata &metadata,
                                                           shared_ptr<const IcebergManifestRef> owner,
                                                           IcebergManifestContentType content) {
	auto &ref = *owner;
	if (ref.key_metadata) {
		throw NotImplementedException("Scanning encrypted Avro %s manifest '%s' is not supported",
		                              content == IcebergManifestContentType::DATA ? "data" : "delete", ref.location);
	}
	if (ref.spec_id && !metadata.FindPartitionSpecById(*ref.spec_id)) {
		throw InvalidConfigurationException("Avro manifest '%s' references unknown spec_id %d", ref.location,
		                                    *ref.spec_id);
	}
	IcebergManifest descriptor(ref.spec_id.value_or(IcebergPartitionSpec::NO_SPEC_ID), content,
	                           *ref.tracking.sequence_number);
	descriptor.first_row_id = ref.tracking.first_row_id;
	descriptor.min_sequence_number = ref.manifest_info.min_sequence_number;
	IcebergManifestFile child(IcebergLocation::ResolveTableRelativeLocation(table_location, ref.location),
	                          ref.file_size_in_bytes, *ref.tracking.snapshot_id, std::move(descriptor));
	child.root_reference = std::move(owner);
	return child;
}

optional<idx_t> IcebergManifestFile::DeclaredEntryCount() const {
	if (root_reference) {
		return NumericCast<idx_t>(root_reference->record_count);
	}
	if (counts && counts->FilesComplete()) {
		return *counts->added_files_count + *counts->existing_files_count + *counts->deleted_files_count;
	}
	return nullopt;
}

void IcebergManifestFile::ValidateRootEntryCount(idx_t actual) const {
	if (root_reference && actual != NumericCast<idx_t>(root_reference->record_count)) {
		throw InvalidConfigurationException("Avro manifest '%s' has entry count %llu, expected %lld", manifest_path,
		                                    actual, root_reference->record_count);
	}
}

void IcebergManifestFile::ValidateHeader(const IcebergManifestMetadata &header) const {
	auto min_version = content == IcebergManifestContentType::DELETE ? 2 : 1;
	if (root_reference && (header.format_version < min_version || header.format_version > 3)) {
		throw InvalidConfigurationException("Avro manifest '%s' has unsupported format-version %d", manifest_path,
		                                    header.format_version);
	}
	bool check_spec = root_reference ? root_reference->spec_id.has_value() : header.format_version >= 2;
	if (content != header.content || (check_spec && partition_spec_id != header.partition_spec_id)) {
		throw InvalidConfigurationException("Manifest file '%s' header does not match its %s descriptor", manifest_path,
		                                    root_reference ? "root manifest" : "manifest-list");
	}
}

string IcebergManifestContentTypeToString(IcebergManifestContentType type) {
	switch (type) {
	case IcebergManifestContentType::DATA:
		return "DATA";
	case IcebergManifestContentType::DELETE:
		return "DELETE";
	default:
		throw InvalidConfigurationException("Invalid Manifest Content Type");
	}
}

int32_t IcebergManifestMetadata::GetSchemaIdForWrite() const {
	if (!schema_id) {
		throw InvalidConfigurationException("Cannot rewrite a V1 manifest whose writer schema is absent from the "
		                                    "table's schema history");
	}
	return *schema_id;
}

IcebergManifestMetadata IcebergManifestMetadata::FromTableMetadata(const IcebergTableMetadata &table_metadata,
                                                                   IcebergManifestContentType content,
                                                                   optional<int32_t> partition_spec_id) {
	return IcebergManifestMetadata(table_metadata.GetCurrentSchemaId(),
	                               partition_spec_id ? *partition_spec_id
	                                                 : NumericCast<int32_t>(table_metadata.default_spec_id),
	                               NumericCast<int32_t>(table_metadata.iceberg_version), content);
}

IcebergManifestCounts IcebergManifestCounts::Zero() {
	IcebergManifestCounts result;
	result.added_files_count = 0;
	result.existing_files_count = 0;
	result.deleted_files_count = 0;
	result.added_rows_count = 0;
	result.existing_rows_count = 0;
	result.deleted_rows_count = 0;
	return result;
}

vector<IcebergManifestEntry> IcebergManifestFile::PrepareEntriesForRewrite(vector<IcebergManifestEntry> entries) const {
	auto next_row_id = content == IcebergManifestContentType::DATA ? first_row_id : nullopt;
	vector<IcebergManifestEntry> result;
	result.reserve(entries.size());
	for (auto &entry : entries) {
		//! Tombstones never consume inherited row IDs, so dropping them leaves the live files' ranges intact.
		if (entry.status == IcebergManifestEntryStatusType::DELETED) {
			continue;
		}
		entry.SetSnapshotId(entry.GetSnapshotId(*this));
		entry.SetSequenceNumber(entry.GetSequenceNumber(*this));
		entry.SetFileSequenceNumber(entry.GetFileSequenceNumber(*this));

		auto &data_file = entry.data_file;
		if (next_row_id && !data_file.HasFirstRowId()) {
			int64_t following_row_id;
			if (*next_row_id < 0 || data_file.record_count < 0 ||
			    !TryAddOperator::Operation(*next_row_id, data_file.record_count, following_row_id)) {
				throw InvalidConfigurationException("Cannot inherit row IDs from manifest '%s': invalid row ID range",
				                                    manifest_path);
			}
			data_file.SetFirstRowId(*next_row_id);
			next_row_id = following_row_id;
		}
		if (entry.status == IcebergManifestEntryStatusType::ADDED) {
			entry.status = IcebergManifestEntryStatusType::EXISTING;
		}
		result.push_back(std::move(entry));
	}
	return result;
}

void IcebergManifest::SetCountsFromEntries(const vector<IcebergManifestEntry> &entries) {
	counts = IcebergManifestCounts::Zero();
	auto &manifest_counts = *counts;
	for (const auto &entry : entries) {
		switch (entry.status) {
		case IcebergManifestEntryStatusType::ADDED:
			(*manifest_counts.added_files_count)++;
			*manifest_counts.added_rows_count += entry.data_file.record_count;
			break;
		case IcebergManifestEntryStatusType::EXISTING:
			(*manifest_counts.existing_files_count)++;
			*manifest_counts.existing_rows_count += entry.data_file.record_count;
			break;
		case IcebergManifestEntryStatusType::DELETED:
			(*manifest_counts.deleted_files_count)++;
			*manifest_counts.deleted_rows_count += entry.data_file.record_count;
			break;
		default:
			throw InvalidConfigurationException("Invalid manifest entry status");
		}
	}
}

IcebergManifest IcebergManifest::CreateFromEntries(ClientContext &context, sequence_number_t sequence_number,
                                                   const IcebergTableMetadata &table_metadata,
                                                   const IcebergManifestMetadata &manifest_metadata,
                                                   const vector<IcebergManifestEntry> &manifest_entries,
                                                   optional<int64_t> first_row_id) {
	auto manifest_content = manifest_metadata.content;
	auto manifest_partition_spec_id = manifest_metadata.partition_spec_id;
	IcebergManifest manifest(manifest_partition_spec_id, manifest_content, sequence_number);
	if (manifest_content == IcebergManifestContentType::DATA) {
		manifest.first_row_id = first_row_id;
	}

	manifest.SetCountsFromEntries(manifest_entries);

	for (const auto &manifest_entry : manifest_entries) {
		const auto &data_file = manifest_entry.data_file;
		if (manifest_content == IcebergManifestContentType::DATA &&
		    data_file.content != IcebergManifestEntryContentType::DATA) {
			throw InvalidConfigurationException("Encountered data_file.content != DATA in DATA manifest");
		}
		if (manifest_content == IcebergManifestContentType::DELETE &&
		    data_file.content == IcebergManifestEntryContentType::DATA) {
			throw InvalidConfigurationException("Encountered data_file.content == DATA in DELETE manifest");
		}

		auto entry_data_seq = manifest_entry.GetSequenceNumber(manifest);
		if (!manifest.min_sequence_number || entry_data_seq < *manifest.min_sequence_number) {
			manifest.min_sequence_number = entry_data_seq;
		}
	}
	// Compute partition field summaries (upper/lower bounds) for the manifest list entry
	// Rewrites can use a historical spec even when the table's current spec is unpartitioned.
	auto partition_spec_it = table_metadata.partition_specs.find(manifest_partition_spec_id);
	if (partition_spec_it == table_metadata.partition_specs.end()) {
		throw InvalidConfigurationException("Cannot find partition spec with id " +
		                                    std::to_string(manifest_partition_spec_id));
	}
	auto &partition_spec = partition_spec_it->second;
	if (partition_spec.IsPartitioned()) {
		auto &target_schema = table_metadata.GetSchemaFromId(manifest_metadata.GetSchemaIdForWrite());
		manifest.partitions.Create(context, table_metadata, target_schema, partition_spec, manifest_entries);
	}

	return manifest;
}

} // namespace duckdb
