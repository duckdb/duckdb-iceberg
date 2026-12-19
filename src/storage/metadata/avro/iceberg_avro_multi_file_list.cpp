#include "iceberg_options.hpp"
#include "storage/metadata/iceberg_snapshot_selection.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "storage/iceberg_file_utils.hpp"
#include "storage/metadata/avro/iceberg_avro_multi_file_list.hpp"
#include "common/iceberg_utils.hpp"
#include "core/metadata/manifest/iceberg_manifest.hpp"

namespace duckdb {

IcebergAvroScanInfo::IcebergAvroScanInfo(AvroScanInfoType type, const IcebergTableMetadata &metadata,
                                         const IcebergSnapshotScanInfo &snapshot_info)
    : type(type), metadata(metadata), snapshot_info(snapshot_info) {
}
IcebergAvroScanInfo::~IcebergAvroScanInfo() {
}

IcebergManifestFileScanInfo::IcebergManifestFileScanInfo(ClientContext &context, const IcebergTableMetadata &metadata,
                                                         const IcebergSnapshotScanInfo &snapshot_info,
                                                         vector<IcebergManifestListEntry> &manifest_files,
                                                         const IcebergOptions &options, FileSystem &fs,
                                                         const string &iceberg_path, vector<idx_t> manifest_indexes_p,
                                                         bool project_file_paths)
    : IcebergAvroScanInfo(TYPE, metadata, snapshot_info), manifest_files(manifest_files), options(options), fs(fs),
      iceberg_path(iceberg_path), project_file_paths(project_file_paths) {
	if (manifest_indexes_p.empty()) {
		manifest_indexes_p.reserve(manifest_files.size());
		for (idx_t manifest_idx = 0; manifest_idx < manifest_files.size(); manifest_idx++) {
			manifest_indexes_p.push_back(manifest_idx);
		}
	}
	manifest_indexes = std::move(manifest_indexes_p);
	manifest_locks.reserve(manifest_files.size());
	for (idx_t manifest_idx = 0; manifest_idx < manifest_files.size(); manifest_idx++) {
		manifest_locks.push_back(make_uniq<mutex>());
	}
	if (project_file_paths) {
		return;
	}
	unordered_set<int32_t> partition_spec_ids;
	bool needs_all_specs = snapshot_info.snapshot && !snapshot_info.snapshot->manifests.empty();
	for (auto manifest_idx : manifest_indexes) {
		if (manifest_idx >= manifest_files.size()) {
			throw InternalException("Manifest selection index %llu is out of bounds", manifest_idx);
		}
		auto &manifest_list_entry = manifest_files[manifest_idx];
		auto &manifest = manifest_list_entry.GetFile();
		if (manifest.root_reference && manifest.partition_spec_id == IcebergPartitionSpec::NO_SPEC_ID) {
			needs_all_specs = true;
		} else {
			partition_spec_ids.insert(manifest.partition_spec_id);
		}
	}
	// Bare paths and root entries without a spec ID get their spec from the Avro header.
	if (needs_all_specs) {
		for (auto &spec : metadata.partition_specs) {
			partition_spec_ids.insert(spec.first);
		}
	}
	for (auto spec_id : partition_spec_ids) {
		auto spec = metadata.FindPartitionSpecById(spec_id);
		if (!spec) {
			throw InvalidConfigurationException(
			    "Manifest refers to partition spec %d, which is not in the table's partition-specs", spec_id);
		}
		auto types = IcebergDataFile::GetFieldIdToTypeMapping(context, snapshot_info.schema_id, metadata, *spec);
		for (auto &field : types) {
			auto entry = partition_field_id_to_type.emplace(field);
			if (!entry.second && entry.first->second != field.second) {
				entry.first->second = LogicalType::VARIANT();
			}
		}
		partition_types_by_spec.emplace(spec_id, std::move(types));
	}
}

IcebergManifestFileScanInfo::~IcebergManifestFileScanInfo() {
}

string IcebergManifestFileScanInfo::GetManifestPath(idx_t manifest_index) const {
	auto &file = manifest_files[manifest_index].GetFile();
	return options.allow_moved_paths && !file.root_reference
	           ? IcebergFileUtils::GetFullPath(iceberg_path, file.manifest_path, fs)
	           : file.manifest_path;
}

void IcebergManifestFileScanInfo::SetManifestMetadata(idx_t manifest_index, IcebergManifestMetadata header) {
	auto &manifest = manifest_files[manifest_index];
	if (snapshot_info.snapshot && !snapshot_info.snapshot->manifests.empty()) {
		// LoadManifestFiles used the default spec as a placeholder for this bare path.
		manifest.GetManifest().partition_spec_id = header.partition_spec_id;
	}
	manifest.manifest_metadata.emplace(std::move(header));
}

idx_t IcebergManifestFileScanInfo::GetManifestIndex(idx_t scan_index) const {
	if (scan_index >= manifest_indexes.size()) {
		throw InternalException("Manifest scan index %llu is out of bounds", scan_index);
	}
	return manifest_indexes[scan_index];
}

mutex &IcebergManifestFileScanInfo::GetManifestLock(idx_t manifest_index) {
	if (manifest_index >= manifest_locks.size()) {
		throw InternalException("Manifest lock index %llu is out of bounds", manifest_index);
	}
	return *manifest_locks[manifest_index];
}

IcebergAvroMultiFileList::IcebergAvroMultiFileList(shared_ptr<IcebergAvroScanInfo> info, vector<OpenFileInfo> paths)
    : SimpleMultiFileList(std::move(paths)), info(info) {
}
IcebergAvroMultiFileList::~IcebergAvroMultiFileList() {
}

} // namespace duckdb
