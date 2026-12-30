#include "maintenance/delete_file_matching.hpp"

#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "planning/pruning/iceberg_file_pruner.hpp"

namespace duckdb {

namespace {

const Value *PartitionFieldValue(const vector<IcebergPartitionInfo> &partition_info, uint64_t field_id) {
	for (auto &partition : partition_info) {
		if (partition.field_id == field_id) {
			return &partition.value;
		}
	}
	return nullptr;
}

} // namespace

LiveDataFiles CollectLiveDataFiles(const vector<IcebergManifestListEntry> &manifest_files) {
	LiveDataFiles live_data;
	for (const auto &list_entry : manifest_files) {
		auto &manifest = list_entry.GetManifest();
		for (const auto &entry : list_entry.GetManifestEntries()) {
			if (entry.status == IcebergManifestEntryStatusType::DELETED) {
				continue;
			}
			if (entry.data_file.content != IcebergManifestEntryContentType::DATA) {
				continue;
			}
			live_data.emplace(entry.data_file.file_path, std::make_pair(&manifest, &entry));
		}
	}
	return live_data;
}

DeleteApplyMatch PositionDeletePartitionMatch(const IcebergTableMetadata &metadata,
                                              const IcebergManifest &delete_manifest,
                                              const IcebergManifestEntry &delete_entry,
                                              const IcebergManifest &data_manifest,
                                              const IcebergManifestEntry &data_entry) {
	auto spec_it = metadata.GetPartitionSpecs().find(delete_manifest.partition_spec_id);
	if (spec_it == metadata.GetPartitionSpecs().end()) {
		return DeleteApplyMatch::AMBIGUOUS;
	}
	if (delete_manifest.partition_spec_id != data_manifest.partition_spec_id) {
		return DeleteApplyMatch::NO;
	}
	for (auto &field : spec_it->second.GetFields()) {
		auto delete_value = PartitionFieldValue(delete_entry.data_file.partition_info, field.partition_field_id);
		auto data_value = PartitionFieldValue(data_entry.data_file.partition_info, field.partition_field_id);
		if (!delete_value || !data_value) {
			return DeleteApplyMatch::AMBIGUOUS;
		}
		if (!IcebergFilePruner::PartitionValuesMatch(*delete_value, *data_value)) {
			return DeleteApplyMatch::NO;
		}
	}
	return DeleteApplyMatch::YES;
}

} // namespace duckdb
