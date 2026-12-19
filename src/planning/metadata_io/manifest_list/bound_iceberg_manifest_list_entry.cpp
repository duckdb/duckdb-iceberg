#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "planning/metadata_io/manifest_list/bound_iceberg_manifest_list_entry.hpp"
#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "duckdb/common/operator/add.hpp"

namespace duckdb {

BoundIcebergManifestListEntry::BoundIcebergManifestListEntry(const IcebergManifestListEntry &entry,
                                                             IcebergRowLineageMode row_lineage_mode)
    : entry(entry), row_lineage_mode(row_lineage_mode), next_row_id(entry.GetManifest().first_row_id) {
}

IcebergResolvedDataFile BoundIcebergManifestListEntry::BindEntry(idx_t position) {
	auto &manifest_entry = entry.GetManifestEntries()[position];
	auto &manifest = entry.GetManifest();
	auto &data_file = manifest_entry.data_file;
	bool is_live = manifest_entry.status != IcebergManifestEntryStatusType::DELETED;
	optional<int64_t> first_row_id;
	if (data_file.HasFirstRowId()) {
		first_row_id = data_file.GetFirstRowId();
	} else if (is_live && next_row_id) {
		first_row_id = next_row_id;
		if (!TryAddOperator::Operation(*next_row_id, data_file.record_count, *next_row_id)) {
			throw InvalidInputException("Inherited row ID overflows in Avro manifest");
		}
	}
	auto spec_id = manifest.partition_spec_id;
	auto ref = entry.GetRootReference();
	if (ref) {
		spec_id = entry.manifest_metadata->partition_spec_id;
		// A file hidden by this root still consumes its inherited row IDs in physical manifest order.
		is_live = is_live && !ref->manifest_info.IsMasked(position);
		if (is_live && data_file.content != IcebergManifestEntryContentType::DATA) {
			throw InvalidConfigurationException("Avro data manifest '%s' contains a delete file", ref->location);
		}
	}
	return {data_file,
	        spec_id,
	        manifest_entry.TryGetSequenceNumber(manifest),
	        first_row_id,
	        row_lineage_mode,
	        is_live,
	        nullptr,
	        ref ? &ref->location : nullptr};
}

} // namespace duckdb
