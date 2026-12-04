#include "planning/metadata_io/manifest_list/bound_iceberg_manifest_list_entry.hpp"

namespace duckdb {

BoundIcebergManifestListEntry::BoundIcebergManifestListEntry(const IcebergManifestListEntry &entry,
                                                             IcebergRowLineageMode row_lineage_mode)
    : entry(entry), row_lineage_mode(row_lineage_mode), next_row_id(entry.GetManifest().first_row_id) {
}

IcebergResolvedDataFile BoundIcebergManifestListEntry::BindEntry(const IcebergManifestEntry &manifest_entry) {
	auto &manifest = entry.GetManifest();
	auto &data_file = manifest_entry.data_file;
	bool is_live = manifest_entry.status != IcebergManifestEntryStatusType::DELETED;
	optional<int64_t> first_row_id;
	if (data_file.HasFirstRowId()) {
		first_row_id = data_file.GetFirstRowId();
	} else if (is_live && next_row_id) {
		first_row_id = next_row_id;
		*next_row_id += data_file.record_count;
	}
	return {data_file,    manifest.partition_spec_id, manifest_entry.TryGetSequenceNumber(manifest),
	        first_row_id, row_lineage_mode,           is_live};
}

} // namespace duckdb
