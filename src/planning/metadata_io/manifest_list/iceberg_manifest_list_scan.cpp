#include "iceberg_options.hpp"
#include "storage/metadata/iceberg_snapshot_selection.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "planning/metadata_io/manifest_list/iceberg_manifest_list_scan.hpp"
#include "planning/metadata_io/avro/avro_scan.hpp"
#include "planning/metadata_io/manifest/iceberg_manifest_reader.hpp"
#include "storage/metadata/avro/iceberg_manifest_list_reader.hpp"

namespace duckdb {

unique_ptr<IcebergLoadedManifestList>
IcebergManifestListScan::Load(const string &iceberg_path, const IcebergTableMetadata &metadata,
                              const IcebergSnapshotScanInfo &snapshot_info, ClientContext &context,
                              const IcebergOptions &options, IcebergFileSecret file_secret) {
	auto &snapshot = *snapshot_info.snapshot;
	if (snapshot.root_manifest) {
		throw NotImplementedException("Avro manifest-list inspection is not supported for a Parquet root manifest");
	}
	if (!snapshot.sequence_number) {
		throw InvalidConfigurationException("snapshot.sequence_number is not set");
	}
	auto &fs = FileSystem::GetFileSystem(context);
	vector<IcebergManifestListEntry> entries;
	manifest_list::LoadManifestFiles(snapshot_info, metadata, context, entries, file_secret,
	                                 options.allow_moved_paths ? &iceberg_path : nullptr);

	//! Read all manifest files, producing 'manifest_entry' items
	auto manifest_scan = AvroScan::ScanManifest(snapshot_info, entries, options, fs, iceberg_path, metadata, context,
	                                            nullptr, {}, file_secret);
	auto manifest_file_reader = make_uniq<manifest_file::ManifestReader>(*manifest_scan);

	while (!manifest_file_reader->Finished()) {
		manifest_file_reader->Read();
	}
	manifest_scan->Complete();
	return make_uniq<IcebergLoadedManifestList>(snapshot.manifest_list, std::move(entries));
}

} // namespace duckdb
