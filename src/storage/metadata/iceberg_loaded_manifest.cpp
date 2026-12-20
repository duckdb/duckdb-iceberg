#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "storage/metadata/avro/avro_manifest_cache.hpp"

namespace duckdb {

IcebergManifestListEntry IcebergManifestListEntry::CreateForScan(ClientContext &context,
                                                                 sequence_number_t sequence_number,
                                                                 const IcebergTableMetadata &table_metadata,
                                                                 const IcebergManifestMetadata &manifest_metadata,
                                                                 vector<IcebergManifestEntry> entries) {
	auto manifest = IcebergManifest::CreateFromEntries(context, sequence_number, table_metadata, manifest_metadata,
	                                                   entries, nullopt);
	return IcebergManifestListEntry(std::move(manifest), manifest_metadata, std::move(entries));
}

const vector<IcebergManifestListEntry> &IcebergLoadedManifestList::GetManifestFilesConst() const {
	return manifest_entries;
}

idx_t IcebergLoadedManifestList::GetManifestListEntriesCount() const {
	return manifest_entries.size();
}

vector<IcebergManifestListEntry> IcebergLoadedManifestList::TakeManifestListEntries() {
	return std::move(manifest_entries);
}

const vector<IcebergManifestEntry> &IcebergManifestListEntry::GetManifestEntries() const {
	if (parsed_manifest) {
		return parsed_manifest->Entries();
	}
	if (shared_entries) {
		return *shared_entries;
	}
	D_ASSERT(manifest_entries);
	return *manifest_entries;
}

vector<IcebergManifestEntry> &IcebergManifestListEntry::GetOrCreateManifestEntries() {
	if (parsed_manifest) {
		manifest_entries = parsed_manifest->Entries();
		parsed_manifest.reset();
		shared_entries.reset();
	} else if (shared_entries) {
		manifest_entries = *shared_entries;
		shared_entries.reset();
	}
	if (!manifest_entries) {
		manifest_entries.emplace();
	}
	return *manifest_entries;
}

vector<IcebergManifestEntry> IcebergManifestListEntry::TakeManifestEntries() {
	auto result = std::move(GetOrCreateManifestEntries());
	manifest_entries.reset();
	return result;
}

shared_ptr<const vector<IcebergManifestEntry>> IcebergManifestListEntry::ShareManifestEntries() {
	if (parsed_manifest) {
		return parsed_manifest->SharedEntries();
	}
	if (!shared_entries) {
		// Allocate the owner before moving. If allocation, index construction or
		// validation throws, this descriptor still owns every streamed entry.
		auto &entries = GetOrCreateManifestEntries();
		shared_entries = make_shared_ptr<const vector<IcebergManifestEntry>>(std::move(entries));
		manifest_entries.reset();
	}
	return shared_entries;
}

void IcebergManifestListEntry::ResetManifestEntries() {
	manifest_entries.reset();
	shared_entries.reset();
	parsed_manifest.reset();
	manifest_header.clear();
	manifest_metadata.reset();
}

} // namespace duckdb
