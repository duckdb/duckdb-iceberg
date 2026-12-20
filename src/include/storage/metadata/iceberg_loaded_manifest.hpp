#pragma once

#include "core/metadata/manifest/iceberg_manifest_list.hpp"

namespace duckdb {

struct IcebergManifestListEntry {
public:
	IcebergManifestListEntry(IcebergManifestFile file) : manifest(std::move(file)) {
	}
	IcebergManifestListEntry(IcebergManifestFile file, IcebergManifestMetadata metadata,
	                         vector<IcebergManifestEntry> entries)
	    : manifest_metadata(std::move(metadata)), manifest_entries(std::move(entries)), manifest(std::move(file)) {
	}
	IcebergManifestListEntry(const IcebergManifestListEntry &) = default;
	IcebergManifestListEntry(IcebergManifestListEntry &&) = default;
	IcebergManifestListEntry &operator=(const IcebergManifestListEntry &other) {
		if (this != &other) {
			manifest = other.manifest;
			manifest_entries = other.manifest_entries;
			shared_entries = other.shared_entries;
			parsed_manifest = other.parsed_manifest;
			manifest_header = other.manifest_header;
			if (other.manifest_metadata) {
				manifest_metadata.reset();
				manifest_metadata.emplace(*other.manifest_metadata);
			} else {
				manifest_metadata.reset();
			}
		}
		return *this;
	}
	IcebergManifestListEntry &operator=(IcebergManifestListEntry &&other) {
		if (this != &other) {
			manifest = std::move(other.manifest);
			manifest_entries = std::move(other.manifest_entries);
			shared_entries = std::move(other.shared_entries);
			parsed_manifest = std::move(other.parsed_manifest);
			manifest_header = std::move(other.manifest_header);
			if (other.manifest_metadata) {
				manifest_metadata.reset();
				manifest_metadata.emplace(*other.manifest_metadata);
			} else {
				manifest_metadata.reset();
			}
		}
		return *this;
	}

public:
	//! Adapt materialized entries to the scanner without a file path or manifest-level row-ID inheritance.
	static IcebergManifestListEntry CreateForScan(ClientContext &context, sequence_number_t sequence_number,
	                                              const IcebergTableMetadata &table_metadata,
	                                              const IcebergManifestMetadata &manifest_metadata,
	                                              vector<IcebergManifestEntry> entries);
	bool HasManifestEntries() const {
		return manifest_entries.has_value() || shared_entries != nullptr || parsed_manifest != nullptr;
	}
	const vector<IcebergManifestEntry> &GetManifestEntries() const;
	//! Explicit copy-on-write; readers never detach the shared payload.
	vector<IcebergManifestEntry> &GetOrCreateManifestEntries();
	vector<IcebergManifestEntry> TakeManifestEntries();
	//! Retain scan ownership while constructing a cache payload, including on failure.
	shared_ptr<const vector<IcebergManifestEntry>> ShareManifestEntries();
	void ResetManifestEntries();

public:
	bool HasFile() const {
		return std::holds_alternative<IcebergManifestFile>(manifest);
	}
	const IcebergManifestFile &GetFile() const {
		if (!HasFile()) {
			throw InternalException("In-memory manifest content has no Avro file");
		}
		return std::get<IcebergManifestFile>(manifest);
	}
	optional_ptr<const IcebergManifestRef> GetRootReference() const {
		return HasFile() ? GetFile().root_reference.get() : nullptr;
	}
	IcebergManifest &GetManifest() {
		return HasFile() ? std::get<IcebergManifestFile>(manifest) : std::get<IcebergManifest>(manifest);
	}
	const IcebergManifest &GetManifest() const {
		return HasFile() ? std::get<IcebergManifestFile>(manifest) : std::get<IcebergManifest>(manifest);
	}
	optional<IcebergManifestMetadata> manifest_metadata;
	optional<vector<IcebergManifestEntry>> manifest_entries;
	//! Only completed, unbound content is shared. The descriptor above stays scan-local.
	shared_ptr<const class IcebergParsedManifest> parsed_manifest;
	InsertionOrderPreservingMap<Value> manifest_header;

private:
	shared_ptr<const vector<IcebergManifestEntry>> shared_entries;

	IcebergManifestListEntry(IcebergManifest manifest, IcebergManifestMetadata metadata,
	                         vector<IcebergManifestEntry> entries)
	    : manifest_metadata(std::move(metadata)), manifest_entries(std::move(entries)), manifest(std::move(manifest)) {
	}

	std::variant<IcebergManifest, IcebergManifestFile> manifest;
};

//! A list of written Avro manifests with optional loaded contents, in physical order.
struct IcebergLoadedManifestList {
public:
	explicit IcebergLoadedManifestList(const string &path, vector<IcebergManifestListEntry> files = {})
	    : path(path), manifest_entries(std::move(files)) {
		for (const auto &file : manifest_entries) {
			if (!file.HasFile()) {
				throw InternalException("Cannot add unwritten manifest content to a manifest list");
			}
		}
	}

public:
	const vector<IcebergManifestListEntry> &GetManifestFilesConst() const;
	const string &GetPath() const {
		return path;
	}
	void AddExistingManifestFile(IcebergManifestListEntry &&manifest_file) {
		if (!manifest_file.HasFile()) {
			throw InternalException("Cannot add unwritten manifest content to a manifest list");
		}
		manifest_entries.push_back(std::move(manifest_file));
	}
	idx_t GetManifestListEntriesCount() const;

	vector<IcebergManifestListEntry> TakeManifestListEntries();

public:
private:
	string path;
	vector<IcebergManifestListEntry> manifest_entries;
};

} // namespace duckdb
