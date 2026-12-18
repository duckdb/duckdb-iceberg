#pragma once

#include "planning/iceberg_file_secret.hpp"

#include "duckdb/common/types.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/insertion_order_preserving_map.hpp"
#include "duckdb/function/copy_function.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/parallel/thread_context.hpp"

#include "core/metadata/manifest/iceberg_manifest.hpp"

#include <variant>

namespace duckdb {

struct IcebergPartitionSpec;
struct IcebergManifest;
struct IcebergManifestRef;

using sequence_number_t = int64_t;

struct FieldSummary {
public:
	bool contains_null = false;
	//! Optional
	optional<bool> contains_nan = false;
	//! Optional
	Value lower_bound;
	//! Optional
	Value upper_bound;
};

struct ManifestPartitions {
public:
	void Create(ClientContext &context, const IcebergTableMetadata &metadata, const IcebergTableSchema &target_schema,
	            const IcebergPartitionSpec &partition_spec, const vector<IcebergManifestEntry> &entries);

public:
	bool has_partitions = false;
	vector<FieldSummary> field_summary;
};

struct IcebergManifestCounts {
public:
	static IcebergManifestCounts Zero();

	bool FilesComplete() const {
		return added_files_count && existing_files_count && deleted_files_count;
	}
	bool RowsComplete() const {
		return added_rows_count && existing_rows_count && deleted_rows_count;
	}
	bool Complete() const {
		return FilesComplete() && RowsComplete();
	}
	//! True only when the counts prove the manifest holds nothing but DELETED entries. Unknown counts
	//! (optional in V1 manifest lists) are treated as possibly non-zero.
	bool HasNoLiveFiles() const {
		return added_files_count && existing_files_count && *added_files_count == 0 && *existing_files_count == 0;
	}

public:
	optional<idx_t> added_files_count;
	optional<idx_t> existing_files_count;
	optional<idx_t> deleted_files_count;
	optional<idx_t> added_rows_count;
	optional<idx_t> existing_rows_count;
	optional<idx_t> deleted_rows_count;
};

enum class IcebergManifestContentType : uint8_t {
	DATA = 0,
	DELETE = 1,
};

string IcebergManifestContentTypeToString(IcebergManifestContentType type);

struct IcebergManifestMetadata {
public:
	IcebergManifestMetadata(optional<int32_t> schema_id, int32_t partition_spec_id, int32_t format_version,
	                        IcebergManifestContentType content)
	    : schema_id(schema_id), partition_spec_id(partition_spec_id), format_version(format_version), content(content) {
	}

	static IcebergManifestMetadata FromTableMetadata(const IcebergTableMetadata &table_metadata,
	                                                 IcebergManifestContentType content,
	                                                 optional<int32_t> partition_spec_id = nullopt);
	//! The metadata of a manifest file, read from its Avro key-value metadata. 'path' names the manifest in errors.
	//! A v1 manifest without 'partition-spec-id' uses the table spec matching its own 'partition-spec'.
	//! The manifest-list descriptor supplies the content type when a v2+ writer omits it from the header.
	static IcebergManifestMetadata FromAvroMetadata(const InsertionOrderPreservingMap<Value> &metadata,
	                                                const string &path, const IcebergTableMetadata &table_metadata,
	                                                const IcebergManifest &descriptor);
	int32_t GetSchemaIdForWrite() const;

public:
	//! Absent when a V1 writer omitted its schema ID and its schema is no longer in the table's history.
	const optional<int32_t> schema_id;
	const int32_t partition_spec_id;
	const int32_t format_version;
	const IcebergManifestContentType content;
};

unordered_map<string, string> GetManifestMetadataMap(const IcebergTableMetadata &table_metadata,
                                                     const IcebergManifestMetadata &manifest_metadata);

//! Manifest attributes shared by in-memory content and Avro files.
struct IcebergManifest {
public:
	IcebergManifest(int32_t partition_spec_id, IcebergManifestContentType content, sequence_number_t sequence_number)
	    : partition_spec_id(partition_spec_id), content(content), sequence_number(sequence_number) {
	}

	//! Compute manifest attributes from content without taking ownership of its entries or assigning a file path.
	static IcebergManifest CreateFromEntries(ClientContext &context, sequence_number_t sequence_number,
	                                         const IcebergTableMetadata &table_metadata,
	                                         const IcebergManifestMetadata &manifest_metadata,
	                                         const vector<IcebergManifestEntry> &entries,
	                                         optional<int64_t> first_row_id);

public:
	//! The id of the partition spec referenced by this manifest (and the data files that are part of it)
	int32_t partition_spec_id;
	optional<sequence_number_t> first_row_id;
	//! either data or deletes
	IcebergManifestContentType content;
	//! Sequence number used for entry inheritance: transaction-local or persisted (0 for Iceberg v1).
	sequence_number_t sequence_number;
	optional<sequence_number_t> min_sequence_number;
	//! The count fields were optional in V1 manifest lists. A missing count means unknown/non-zero, not zero.
	optional<IcebergManifestCounts> counts;
	//! The field summaries of the partition (if present)
	ManifestPartitions partitions;

public:
	void SetCountsFromEntries(const vector<IcebergManifestEntry> &entries);
};

//! A descriptor for an existing Avro manifest, including its snapshot identity.
struct IcebergManifestFile : public IcebergManifest {
	IcebergManifestFile(string path, int64_t length, int64_t snapshot_id, IcebergManifest manifest)
	    : IcebergManifest(std::move(manifest)), manifest_path(std::move(path)), manifest_length(length),
	      added_snapshot_id(snapshot_id) {
	}

	//! Resolve inherited identities against this file before moving entries into a replacement.
	//! ADDED entries become EXISTING and explicit identities are preserved. Previously DELETED entries are
	//! dropped: a tombstone belongs only to the snapshot that deleted the file (Apache Iceberg semantics).
	vector<IcebergManifestEntry> PrepareEntriesForRewrite(vector<IcebergManifestEntry> entries) const;
	static IcebergManifestFile FromRootReference(const string &table_location, const IcebergTableMetadata &metadata,
	                                             shared_ptr<const IcebergManifestRef> ref,
	                                             IcebergManifestContentType content);
	optional<idx_t> DeclaredEntryCount() const;
	void ValidateHeader(const IcebergManifestMetadata &header) const;
	void ValidateRootEntryCount(idx_t actual) const;

	string manifest_path;
	int64_t manifest_length;
	int64_t added_snapshot_id;
	//! The Avro manifest's encryption metadata, retained when carrying its reference into a V4 root.
	Value key_metadata;
	//! For an Avro child of a Parquet root, the entry count and visibility bitmap belong to this snapshot.
	shared_ptr<const IcebergManifestRef> root_reference;
};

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

//! Contains only descriptors for written Avro files; in-memory scan entries cannot be added to this list.
struct IcebergManifestList {
public:
	explicit IcebergManifestList(const string &path) : path(path) {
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
	static LogicalType FieldSummaryType();
	static Value FieldSummaryFieldIds();
	static void LoadManifestFiles(const IcebergSnapshotScanInfo &snapshot_info, const IcebergTableMetadata &metadata,
	                              ClientContext &context, vector<IcebergManifestListEntry> &result,
	                              IcebergFileSecret file_secret = {},
	                              optional_ptr<const string> moved_table_location = nullptr);
	static unique_ptr<IcebergManifestList> Load(const string &iceberg_path, const IcebergTableMetadata &metadata,
	                                            const IcebergSnapshotScanInfo &snapshot_info, ClientContext &context,
	                                            const IcebergOptions &options, IcebergFileSecret file_secret = {});

private:
	string path;
	vector<IcebergManifestListEntry> manifest_entries;
};

namespace manifest_list {

static constexpr const int32_t MANIFEST_PATH = 500;
static constexpr const int32_t MANIFEST_LENGTH = 501;
static constexpr const int32_t PARTITION_SPEC_ID = 502;
static constexpr const int32_t CONTENT = 517;
static constexpr const int32_t SEQUENCE_NUMBER = 515;
static constexpr const int32_t MIN_SEQUENCE_NUMBER = 516;
static constexpr const int32_t ADDED_SNAPSHOT_ID = 503;
static constexpr const int32_t ADDED_FILES_COUNT = 504;
static constexpr const int32_t EXISTING_FILES_COUNT = 505;
static constexpr const int32_t DELETED_FILES_COUNT = 506;
static constexpr const int32_t ADDED_ROWS_COUNT = 512;
static constexpr const int32_t EXISTING_ROWS_COUNT = 513;
static constexpr const int32_t DELETED_ROWS_COUNT = 514;
static constexpr const int32_t PARTITIONS = 507;
static constexpr const int32_t PARTITIONS_ELEMENT = 508;
static constexpr const int32_t FIELD_SUMMARY_CONTAINS_NULL = 509;
static constexpr const int32_t FIELD_SUMMARY_CONTAINS_NAN = 518;
static constexpr const int32_t FIELD_SUMMARY_LOWER_BOUND = 510;
static constexpr const int32_t FIELD_SUMMARY_UPPER_BOUND = 511;
static constexpr const int32_t KEY_METADATA = 519;
static constexpr const int32_t FIRST_ROW_ID = 520;

void WriteToFile(const IcebergTableMetadata &table_metadata, const IcebergManifestList &manifest_list,
                 CopyFunction &copy_function, DatabaseInstance &db, ClientContext &context);

} // namespace manifest_list

} // namespace duckdb
