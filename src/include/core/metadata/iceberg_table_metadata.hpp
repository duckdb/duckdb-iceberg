#pragma once

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/storage/external_file_cache/caching_file_system_wrapper.hpp"

#include "core/metadata/schema/iceberg_column_definition.hpp"
#include "core/metadata/schema/iceberg_table_schema.hpp"
#include "core/metadata/schema/iceberg_field_mapping.hpp"
#include "core/metadata/snapshot/iceberg_snapshot.hpp"
#include "core/metadata/partition/iceberg_partition_spec.hpp"
#include "core/metadata/sort/iceberg_sort_order.hpp"
#include "iceberg_options.hpp"
#include "rest_catalog/objects/list.hpp"
#include "rest_catalog/objects/snapshot_references.hpp"
#include "planning/snapshot/iceberg_snapshot_scan_info.hpp"

namespace duckdb {

// common Iceberg table property keys
const string WRITE_UPDATE_MODE = "write.update.mode";
const string WRITE_DELETE_MODE = "write.delete.mode";
const string WRITE_MERGE_MODE = "write.merge.mode";
const string WRITE_DELETE_ISOLATION_LEVEL = "write.delete.isolation-level";
const string WRITE_FORMAT_DEFAULT = "write.format.default";
const string WRITE_DELETE_FORMAT_DEFAULT = "write.delete.format.default";
const string WRITE_PARQUET_COMPRESSION_CODEC = "write.parquet.compression-codec";
const string WRITE_DELETE_PARQUET_COMPRESSION_CODEC = "write.delete.parquet.compression-codec";

//! How many data files one v2 position delete file may hold deletes for, from `write.delete.granularity`.
enum class IcebergDeleteGranularity : uint8_t { FILE, PARTITION };

struct IcebergMetadataLogItem {
public:
	IcebergMetadataLogItem(const string &path, timestamp_ms_t timestamp_ms)
	    : metadata_file(path), timestamp_ms(timestamp_ms) {
	}

public:
	string metadata_file;
	timestamp_ms_t timestamp_ms;
};

//! One blob of a table statistics file, as listed in the table metadata ("blob-metadata")
struct IcebergStatisticsBlob {
public:
	//! The number of distinct values the blob records, when it is a theta sketch of one field
	optional<int64_t> GetDistinctCount() const;

public:
	string type;
	int64_t snapshot_id = 0;
	int64_t sequence_number = 0;
	vector<int32_t> fields;
	unordered_map<string, string> properties;
};

//! A table statistics file (Puffin), one entry of the table metadata's "statistics" list
struct IcebergStatisticsFile {
public:
	//! The number of distinct values of the field, when the file records a theta sketch for it
	optional<int64_t> GetDistinctCount(int32_t field_id) const;

public:
	int64_t snapshot_id = 0;
	string path;
	int64_t file_size_in_bytes = 0;
	int64_t file_footer_size_in_bytes = 0;
	vector<IcebergStatisticsBlob> blobs;
};

struct IcebergTableMetadataSchemas {
public:
	IcebergTableMetadataSchemas() = default;
	explicit IcebergTableMetadataSchemas(map<int32_t, shared_ptr<const IcebergTableSchema>> schemas_p)
	    : schemas(std::move(schemas_p)) {
		for (auto &[_, schema] : schemas) {
			if (!schema) {
				throw InternalException("Can't create IcebergTableMetadataSchemas from NULL schema(s)");
			}
		}
	}

public:
	//! Find the highest schema id containing a field, including a field that has since been dropped.
	optional_ptr<const IcebergTableSchema> FindSchemaWithFieldId(int32_t field_id) const;
	optional_ptr<const IcebergColumnDefinition> FindColumnByFieldId(int32_t field_id) const;
	const IcebergTableSchema &GetSchemaFromId(int32_t schema_id) const;
	//! Visit schemas in ascending schema-id order.
	void ForEachSchema(const std::function<void(const IcebergTableSchema &)> &callback) const;
	bool IsEmpty() const;
	const IcebergTableSchema &AddSchemaOrGetExisting(shared_ptr<IcebergTableSchema> schema);

private:
	//! schema_id -> schema
	map<int32_t, shared_ptr<const IcebergTableSchema>> schemas;
};

//! A structure to store "LoadTableResult" information that changes as a transaction goes on
//! Everything is parsed from a load table result, but if a transaction changes a schema, those schema
//! updates are reflected here and never within the catalog that lives beyond transactions
struct IcebergTableMetadata {
public:
	IcebergTableMetadata(const IcebergTableMetadata &) = delete;
	IcebergTableMetadata &operator=(const IcebergTableMetadata &) = delete;
	IcebergTableMetadata(IcebergTableMetadata &&) = default;
	IcebergTableMetadata &operator=(IcebergTableMetadata &&) = default;

public:
	//! Opens `file` with its extended information, such as its named secret
	static rest_api_objects::TableMetadata Parse(const OpenFileInfo &file, FileSystem &fs,
	                                             const string &metadata_compression_codec);
	static IcebergTableMetadata FromTableMetadata(const rest_api_objects::TableMetadata &table_metadata);
	IcebergTableMetadata Copy() const;
	static string GetMetaDataPath(ClientContext &context, const string &path, FileSystem &fs,
	                              const IcebergOptions &options);
	optional_ptr<const IcebergSnapshot> GetLatestSnapshot() const;
	//! The branch or tag named 'ref_name', if the metadata has it
	optional_ptr<const rest_api_objects::SnapshotReference> FindRef(const string &ref_name) const;
	//! The same, as a copy. Metadata without refs, written before they existed, has 'main' at the current snapshot.
	optional<rest_api_objects::SnapshotReference> GetRef(const string &ref_name) const;
	//! Every ref by name, including that 'main' of metadata without refs
	vector<pair<string, rest_api_objects::SnapshotReference>> GetRefs() const;
	//! Whether 'ref' is a tag or a branch. The type is compared case-insensitively; a type other than branch or tag
	//! throws.
	static bool IsTag(const rest_api_objects::SnapshotReference &ref);
	static bool IsBranch(const rest_api_objects::SnapshotReference &ref);
	//! The snapshot a branch or tag points at. Throws if there is no such ref. 'main' without a ref is the current
	//! snapshot, as in metadata written before refs existed, or none for a table without snapshots.
	optional_ptr<const IcebergSnapshot> GetRefSnapshot(const string &ref_name) const;
	const IcebergTableSchema &GetLatestSchema() const;
	bool HasPartitionSpec() const;
	const IcebergPartitionSpec &GetLatestPartitionSpec() const;
	const unordered_map<int32_t, IcebergPartitionSpec> &GetPartitionSpecs() const;

	bool HasSortOrder() const;
	const IcebergSortOrder &GetLatestSortOrder() const;
	const unordered_map<int32_t, IcebergSortOrder> &GetSortOrderSpecs() const;

	optional_ptr<const IcebergSnapshot> GetSnapshotById(int64_t snapshot_id) const;
	optional_ptr<const IcebergSnapshot> GetSnapshotByTimestampMS(timestamp_ms_t timestamp) const;

	//! Version extraction and identification
	static bool UnsafeVersionGuessingEnabled(ClientContext &context);
	static string GetTableVersionFromHint(const string &path, FileSystem &fs, string version_format);
	static string GuessTableVersion(const string &meta_path, FileSystem &fs, const IcebergOptions &options);
	static string PickTableVersion(const vector<OpenFileInfo> &found_metadata, const string &glob);

	//! Internal JSON parsing functions
	optional_ptr<const IcebergSnapshot> FindSnapshotByIdInternal(int64_t target_id) const;
	const IcebergTableSchema &GetSchemaFromId(int32_t schema_id) const;
	optional_ptr<const IcebergColumnDefinition> FindColumnByFieldId(int32_t field_id) const;
	optional_ptr<const IcebergPartitionSpec> FindPartitionSpecById(int32_t spec_id) const;
	optional_ptr<const IcebergSortOrder> FindSortOrderById(int32_t sort_id) const;
	optional_ptr<const IcebergStatisticsFile> FindStatisticsFile(int64_t snapshot_id) const;
	IcebergSnapshotScanInfo GetSnapshot(const IcebergSnapshotLookup &lookup) const;

	const string &GetLocation() const;
	const string GetDataPath(FileSystem &fs) const;
	const string GetMetadataPath(FileSystem &fs) const;

	bool HasLastColumnId() const;
	idx_t GetLastColumnId() const;

	bool HasLastPartitionId() const;
	int32_t GetLastPartitionFieldId() const;

	const case_insensitive_map_t<string> &GetTableProperties() const;
	string GetTableProperty(string property_string) const;
	//! Whether the given write mode property is explicitly set to copy-on-write
	bool UsesCopyOnWrite(const string &write_mode_property) const;
	static void VerifyNotReservedProperty(const string &key, const string &operation);
	string GetDeleteCompressionCodec() const;
	//! 'write.delete.target-file-size-bytes': a positive integer, 64 MB when unset
	idx_t GetDeleteTargetFileSize() const;
	//! 'write.delete.granularity': 'file' when unset, else 'file' or 'partition'
	IcebergDeleteGranularity GetDeleteGranularity() const;
	//! Whether the given write mode property (write.delete.mode, write.update.mode or write.merge.mode) allows
	//! writing merge-on-read delete files
	bool AllowsMergeOnRead(const string &write_mode_property) const;
	void VerifyDataFileFormat() const;
	void VerifyDeleteFileFormat() const;
	string ToJSON() const;
	void WriteMetadata(ClientContext &context, const string &path) const;
	bool WriteVersionHint(ClientContext &context, const string &path, const string &metadata_json_path) const;

public:
	void SetCurrentSchemaId(int32_t schema_id);
	int32_t GetCurrentSchemaId() const;

	const IcebergTableMetadataSchemas &GetSchemas() const;
	IcebergTableMetadataSchemas &GetSchemasMutable();

private:
	JSONMutableValue SchemasToJSON(JSONWriter &writer) const;
	JSONMutableValue PartitionsToJSON(JSONWriter &writer) const;
	JSONMutableValue TablePropertiesToJSON(JSONWriter &writer) const;
	JSONMutableValue SnapshotsToJSON(JSONWriter &writer) const;
	JSONMutableValue SnapshotLogToJSON(JSONWriter &writer) const;
	JSONMutableValue SortOrdersToJSON(JSONWriter &writer) const;

public:
	string table_uuid;
	string location;

	int32_t iceberg_version = 1;
	int32_t default_spec_id = 0;
	optional<int64_t> next_row_id;
	optional_idx default_sort_order_id;

	optional<int64_t> current_snapshot_id;
	int64_t last_sequence_number = 0;
	timestamp_ms_t last_updated_ms {0};

	optional_idx last_column_id;
	optional_idx last_partition_field_id;

	//! partition_spec_id -> partition spec
	unordered_map<int32_t, IcebergPartitionSpec> partition_specs;
	//! sort_order_id -> sort spec
	unordered_map<int32_t, IcebergSortOrder> sort_specs;
	//! snapshot_id -> snapshot
	unordered_map<int64_t, IcebergSnapshot> snapshots;
	//! Branch and tag references, including their optional retention settings
	//! An absent value denotes legacy implicit main; an explicit empty map does not.
	optional<rest_api_objects::SnapshotReferences> refs;
	//! History of refs.main per Iceberg spec "snapshot-log": (snapshot_id, raw millis)
	//! pairs recording each change to current-snapshot-id, sorted ascending by ms.
	//! Used for spec-compliant point-in-time resolution; side-branch commits are absent.
	//! Stored as raw millis (matching the REST API representation and last_updated_ms)
	//! to keep all timestamp comparisons in a single unit.
	vector<pair<int64_t /*snapshot_id*/, timestamp_ms_t>> snapshot_log;
	//! Table statistics files, at most one per snapshot
	vector<IcebergStatisticsFile> statistics;
	//! Partition statistics files, at most one per snapshot
	vector<IcebergStatisticsFile> partition_statistics;
	vector<IcebergFieldMapping> mappings;

	//! Custom write paths from table properties
	string write_data_path;
	string write_metadata_path;

	//! table properties
	case_insensitive_map_t<string> table_properties;

	vector<IcebergMetadataLogItem> metadata_log;

public:
	explicit IcebergTableMetadata(IcebergTableMetadataSchemas schemas);

private:
	int32_t current_schema_id = 0;
	IcebergTableMetadataSchemas schemas;
};

} // namespace duckdb
