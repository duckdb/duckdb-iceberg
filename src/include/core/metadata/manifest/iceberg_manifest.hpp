#pragma once

#include "duckdb/common/types.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/function/copy_function.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/common/insertion_order_preserving_map.hpp"

#include "core/metadata/schema/iceberg_table_schema.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "planning/snapshot/iceberg_snapshot_scan_info.hpp"

namespace duckdb {

struct IcebergTable;
struct IcebergManifestFile;
struct IcebergManifest;

using sequence_number_t = int64_t;

enum class IcebergManifestEntryContentType : uint8_t { DATA = 0, POSITION_DELETES = 1, EQUALITY_DELETES = 2 };

enum class IcebergManifestEntryStatusType : uint8_t { EXISTING = 0, ADDED = 1, DELETED = 2 };

string IcebergManifestEntryContentTypeToString(IcebergManifestEntryContentType type);
string IcebergManifestEntryStatusTypeToString(IcebergManifestEntryStatusType type);

//! Combined partition information for a single partition field in a data file
struct IcebergExtendedPartitionInfo {
	//! The partition field name
	string name;
	//! The source column id from the table schema
	uint64_t source_id = 0;
	//! The partition field id (unique within a partition spec)
	uint64_t field_id = 0;
	//! The partition transform applied to the source column
	IcebergTransform transform;
	//! The source column type from the table schema
	LogicalType source_type;
	//! The actual partition value for this data file
	Value value;

	bool operator==(const IcebergExtendedPartitionInfo &other) const {
		return field_id == other.field_id && value == other.value;
	}
	bool operator!=(const IcebergExtendedPartitionInfo &other) const {
		return !(*this == other);
	}
};

struct IcebergPartitionInfo {
	//! The partition field_id
	uint64_t field_id;
	//! The actual partition value for this data file
	Value value;

	bool operator==(const IcebergPartitionInfo &other) const {
		return field_id == other.field_id && value == other.value;
	}
	bool operator!=(const IcebergPartitionInfo &other) const {
		return !(*this == other);
	}
};

//! The partition a file belongs to: the per-field values, plus the spec they were produced with.
//! Partition values are only meaningful together with their spec, so the two travel as a pair.
struct IcebergPartition {
	int32_t partition_spec_id = 0;
	vector<IcebergPartitionInfo> fields;

public:
	//! Equal for two value lists exactly when they hold the same values by partition field id, in any order. A NULL
	//! value is kept apart from an empty string.
	static string ValuesKey(const vector<IcebergPartitionInfo> &fields);
};

struct IcebergDataFile {
public:
	static map<idx_t, LogicalType> GetFieldIdToTypeMapping(ClientContext &context,
	                                                       const IcebergSnapshotScanInfo &snapshot_info,
	                                                       const IcebergTableMetadata &metadata,
	                                                       const IcebergPartitionSpec &spec);
	static LogicalType PartitionStructType(const map<idx_t, LogicalType> &partition_field_id_to_type);
	static LogicalType GetType(const IcebergTableMetadata &metadata, const LogicalType &partition_type);
	// Get extended partition info. A data_file struct stores partition info as
	// struct {partition_name: val} (with partition field id for the struct key.
	// extended partition info returns extra information about these partitions
	// like source column id, source type, transform, and partition value.
	// Resolve source types in target_schema, falling back to historical schemas for dropped columns.
	const vector<IcebergExtendedPartitionInfo> GetExtendedPartitionInfo(ClientContext &context,
	                                                                    const IcebergTableMetadata &metadata,
	                                                                    const IcebergTableSchema &target_schema,
	                                                                    const IcebergPartitionSpec &spec) const;
	//! Whether a manifest of `spec` can be written: GetExtendedPartitionInfo needs a type for every field, and a
	//! field that is not void has one only while its source column is in one of the table's schemas.
	static bool CanWritePartitionSpec(ClientContext &context, const IcebergTableMetadata &metadata,
	                                  const IcebergPartitionSpec &spec);

public:
	void SetFirstRowId(optional<int64_t> first_row_id);
	bool HasFirstRowId() const;
	int64_t GetFirstRowId() const;
	bool IsDeletionVector() const;
	int64_t GetContentSizeInBytes() const;
	//! The only data file this delete file holds deletes for: its 'referenced_data_file', or for a position
	//! delete file the path both of its 'file_path' bounds agree on. Null if it may cover several data files.
	optional_ptr<const string> SingleReferencedDataFile() const;

public:
	IcebergManifestEntryContentType content;
	string file_path;
	string file_format;
	//! Combined partition information in partition spec order.
	//! Contains name, source_id, field_id, transform, source_type, and the actual partition value.
	vector<IcebergPartitionInfo> partition_info;
	int64_t record_count;

	int64_t file_size_in_bytes;
	unordered_map<int32_t, int64_t> column_sizes;
	unordered_map<int32_t, int64_t> value_counts;
	unordered_map<int32_t, int64_t> null_value_counts;
	unordered_map<int32_t, int64_t> nan_value_counts;
	//! source_id -> blob
	unordered_map<int32_t, Value> lower_bounds;
	unordered_map<int32_t, Value> upper_bounds;
	vector<int32_t> equality_ids;
	vector<int64_t> split_offsets;

	optional<int32_t> sort_order_id;

	optional<string> referenced_data_file;
	optional<int64_t> content_offset;
	optional<int64_t> content_size_in_bytes;

private:
	optional<int64_t> first_row_id;
};

//! An entry in a manifest file
struct IcebergManifestEntry {
public:
	IcebergManifestEntryStatusType status;
	IcebergDataFile data_file;

public:
	void SetSnapshotId(optional<int64_t> snapshot_id);
	bool HasSnapshotId() const;
	int64_t GetSnapshotId() const;
	//! The explicit snapshot id, or the one inherited from the manifest that holds this entry
	int64_t GetSnapshotId(const IcebergManifestFile &manifest_file) const;
	void SetSequenceNumber(optional<sequence_number_t> value);
	void SetFileSequenceNumber(optional<sequence_number_t> value);
	sequence_number_t GetSequenceNumber(const IcebergManifest &manifest_file) const;
	sequence_number_t GetFileSequenceNumber(const IcebergManifest &manifest_file) const;
	//! The explicit sequence number, or the one inherited from the manifest for ADDED entries.
	//! Empty for EXISTING/DELETED entries written without one (e.g. DELETED entries written by older Iceberg versions).
	optional<sequence_number_t> TryGetSequenceNumber(const IcebergManifest &manifest_file) const;
	optional<sequence_number_t> TryGetFileSequenceNumber(const IcebergManifest &manifest_file) const;
	optional<sequence_number_t> ExplicitSequenceNumber() const;
	optional<sequence_number_t> ExplicitFileSequenceNumber() const;

private:
	optional<int64_t> snapshot_id;
	optional<sequence_number_t> sequence_number;
	optional<sequence_number_t> file_sequence_number;
};

//! Manifest entries grouped by partition spec id, so each group can be written into a manifest declaring
//! that spec.
class IcebergManifestEntries;
using partitioned_manifest_entry_map_t = map<int32_t, IcebergManifestEntries>;

//! A file's partition values looked up by partition field id.
using partition_value_map_t = unordered_map<uint64_t, reference<const Value>>;

struct IcebergManifestListEntry;
struct IcebergManifestMetadata;

namespace manifest_file {

static constexpr const int32_t STATUS = 0;
static constexpr const int32_t SNAPSHOT_ID = 1;
static constexpr const int32_t SEQUENCE_NUMBER = 3;
static constexpr const int32_t FILE_SEQUENCE_NUMBER = 4;
static constexpr const int32_t DATA_FILE = 2;
static constexpr const int32_t CONTENT = 134;
static constexpr const int32_t FILE_PATH = 100;
static constexpr const int32_t FILE_FORMAT = 101;
static constexpr const int32_t PARTITION = 102;
static constexpr const int32_t RECORD_COUNT = 103;
static constexpr const int32_t FILE_SIZE_IN_BYTES = 104;
// static constexpr const int32_t BLOCK_SIZE_IN_BYTES = 105; // (deprecated)
// static constexpr const int32_t FILE_ORDINAL = 106; // (deprecated)
// static constexpr const int32_t SORT_COLUMNS = 107; // (deprecated)
// static constexpr const int32_t SORT_COLUMNS_ELEMENT = 112; // (deprecated)
static constexpr const int32_t COLUMN_SIZES = 108;
static constexpr const int32_t COLUMN_SIZES_KEY = 117;
static constexpr const int32_t COLUMN_SIZES_VALUE = 118;
static constexpr const int32_t VALUE_COUNTS = 109;
static constexpr const int32_t VALUE_COUNTS_KEY = 119;
static constexpr const int32_t VALUE_COUNTS_VALUE = 120;
static constexpr const int32_t NULL_VALUE_COUNTS = 110;
static constexpr const int32_t NULL_VALUE_COUNTS_KEY = 121;
static constexpr const int32_t NULL_VALUE_COUNTS_VALUE = 122;
static constexpr const int32_t NAN_VALUE_COUNTS = 137;
static constexpr const int32_t NAN_VALUE_COUNTS_KEY = 138;
static constexpr const int32_t NAN_VALUE_COUNTS_VALUE = 139;
// static constexpr const int32_t DISTINCT_COUNTS = 111; // (deprecated)
static constexpr const int32_t LOWER_BOUNDS = 125;
static constexpr const int32_t LOWER_BOUNDS_KEY = 126;
static constexpr const int32_t LOWER_BOUNDS_VALUE = 127;
static constexpr const int32_t UPPER_BOUNDS = 128;
static constexpr const int32_t UPPER_BOUNDS_KEY = 129;
static constexpr const int32_t UPPER_BOUNDS_VALUE = 130;
// static constexpr const int32_t KEY_METADATA = 131; // (optional)
static constexpr const int32_t SPLIT_OFFSETS = 132;
static constexpr const int32_t SPLIT_OFFSETS_ELEMENT = 133;
static constexpr const int32_t EQUALITY_IDS = 135;
static constexpr const int32_t EQUALITY_IDS_ELEMENT = 136;
static constexpr const int32_t SORT_ORDER_ID = 140;
static constexpr const int32_t FIRST_ROW_ID = 142;
static constexpr const int32_t REFERENCED_DATA_FILE = 143;
static constexpr const int32_t CONTENT_OFFSET = 144;
static constexpr const int32_t CONTENT_SIZE_IN_BYTES = 145;

//! Serialize content without a resolved manifest sequence number. ADDED entries may inherit it later.
idx_t WriteToFile(const IcebergTableMetadata &table_metadata, const IcebergManifestMetadata &manifest_metadata,
                  const vector<IcebergManifestEntry> &manifest_entries, const string &path, CopyFunction &copy_function,
                  DatabaseInstance &db, ClientContext &context);

} // namespace manifest_file

} // namespace duckdb
