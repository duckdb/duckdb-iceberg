#pragma once

#include "common/iceberg_constants.hpp"
#include "common/iceberg_metadata_reservation.hpp"
#include "core/metadata/manifest/iceberg_avro_manifest.hpp"
#include <roaring/roaring.hh>
#include "core/metadata/partition/iceberg_partition.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"

#include <roaring/roaring.hh>
#include <variant>

namespace duckdb {

namespace tracked_file {
constexpr int32_t SNAPSHOT_TIMESTAMP = 8; // Within the tracking struct
enum TrackedFileField : int32_t {
	CONTENT_TYPE = 134,
	TRACKING = 147,
	LOCATION = 100,
	FILE_FORMAT = 101,
	FILE_SIZE = 104,
	RECORD_COUNT = 103,
	KEY_METADATA = 131,
	SPLIT_OFFSETS = 132,
	SPEC_ID = 141,
	PARTITION = 102,
	SORT_ORDER_ID = 140,
	CONTENT_STATS = 146,
	TIGHT_STATS = 151,
	MANIFEST_INFO = 150,
	DELETION_VECTOR = 148,
	COLUMN_FILES = 158
};

enum TrackedFileContent : int32_t { DATA = 0, DATA_MANIFEST = 3, DELETE_MANIFEST = 4 };

//! Decode the base ID of a stats struct for a table column or a stats-only field.
inline optional<int32_t> ColumnIdFromStatsId(int32_t base) {
	if (base >= 10000 && base < 200000000 && (base - 10000) % 200 == 0) {
		return (base - 10000) / 200;
	}
	return nullopt;
}

} // namespace tracked_file

enum class IcebergTrackingStatus : uint8_t { EXISTING = 0, ADDED = 1, DELETED = 2, REPLACED = 3, MODIFIED = 4 };

//! Root entries carry explicit identities. Leaf entries may inherit them from the manifest reference.
struct IcebergTracking {
	bool IsLive() const {
		return status != IcebergTrackingStatus::DELETED && status != IcebergTrackingStatus::REPLACED;
	}
	IcebergTrackingStatus status = IcebergTrackingStatus::EXISTING;
	optional<int64_t> snapshot_id;
	optional<int64_t> modified_snapshot_id;
	optional<int64_t> sequence_number;
	optional<int64_t> file_sequence_number;
	optional<int64_t> first_row_id;
	optional<timestamp_tz_t> snapshot_timestamp;
};

struct IcebergManifestTracking : public IcebergTracking {
	//! Physical leaf entry positions changed in modified_snapshot_id.
	optional<roaring::Roaring> deleted_positions;
	optional<roaring::Roaring> replaced_positions;
};

struct IcebergFieldStats {
	//! Typed bounds, including struct values for geo bounds. A null Value means unknown.
	Value lower_bound;
	Value upper_bound;
	optional<int64_t> value_count;
	optional<int64_t> null_value_count;
	optional<int64_t> nan_value_count;
	optional<int64_t> total_bytes;
};

//! Fields common to the three tracked_file alternatives.
struct IcebergTrackedFileFields {
	void BindContentStats(const IcebergTableSchema &schema, IcebergFileMetrics &metrics) const;

	string location;
	string file_format;
	int64_t file_size_in_bytes = 0;
	int64_t record_count = 0;
	optional<vector<data_t>> key_metadata;
	optional<vector<int64_t>> split_offsets;
	//! On a manifest reference the spec ID is absent when entries use different specs.
	optional<int32_t> spec_id;
	optional<vector<IcebergPartitionInfo>> partition;
	optional<int32_t> sort_order_id;
	//! Keyed by table field ID. Absent bounds or counts represent unknown statistics.
	optional<unordered_map<int32_t, IcebergFieldStats>> content_stats;
	optional<bool> tight_stats;
};

//! A row deletion vector in a Puffin file, colocated with the tracked data file it applies to.
struct IcebergDeletionVectorRef {
	string location;
	int64_t offset = 0;
	int64_t size_in_bytes = 0;
	int64_t cardinality = 0;
	optional<vector<data_t>> key_metadata;
};

struct IcebergColumnFile {
	string location;
	vector<int32_t> field_ids;
	string file_format;
	int64_t file_size_in_bytes = 0;
	optional<vector<data_t>> key_metadata;
};

struct IcebergTrackedDataFile : public IcebergTrackedFileFields {
	static constexpr auto CONTENT = tracked_file::DATA;

	IcebergTracking tracking;
	optional<IcebergDeletionVectorRef> deletion_vector;
	optional<vector<IcebergColumnFile>> column_files;
};

//! Manifest statistics on the root entry. Its target determines manifest_info.format_version.
struct IcebergManifestInfo {
	void CountEntry(IcebergTrackingStatus status, int64_t rows, bool remove = false);
	//! Row counts for the live status groups as recorded by this root, or unknown on BIGINT overflow.
	optional<int64_t> LiveRowCount() const;

	bool IsMasked(idx_t position) const {
		return dv && position < MUMBLING_MAX_POSITIONS && dv->contains(static_cast<uint32_t>(position));
	}

	//! Physical positions of all non-live entries in the referenced manifest.
	optional<roaring::Roaring> dv;
	int32_t added_files_count = 0;
	int32_t existing_files_count = 0;
	int32_t modified_files_count = 0;
	int32_t deleted_files_count = 0;
	int32_t replaced_files_count = 0;
	int64_t added_rows_count = 0;
	int64_t existing_rows_count = 0;
	int64_t modified_rows_count = 0;
	int64_t deleted_rows_count = 0;
	int64_t replaced_rows_count = 0;
	int64_t min_sequence_number = 0;
};

struct IcebergManifestRef : public IcebergTrackedFileFields {
	IcebergManifestTracking tracking;
	IcebergManifestInfo manifest_info;
};

//! Parquet manifests store schema-id and format-version in the file header.
struct IcebergTrackedManifestHeader {
	static constexpr int32_t FORMAT_VERSION = 4;
	int32_t schema_id = 0;
	int32_t format_version = FORMAT_VERSION;
};

struct IcebergLeafManifest : public IcebergTrackedManifestHeader {
	unique_ptr<IcebergMetadataReservation> memory;
	vector<IcebergTrackedDataFile> entries;
};

struct IcebergLeafManifestRef {
	//! Column files belong to the root entry and can be present before the leaf is loaded.
	optional<vector<IcebergColumnFile>> column_files;
	shared_ptr<const IcebergLeafManifest> manifest;
};

struct IcebergDataManifestRef : public IcebergManifestRef {
	static constexpr auto CONTENT = tracked_file::DATA_MANIFEST;

	//! Advance the leaf's row-ID cursor in physical order and resolve the identity of each visible file.
	optional<IcebergTracking> ResolveLiveTracking(const IcebergTrackedDataFile &file, idx_t position,
	                                              int64_t &next_row_id) const;

	//! The target selects the encoding even when its manifest pointer is still null.
	std::variant<shared_ptr<const IcebergAvroDataManifest>, IcebergLeafManifestRef> target;

	int32_t GetManifestFormatVersion() const {
		return std::holds_alternative<IcebergLeafManifestRef>(target)
		           ? IcebergLeafManifest::FORMAT_VERSION
		           : IcebergAvroDataManifest::MANIFEST_INFO_FORMAT_VERSION;
	}
};

struct IcebergDeleteManifestRef : public IcebergManifestRef {
	static constexpr auto CONTENT = tracked_file::DELETE_MANIFEST;

	//! Delete manifests can only be carried forward from an Avro manifest.
	shared_ptr<const IcebergAvroDeleteManifest> target;

	static constexpr int32_t GetManifestFormatVersion() {
		return IcebergAvroDeleteManifest::MANIFEST_INFO_FORMAT_VERSION;
	}
};

//! The active alternative represents content_type (DATA = 0, DATA_MANIFEST = 3, DELETE_MANIFEST = 4).
using IcebergTrackedFile = std::variant<IcebergTrackedDataFile, IcebergDataManifestRef, IcebergDeleteManifestRef>;

struct IcebergRootManifest : public IcebergTrackedManifestHeader {
	unique_ptr<IcebergMetadataReservation> memory;
	vector<IcebergTrackedFile> entries;
};

} // namespace duckdb
