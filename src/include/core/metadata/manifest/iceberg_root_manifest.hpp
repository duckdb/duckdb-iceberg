#pragma once

#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/partition/iceberg_partition.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"

#include <variant>

namespace duckdb {

enum class IcebergTrackingStatus : uint8_t { EXISTING = 0, ADDED = 1, DELETED = 2, REPLACED = 3, MODIFIED = 4 };

//! Root entries carry explicit identities. Leaf entries may inherit them from the manifest reference.
struct IcebergTracking {
	IcebergTrackingStatus status = IcebergTrackingStatus::EXISTING;
	optional<int64_t> snapshot_id;
	optional<int64_t> modified_snapshot_id;
	optional<int64_t> sequence_number;
	optional<int64_t> file_sequence_number;
	optional<int64_t> first_row_id;
};

struct IcebergManifestTracking : public IcebergTracking {
	//! Encoded leaf entry positions changed in modified_snapshot_id.
	optional<vector<data_t>> deleted_positions;
	optional<vector<data_t>> replaced_positions;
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
	IcebergTracking tracking;
	optional<IcebergDeletionVectorRef> deletion_vector;
	optional<vector<IcebergColumnFile>> column_files;
};

//! Manifest statistics on the root entry. Its target determines manifest_info.format_version.
struct IcebergManifestInfo {
	//! Encoded positions of all non-live entries in the referenced manifest.
	optional<vector<data_t>> dv;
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

//! Immutable contents of a carried-forward data or delete manifest, in original entry order.
template <IcebergManifestContentType CONTENT>
struct IcebergAvroManifest {
	//! manifest_info.format_version on the parent. The Avro header retains the actual writer version.
	static constexpr int32_t MANIFEST_INFO_FORMAT_VERSION = 0;

	IcebergAvroManifest(IcebergManifestMetadata metadata_p, shared_ptr<const vector<IcebergManifestEntry>> entries_p)
	    : metadata(std::move(metadata_p)), entries(std::move(entries_p)) {
		if (metadata.content != CONTENT) {
			throw InternalException("Cannot use an Avro %s manifest as a %s manifest",
			                        IcebergManifestContentTypeToString(metadata.content),
			                        IcebergManifestContentTypeToString(CONTENT));
		}
		if (!entries) {
			throw InternalException("A loaded Avro manifest requires an entry vector");
		}
	}

	IcebergManifestMetadata metadata;
	//! Can share the entries owned by an IcebergManifestListEntry or the Avro manifest cache.
	shared_ptr<const vector<IcebergManifestEntry>> entries;
};

using IcebergAvroDataManifest = IcebergAvroManifest<IcebergManifestContentType::DATA>;
using IcebergAvroDeleteManifest = IcebergAvroManifest<IcebergManifestContentType::DELETE>;

//! Parquet manifests store schema-id and format-version in the file header.
struct IcebergTrackedManifestHeader {
	static constexpr int32_t FORMAT_VERSION = 4;
	int32_t schema_id = 0;
	int32_t format_version = FORMAT_VERSION;
};

struct IcebergLeafManifest : public IcebergTrackedManifestHeader {
	vector<IcebergTrackedDataFile> entries;
};

struct IcebergLeafManifestRef {
	//! Column files belong to the root entry and can be present before the leaf is loaded.
	optional<vector<IcebergColumnFile>> column_files;
	shared_ptr<const IcebergLeafManifest> manifest;
};

struct IcebergDataManifestRef : public IcebergManifestRef {
	//! The target selects the encoding even when its manifest pointer is still null.
	std::variant<shared_ptr<const IcebergAvroDataManifest>, IcebergLeafManifestRef> target;

	int32_t GetManifestFormatVersion() const {
		return std::holds_alternative<IcebergLeafManifestRef>(target)
		           ? IcebergLeafManifest::FORMAT_VERSION
		           : IcebergAvroDataManifest::MANIFEST_INFO_FORMAT_VERSION;
	}
};

struct IcebergDeleteManifestRef : public IcebergManifestRef {
	//! Delete manifests can only be carried forward from an Avro manifest.
	shared_ptr<const IcebergAvroDeleteManifest> target;

	static constexpr int32_t GetManifestFormatVersion() {
		return IcebergAvroDeleteManifest::MANIFEST_INFO_FORMAT_VERSION;
	}
};

//! The active alternative represents content_type (DATA = 0, DATA_MANIFEST = 3, DELETE_MANIFEST = 4).
using IcebergTrackedFile = std::variant<IcebergTrackedDataFile, IcebergDataManifestRef, IcebergDeleteManifestRef>;

struct IcebergRootManifest : public IcebergTrackedManifestHeader {
	vector<IcebergTrackedFile> entries;
};

} // namespace duckdb
