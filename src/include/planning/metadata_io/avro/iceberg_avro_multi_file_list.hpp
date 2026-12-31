#pragma once

#include "planning/iceberg_file_secret.hpp"

#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/set.hpp"

#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "iceberg_options.hpp"
#include "planning/iceberg_manifest_read_state.hpp"
#include "planning/snapshot/iceberg_snapshot_scan_info.hpp"

namespace duckdb {

class IcebergMetadataReservation;

enum class AvroScanInfoType : uint8_t { MANIFEST_LIST, MANIFEST_FILE };

class IcebergAvroScanInfo : public TableFunctionInfo {
public:
	IcebergAvroScanInfo(AvroScanInfoType type, const IcebergTableMetadata &metadata,
	                    const IcebergSnapshotScanInfo &snapshot_info);
	virtual ~IcebergAvroScanInfo();

public:
	idx_t IcebergVersion() const {
		return metadata.iceberg_version;
	}

public:
	AvroScanInfoType type;
	const IcebergTableMetadata &metadata;
	IcebergFileSecret file_secret;
	const IcebergSnapshotScanInfo &snapshot_info;

public:
	template <class TARGET>
	TARGET &Cast() {
		if (type != TARGET::TYPE) {
			throw InternalException("Failed to cast AvroScanInfo to type - AvroScanInfo type mismatch");
		}
		return reinterpret_cast<TARGET &>(*this);
	}

	template <class TARGET>
	const TARGET &Cast() const {
		if (type != TARGET::TYPE) {
			throw InternalException("Failed to cast AvroScanInfo to type - AvroScanInfo type mismatch");
		}
		return reinterpret_cast<const TARGET &>(*this);
	}
};

class IcebergManifestListScanInfo : public IcebergAvroScanInfo {
public:
	static constexpr const AvroScanInfoType TYPE = AvroScanInfoType::MANIFEST_LIST;

public:
	IcebergManifestListScanInfo(const IcebergTableMetadata &metadata, const IcebergSnapshotScanInfo &snapshot_info,
	                            vector<IcebergManifestListEntry> &result);
	virtual ~IcebergManifestListScanInfo();

public:
	vector<IcebergManifestListEntry> &result;
	optional_ptr<IcebergMetadataReservation> descriptor_memory;
};

class IcebergManifestFileScanInfo : public IcebergAvroScanInfo {
public:
	static constexpr const AvroScanInfoType TYPE = AvroScanInfoType::MANIFEST_FILE;

public:
	IcebergManifestFileScanInfo(ClientContext &context, const IcebergTableMetadata &metadata,
	                            const IcebergSnapshotScanInfo &snapshot_info,
	                            vector<IcebergManifestListEntry> &manifest_files, const IcebergOptions &options,
	                            FileSystem &fs, const string &iceberg_pat,
	                            optional_ptr<ManifestEntryReadState> read_state, vector<idx_t> manifest_indexes,
	                            bool project_file_paths = false);
	virtual ~IcebergManifestFileScanInfo();

	idx_t GetManifestIndex(idx_t scan_index) const;
	mutex &GetManifestLock(idx_t manifest_index);
	void SetManifestMetadata(idx_t manifest_index, IcebergManifestMetadata header);

	//! Adds entries in Avro block order, as files without a first_row_id inherit row ids in that order
	void AddEntries(idx_t batch_index, idx_t manifest_index, vector<IcebergManifestEntry> entries);
	void FinishBatch(idx_t batch_index);
	//! Call once every reader is done
	void FlushBatches();

private:
	void PublishEntries(idx_t manifest_index, vector<IcebergManifestEntry> &entries);

public:
	vector<IcebergManifestListEntry> &manifest_files;
	//! Maps the compact multi-file scan index to the owning manifest-list entry.
	vector<idx_t> manifest_indexes;
	//! A manifest Avro file can now be scanned by multiple workers, one per Avro block.
	//! Serialize writes to each owning manifest-list entry while retaining parallelism
	//! between different manifest files.
	vector<unique_ptr<mutex>> manifest_locks;
	const IcebergOptions &options;
	FileSystem &fs;
	string iceberg_path;
	const bool project_file_paths;
	bool retain_manifest_headers = false;
	//! partition_field_id -> semantic column type (e.g. INTEGER for DAY)
	map<idx_t, LogicalType> partition_field_id_to_type;
	//! Resolve a mixed-type field ID against the spec of the manifest that supplied its value.
	map<int32_t, map<idx_t, LogicalType>> partition_types_by_spec;
	optional_ptr<ManifestEntryReadState> read_state;
	//! One increment per initialized manifest / converted chunk, never per entry.
	atomic<idx_t> manifest_parses {0};
	atomic<idx_t> manifest_entries_converted {0};

private:
	struct PendingBatch {
		idx_t manifest_index = 0;
		vector<IcebergManifestEntry> entries;
	};
	mutex batch_lock;
	idx_t next_batch_index = 0;
	map<idx_t, PendingBatch> pending_batches;
	set<idx_t> finished_batches;
};

class IcebergAvroMultiFileList : public SimpleMultiFileList {
public:
	IcebergAvroMultiFileList(shared_ptr<IcebergAvroScanInfo> info, vector<OpenFileInfo> paths);
	virtual ~IcebergAvroMultiFileList();

public:
	shared_ptr<IcebergAvroScanInfo> info;
};

} // namespace duckdb
