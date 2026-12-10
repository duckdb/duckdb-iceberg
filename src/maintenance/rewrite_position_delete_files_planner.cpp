#include "maintenance/rewrite_position_delete_files_planner.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/logging/logger.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "core/metadata/iceberg_file_identity.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "iceberg_logging.hpp"
#include "iceberg_options.hpp"
#include "maintenance/maintenance_table_loader.hpp"
#include "maintenance/rewrite_data_files_executor.hpp"

#include <algorithm>
#include <map>

namespace duckdb {

namespace {

constexpr int64_t MIN_TARGET_FILE_SIZE_BYTES = 100;

//! The rewrite plans from the committed table, and the files it writes join the snapshot it planned from. Any
//! pending change to the table in this transaction is refused, a format-version upgrade included: after an upgrade to
//! v3 the new position delete files would land in a v3 snapshot, which the spec does not allow.
void ThrowIfTableHasPendingChanges(ClientContext &context, const IcebergTable &table_info) {
	auto &transaction = IcebergTransaction::Get(context, table_info.catalog);
	auto state = transaction.GetLatestTableState(table_info.GetTableKey());
	if (!state || state->IsMissing() || !state->GetInfo().transaction_data) {
		return;
	}
	ValidateRewriteTransaction(*state->GetInfo().transaction_data, REWRITE_POSITION_DELETE_FILES_NAME, false);
}

struct ResolvedSizes {
	int64_t target = 0;
	int64_t min = 0;
	int64_t max = 0;
};

ResolvedSizes ResolveSizes(const RewritePositionDeleteFilesPlanInput &input, const IcebergTableMetadata &metadata) {
	ResolvedSizes result;
	result.target = input.target_file_size_bytes ? input.target_file_size_bytes.value()
	                                             : NumericCast<int64_t>(metadata.GetDeleteTargetFileSize());
	//! Spark SizeBasedFileRewritePlanner defaults: min = 75% of target, max = 180% of target.
	result.min = input.min_file_size_bytes ? input.min_file_size_bytes.value() : (result.target * 3) / 4;
	result.max = input.max_file_size_bytes ? input.max_file_size_bytes.value() : (result.target * 9) / 5;
	//! Parse only compares explicit arguments. These checks run after the table property and the 75% / 180%
	//! defaults are filled in.
	if (result.target < MIN_TARGET_FILE_SIZE_BYTES) {
		throw InvalidInputException("%s: resolved 'target_file_size_bytes' (%lld) must be >= %lld bytes",
		                            REWRITE_POSITION_DELETE_FILES_NAME, result.target, MIN_TARGET_FILE_SIZE_BYTES);
	}
	if (result.min > result.max) {
		throw InvalidInputException("%s: resolved 'min_file_size_bytes' (%lld) must be <= 'max_file_size_bytes' (%lld)",
		                            REWRITE_POSITION_DELETE_FILES_NAME, result.min, result.max);
	}
	if (result.target <= result.min) {
		throw InvalidInputException(
		    "%s: resolved 'target_file_size_bytes' (%lld) must be > 'min_file_size_bytes' (%lld)",
		    REWRITE_POSITION_DELETE_FILES_NAME, result.target, result.min);
	}
	if (result.target >= result.max) {
		throw InvalidInputException(
		    "%s: resolved 'target_file_size_bytes' (%lld) must be < 'max_file_size_bytes' (%lld)",
		    REWRITE_POSITION_DELETE_FILES_NAME, result.target, result.max);
	}
	return result;
}

//! Spark SizeBasedFileRewritePlanner.filterFiles: rewrite undersized and oversized files, leave the rest alone.
bool IsCandidate(const IcebergDataFile &file, const RewritePositionDeleteFilesPlanInput &input,
                 const ResolvedSizes &sizes) {
	if (input.rewrite_all) {
		return true;
	}
	return file.file_size_in_bytes < sizes.min || file.file_size_in_bytes > sizes.max;
}

//! Spark SizeBasedFileRewritePlanner.filterFileGroups: enough files, enough content, or too much content.
//! A lone undersized file never qualifies without rewrite_all; a lone oversized one does.
bool DeleteGroupQualifies(const PositionDeleteRewriteGroup &group, const RewritePositionDeleteFilesPlanInput &input,
                          const ResolvedSizes &sizes) {
	if (input.rewrite_all) {
		return true;
	}
	auto count = NumericCast<int64_t>(group.files.size());
	if (count > 1 && count >= input.min_input_files) {
		return true;
	}
	//! Spark enoughContent and tooMuchContent use strict greater-than comparisons.
	if (count > 1 && group.total_bytes > sizes.target) {
		return true;
	}
	return group.total_bytes > sizes.max;
}

void AddToGroup(PositionDeleteRewriteGroup &group, const PositionDeleteRewriteFile &file) {
	if (group.files.empty()) {
		group.spec_id = file.manifest->partition_spec_id;
		group.partition_info = file.entry->data_file.partition_info;
		group.max_data_sequence_number = file.data_sequence_number;
	}
	group.files.push_back(file);
	group.total_bytes += file.entry->data_file.file_size_in_bytes;
	group.total_records += file.entry->data_file.record_count;
	group.max_data_sequence_number = MaxValue(group.max_data_sequence_number, file.data_sequence_number);
}

//! Iceberg Java BinPacking.ListPacker with a lookback of 1: files in path order fill a group until the next file
//! would push it over max_file_group_size_bytes. A file larger than the limit gets a group of its own.
void BinPackPartition(vector<PositionDeleteRewriteFile> &candidates, const RewritePositionDeleteFilesPlanInput &input,
                      const ResolvedSizes &sizes, vector<PositionDeleteRewriteGroup> &groups) {
	std::sort(candidates.begin(), candidates.end(),
	          [](const PositionDeleteRewriteFile &a, const PositionDeleteRewriteFile &b) {
		          return a.entry->data_file.file_path < b.entry->data_file.file_path;
	          });
	PositionDeleteRewriteGroup current;
	auto flush = [&]() {
		if (!current.files.empty() && DeleteGroupQualifies(current, input, sizes)) {
			groups.push_back(std::move(current));
		}
		current = PositionDeleteRewriteGroup();
	};
	for (auto &candidate : candidates) {
		auto size = candidate.entry->data_file.file_size_in_bytes;
		if (!current.files.empty() && current.total_bytes + size > input.max_file_group_size_bytes) {
			flush();
		}
		AddToGroup(current, candidate);
	}
	flush();
}

} // namespace

void VerifyRewritePositionDeletesVersion(const IcebergTableMetadata &metadata) {
	if (metadata.iceberg_version < 2) {
		throw NotImplementedException("%s on Iceberg V%d tables", REWRITE_POSITION_DELETE_FILES_NAME,
		                              metadata.iceberg_version);
	}
	if (metadata.iceberg_version > 3) {
		throw NotImplementedException("%s on Iceberg V%d tables", REWRITE_POSITION_DELETE_FILES_NAME,
		                              metadata.iceberg_version);
	}
}

RewritePositionDeleteFilesPlan PlanRewritePositionDeleteFiles(ClientContext &context,
                                                              const RewritePositionDeleteFilesPlanInput &input) {
	RewritePositionDeleteFilesPlan plan;
	auto &catalog = GetMaintenanceIcebergCatalog(context, input.table_name, REWRITE_POSITION_DELETE_FILES_NAME);
	plan.table_name = catalog.FoldName(input.table_name);
	plan.rewrite_all = input.rewrite_all;

	auto table_info_ptr = ReloadIcebergTableShared(context, plan.table_name, REWRITE_POSITION_DELETE_FILES_NAME);
	auto &table_info = *table_info_ptr;
	ThrowIfTableHasPendingChanges(context, table_info);
	auto &table_metadata = table_info.GetMetadata();
	VerifyRewritePositionDeletesVersion(table_metadata);
	auto sizes = ResolveSizes(input, table_metadata);
	plan.target_file_size_bytes = sizes.target;
	plan.granularity = table_metadata.GetDeleteGranularity();
	plan.deletion_vectors = table_metadata.iceberg_version >= 3;
	table_metadata.VerifyDeleteFileFormat();
	table_info.VerifyWriteEncryptionSupported();
	plan.table_info = std::move(table_info_ptr);

	auto latest_snapshot = table_metadata.GetLatestSnapshot();
	if (!latest_snapshot) {
		//! No snapshot, so nothing to rewrite. The operator only checks that the table still has none.
		return plan;
	}
	plan.starting_snapshot_id = latest_snapshot->snapshot_id;

	IcebergSnapshotScanInfo snapshot_info;
	snapshot_info.snapshot = latest_snapshot;
	snapshot_info.schema_id = table_metadata.GetCurrentSchemaId();

	//! Install vended storage secrets before reading manifest lists from object storage.
	table_info.LoadCredentials(context);

	//! Every manifest and entry is read, without pruning by the manifests' partition summaries: the dangling-record
	//! check needs every live data file, and summaries written by old writers can be wrong.
	IcebergOptions options;
	plan.manifest_list = shared_ptr<IcebergManifestList>(
	    IcebergManifestList::Load(table_metadata.GetLocation(), table_metadata, snapshot_info, context, options));

	//! Content file uniqueness allows one live entry per file. A file listed twice is left alone.
	unordered_map<IcebergFileIdentity, idx_t, IcebergFileIdentityHash> identity_count;
	vector<PositionDeleteRewriteFile> live_deletes;
	for (const auto &list_entry : plan.manifest_list->GetManifestFilesConst()) {
		if (list_entry.GetFile().content == IcebergManifestContentType::DATA) {
			continue;
		}
		auto &manifest = list_entry.GetManifest();
		for (const auto &entry : list_entry.GetManifestEntries()) {
			auto &delete_file = entry.data_file;
			if (entry.status == IcebergManifestEntryStatusType::DELETED ||
			    delete_file.content != IcebergManifestEntryContentType::POSITION_DELETES) {
				continue;
			}
			identity_count[IcebergFileIdentity(delete_file.file_path, delete_file.content_offset)]++;
			if (delete_file.IsDeletionVector()) {
				plan.data_files_with_deletion_vector.insert(*delete_file.referenced_data_file);
			}
			//! Equality deletes are not rewritten. Deletion vectors must not be in a v2 table; if one is, it stays.
			if (!StringUtil::CIEquals(delete_file.file_format, "parquet") || delete_file.content_offset) {
				continue;
			}
			if (!table_metadata.FindPartitionSpecById(manifest.partition_spec_id)) {
				throw InvalidInputException("Delete manifest references partition_spec_id %d which doesn't exist",
				                            manifest.partition_spec_id);
			}
			PositionDeleteRewriteFile file;
			file.manifest = &manifest;
			file.entry = &entry;
			file.data_sequence_number = entry.GetSequenceNumber(manifest);
			live_deletes.push_back(file);
		}
	}

	//! Group by spec and partition, in a stable order. Files of two specs never share a group: the output takes the
	//! group's spec and partition, and would stop applying to the data files of the other spec.
	std::map<string, vector<PositionDeleteRewriteFile>> candidates_by_partition;
	unordered_set<string> partitions_with_duplicates;
	idx_t live_count = 0;
	for (auto &file : live_deletes) {
		auto &delete_file = file.entry->data_file;
		IcebergPartition partition {file.manifest->partition_spec_id, delete_file.partition_info};
		if (identity_count[IcebergFileIdentity(delete_file.file_path, delete_file.content_offset)] > 1) {
			partitions_with_duplicates.insert(partition.GroupKey());
			continue;
		}
		live_count++;
		//! v3 converts every position delete file: a deletion vector replaces all of its data file's position deletes.
		if (!plan.deletion_vectors && !IsCandidate(delete_file, input, sizes)) {
			continue;
		}
		candidates_by_partition[partition.GroupKey()].push_back(file);
	}
	for (auto &partition : candidates_by_partition) {
		if (!plan.deletion_vectors) {
			BinPackPartition(partition.second, input, sizes, plan.groups);
			continue;
		}
		//! A partition is converted whole, so that no position delete file of a data file that gets a deletion vector
		//! is left behind. One listed twice can't be removed, so its partition stays unchanged.
		if (partitions_with_duplicates.count(partition.first)) {
			continue;
		}
		PositionDeleteRewriteGroup group;
		for (auto &file : partition.second) {
			AddToGroup(group, file);
		}
		plan.groups.push_back(std::move(group));
	}
	DUCKDB_LOG(context, IcebergLogType, "%s: live_position_delete_files=%llu partitions=%llu groups=%llu",
	           REWRITE_POSITION_DELETE_FILES_NAME, static_cast<uint64_t>(live_count),
	           static_cast<uint64_t>(candidates_by_partition.size()), static_cast<uint64_t>(plan.groups.size()));
	return plan;
}

} // namespace duckdb
