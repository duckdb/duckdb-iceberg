#include "catalog/rest/api/iceberg_manifest_merge.hpp"

#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/logging/logger.hpp"

#include "catalog/rest/api/iceberg_table_update.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/api/catalog_utils.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/iceberg_file_credentials.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/snapshot/iceberg_snapshot_writer.hpp"
#include "planning/metadata_io/avro/avro_scan.hpp"
#include "planning/metadata_io/manifest/iceberg_manifest_reader.hpp"

#include <algorithm>
#include <string>

namespace duckdb {

//===--------------------------------------------------------------------===//
// Config
//===--------------------------------------------------------------------===//
namespace {

constexpr const char *MERGE_ENABLED = "commit.manifest-merge.enabled";
constexpr const char *MIN_COUNT_TO_MERGE = "commit.manifest.min-count-to-merge";
constexpr const char *TARGET_SIZE_BYTES = "commit.manifest.target-size-bytes";

//! Aligned with Apache Iceberg Java defaults (the authoritative reference).
constexpr bool MERGE_ENABLED_DEFAULT = true;
constexpr idx_t MIN_COUNT_TO_MERGE_DEFAULT = 100;
constexpr int64_t TARGET_SIZE_BYTES_DEFAULT = 8 * 1024 * 1024;

bool ParseBoolProperty(ClientContext &context, const char *property_name, const string &value, bool fallback) {
	if (value.empty()) {
		return fallback;
	}
	auto lowered = StringUtil::Lower(value);
	if (lowered == "true") {
		return true;
	}
	if (lowered == "false") {
		return false;
	}
	DUCKDB_LOG_WARNING(context,
	                   "Invalid value '%s' for Iceberg table property '%s'; expected true or false, using default "
	                   "value '%s'.",
	                   value, property_name, fallback ? "true" : "false");
	return fallback;
}

template <class T>
T ParseIntProperty(ClientContext &context, const char *property_name, const string &value, T fallback) {
	if (value.empty()) {
		return fallback;
	}
	try {
		auto parsed = std::stoll(value);
		//! A non-positive threshold is meaningless; fall back rather than disable merging silently.
		if (parsed > 0) {
			return static_cast<T>(parsed);
		}
	} catch (...) {
	}
	DUCKDB_LOG_WARNING(context,
	                   "Invalid value '%s' for Iceberg table property '%s'; expected a positive integer, using "
	                   "default value '%s'.",
	                   value, property_name, std::to_string(fallback));
	return fallback;
}

} // namespace

IcebergManifestMergeConfig IcebergManifestMergeConfig::FromTableMetadata(const IcebergTableMetadata &metadata,
                                                                         ClientContext &context) {
	IcebergManifestMergeConfig config;
	config.enabled =
	    ParseBoolProperty(context, MERGE_ENABLED, metadata.GetTableProperty(MERGE_ENABLED), MERGE_ENABLED_DEFAULT);
	config.min_count_to_merge = ParseIntProperty<idx_t>(
	    context, MIN_COUNT_TO_MERGE, metadata.GetTableProperty(MIN_COUNT_TO_MERGE), MIN_COUNT_TO_MERGE_DEFAULT);
	config.target_size_bytes = ParseIntProperty<int64_t>(
	    context, TARGET_SIZE_BYTES, metadata.GetTableProperty(TARGET_SIZE_BYTES), TARGET_SIZE_BYTES_DEFAULT);
	return config;
}

//===--------------------------------------------------------------------===//
// Bin-packing (pure logic)
//===--------------------------------------------------------------------===//
vector<vector<idx_t>> IcebergManifestMerge::BinPackManifests(const vector<int64_t> &weights, int64_t target_weight) {
	//! Mirror Java `ManifestMergeManager`/PyIceberg `ListPacker.pack_end` exactly: first-fit
	//! bin-packing with lookback=1 over the reversed input, then reverse the result. lookback=1 keeps
	//! at most one open bin, so manifests are not reordered across distant positions -- this is what
	//! makes the under-filled bin land on the newest manifests (merged next time) and avoids random
	//! deletes when data files are later aged off (see Java mergeGroup comment).
	//!
	//! PackingIterator semantics: maintain a list of open bins; place an item into the first open bin
	//! that fits, else open a new bin; whenever the number of open bins exceeds `lookback`, close
	//! (emit) the oldest open bin (FIFO). At the end, emit the remaining open bins in order.
	constexpr idx_t LOOKBACK = 1;

	struct OpenBin {
		vector<idx_t> items;
		int64_t weight = 0;
	};

	//! Pack over the reversed input (pack_end).
	vector<vector<idx_t>> packed; // closed bins, in close order
	vector<OpenBin> open_bins;
	for (idx_t rev = weights.size(); rev-- > 0;) {
		auto weight = weights[rev];
		OpenBin *target = nullptr;
		int64_t next_weight = 0;
		for (auto &b : open_bins) {
			if (TryAddOperator::Operation(b.weight, weight, next_weight) && next_weight <= target_weight) {
				target = &b;
				break;
			}
		}
		if (target) {
			target->items.push_back(rev);
			target->weight = next_weight;
		} else {
			OpenBin b;
			b.items.push_back(rev);
			b.weight = weight;
			open_bins.push_back(std::move(b));
			if (open_bins.size() > LOOKBACK) {
				//! Close the oldest open bin (FIFO).
				packed.push_back(std::move(open_bins.front().items));
				open_bins.erase(open_bins.begin());
			}
		}
	}
	for (auto &b : open_bins) {
		packed.push_back(std::move(b.items));
	}

	//! pack_end: reverse each bin's items and the list of bins to restore original ascending order.
	vector<vector<idx_t>> result;
	result.reserve(packed.size());
	for (idx_t i = packed.size(); i-- > 0;) {
		auto &bin = packed[i];
		std::reverse(bin.begin(), bin.end());
		result.push_back(std::move(bin));
	}
	return result;
}

//===--------------------------------------------------------------------===//
// Merge decision
//===--------------------------------------------------------------------===//
bool IcebergManifestMerge::ShouldMergeBin(const vector<idx_t> &bin, idx_t min_count_to_merge) {
	if (bin.size() <= 1) {
		return false;
	}
	//! Only merge a bin once it has accumulated at least `min-count-to-merge` manifests (Apache
	//! Iceberg's ManifestMergeManager semantics). A first-fit bin can under-fill (its manifests do
	//! not reach the target size), and such a bin must not be rewritten until enough small manifests
	//! pile up -- otherwise every commit rewrites a handful of manifests, churning metadata and
	//! changing the manifest layout that read-time pruning relies on.
	if (bin.size() < min_count_to_merge) {
		return false;
	}
	return true;
}

//===--------------------------------------------------------------------===//
// Merge execution
//===--------------------------------------------------------------------===//
namespace {

void ScanManifestEntriesBatch(vector<IcebergManifestListEntry> &manifest_files, const vector<idx_t> &manifest_indexes,
                              IcebergCommitState &commit_state, int32_t schema_id);

} // namespace

//! Read the manifest_entries of a manifest from its Avro file, reusing the vectorized manifest
//! reader. Returns the list entry with `manifest_entries` populated. Shared by the delete-rewrite
//! path and the merge path so both load entries identically.
IcebergManifestListEntry IcebergManifestMerge::ScanManifestEntries(const IcebergManifestListEntry &list_entry,
                                                                   IcebergCommitState &commit_state,
                                                                   int32_t schema_id) {
	vector<IcebergManifestListEntry> manifest_files;
	manifest_files.push_back(list_entry);
	ScanManifestEntriesBatch(manifest_files, {0}, commit_state, schema_id);
	return std::move(manifest_files[0]);
}

namespace {

//! Read the manifest_entries of the selected manifests in a single AvroScan batch (concurrently
//! when multiple manifests and threads are available), automatically leveraging the parsed-manifest
//! cache for any hits.
void ScanManifestEntriesBatch(vector<IcebergManifestListEntry> &manifest_files, const vector<idx_t> &manifest_indexes,
                              IcebergCommitState &commit_state, int32_t schema_id) {
	if (manifest_indexes.empty()) {
		return;
	}
	for (auto idx : manifest_indexes) {
		manifest_files[idx].ResetManifestEntries();
	}

	IcebergOptions options;
	auto &fs = FileSystem::GetFileSystem(commit_state.context);
	auto &table_metadata = commit_state.GetTableMetadata();

	IcebergSnapshotScanInfo snapshot_info;
	snapshot_info.snapshot = commit_state.GetLatestSnapshot();
	snapshot_info.schema_id = schema_id;

	IcebergFileSecret file_secret(IcebergFileCredentialsCallback::Get(commit_state.context, commit_state.table_info),
	                              std::to_string(commit_state.table_info.catalog.GetOid()));
	auto manifest_scan =
	    AvroScan::ScanManifest(snapshot_info, manifest_files, options, fs, "", table_metadata, commit_state.context,
	                           nullptr, manifest_indexes, std::move(file_secret));
	manifest_file::ManifestReader::ReadAll(commit_state.context, *manifest_scan);

	for (auto idx : manifest_indexes) {
		if (!manifest_files[idx].HasManifestEntries()) {
			manifest_files[idx].GetOrCreateManifestEntries();
		}
		manifest_files[idx].GetManifest().SetCountsFromEntries(manifest_files[idx].GetManifestEntries());
	}
}

struct PlannedBin {
	int32_t schema_id;
	int32_t spec_id;
	vector<idx_t> global_indices;
	bool should_merge;
};

//! Bin-pack a single compatible group of manifests and append its planned bins.
//! Returns true if at least one bin in this group should be merged.
bool PlanBinsForGroup(const vector<IcebergManifestListEntry> &input, const vector<idx_t> &group_indices,
                      int32_t schema_id, int32_t spec_id, const IcebergManifestMergeConfig &config,
                      vector<PlannedBin> &planned_bins) {
	vector<int64_t> weights;
	weights.reserve(group_indices.size());
	for (auto idx : group_indices) {
		weights.push_back(input[idx].GetFile().manifest_length);
	}
	auto bins = IcebergManifestMerge::BinPackManifests(weights, config.target_size_bytes);

	bool any_merge = false;
	for (auto &local_bin : bins) {
		vector<idx_t> bin;
		bin.reserve(local_bin.size());
		for (auto local : local_bin) {
			bin.push_back(group_indices[local]);
		}
		bool should_merge = IcebergManifestMerge::ShouldMergeBin(bin, config.min_count_to_merge);
		any_merge = any_merge || should_merge;
		planned_bins.push_back(PlannedBin {schema_id, spec_id, std::move(bin), should_merge});
	}
	return any_merge;
}

//! Merge one spec-homogeneous bin into a single new manifest. Returns the new list entry.
optional<IcebergManifestListEntry> MergeBin(vector<IcebergManifestListEntry> &input, const vector<idx_t> &bin,
                                            IcebergManifestContentType content, IcebergSnapshotWriter &writer,
                                            IcebergCommitState &commit_state, int32_t schema_id,
                                            int32_t partition_spec_id) {
	auto &table_metadata = commit_state.GetTableMetadata();
	const bool is_v3 = table_metadata.iceberg_version >= 3;

	//! Gather every entry from the bin's manifests, preserving status and historical sequence numbers.
	vector<IcebergManifestEntry> merged_entries;
	//! Merging is a pure physical repack: it creates no new rows, so V3 row lineage must be
	//! preserved, not reassigned. The first_row_id is a manifest-file-level value, so the merged
	//! manifest's first_row_id is the smallest first_row_id among the manifests it absorbs.
	//! This uses file-level metadata only -- no entry read required. Carried-over manifests always
	//! have a first_row_id by this point: a V2->V3 upgraded snapshot assigns one to every existing
	//! DATA manifest earlier in the commit (see IcebergTransactionData's upgrade handling), and new
	//! V3 data manifests are excluded from merging (they inherit their id only at write time).
	optional<int64_t> min_first_row_id;
	for (auto idx : bin) {
		auto &member = input[idx];
		const auto &file = member.GetFile();
		if (is_v3 && file.first_row_id.has_value()) {
			if (!min_first_row_id || *file.first_row_id < *min_first_row_id) {
				min_first_row_id = *file.first_row_id;
			}
		}
		vector<IcebergManifestEntry> prepared;
		if (member.HasManifestEntries()) {
			prepared = file.PrepareEntriesForRewrite(member.TakeManifestEntries());
		} else {
			auto loaded = IcebergManifestMerge::ScanManifestEntries(member, commit_state, schema_id);
			prepared = loaded.GetFile().PrepareEntriesForRewrite(loaded.TakeManifestEntries());
		}
		for (auto &entry : prepared) {
			merged_entries.push_back(std::move(entry));
		}
	}

	//! A bin can collapse to nothing (e.g. every entry was a DELETED-by-an-earlier-snapshot entry and
	//! was filtered out above). An empty manifest must never be written -- WriteToFile asserts on it
	//! (and an empty Avro manifest is meaningless). Return an entry with no manifest_entries so the
	//! caller drops it; do this BEFORE CreateFromEntries/WriteToFile.
	if (merged_entries.empty()) {
		return std::nullopt;
	}

	//! CreateFromEntries computes all counts, min_sequence_number and the partition field summary
	//! from the entries; pass the bin's own spec id so the summary is computed against the correct
	//! (possibly historical) spec, not the table default.
	auto manifest_metadata = IcebergManifestMetadata(schema_id, partition_spec_id,
	                                                 NumericCast<int32_t>(table_metadata.iceberg_version), content);
	auto first_row_id =
	    is_v3 && content == IcebergManifestContentType::DATA && min_first_row_id ? min_first_row_id : nullopt;
	return writer.WriteReplacementManifest(manifest_metadata, std::move(merged_entries), first_row_id);
}

void EmitPlannedBins(vector<IcebergManifestListEntry> &input, const vector<PlannedBin> &planned_bins,
                     IcebergManifestContentType content, IcebergSnapshotWriter &writer,
                     IcebergCommitState &commit_state, vector<IcebergManifestListEntry> &result) {
	for (const auto &planned : planned_bins) {
		if (!planned.should_merge) {
			for (auto idx : planned.global_indices) {
				result.push_back(std::move(input[idx]));
			}
			continue;
		}
		auto merged =
		    MergeBin(input, planned.global_indices, content, writer, commit_state, planned.schema_id, planned.spec_id);
		if (!merged) {
			continue;
		}
		result.push_back(std::move(*merged));
	}
}

} // namespace

vector<IcebergManifestListEntry>
IcebergManifestMerge::MergeManifests(vector<IcebergManifestListEntry> &&input, IcebergManifestContentType content,
                                     const IcebergManifestMergeConfig &config, IcebergSnapshotWriter &writer,
                                     IcebergCommitState &commit_state, int32_t current_schema_id) {
	if (!config.enabled || input.size() <= 1) {
		return std::move(input);
	}

	const idx_t min_bin_size = MaxValue<idx_t>(config.min_count_to_merge, 2);

	//! Bins never span partition specs and are merged only once they hold at least `min_bin_size`
	//! manifests, so unless one spec has that many, nothing can merge: skip loading entries.
	map<int32_t, vector<idx_t>> spec_groups;
	bool any_spec_has_enough = false;
	for (idx_t i = 0; i < input.size(); i++) {
		auto spec_id = input[i].GetFile().partition_spec_id;
		auto &indices = spec_groups[spec_id];
		indices.push_back(i);
		if (indices.size() >= min_bin_size) {
			any_spec_has_enough = true;
		}
	}
	if (!any_spec_has_enough) {
		return std::move(input);
	}

	auto &table_metadata = commit_state.GetTableMetadata();
	idx_t schema_count = 0;
	int32_t only_schema_id = current_schema_id;
	table_metadata.GetSchemas().ForEachSchema([&](const IcebergTableSchema &schema) {
		schema_count++;
		only_schema_id = schema.schema_id;
	});
	bool single_schema = (schema_count == 1);
	if (single_schema) {
		for (const auto &member : input) {
			if (member.manifest_metadata && member.manifest_metadata->schema_id != only_schema_id) {
				single_schema = false;
				break;
			}
		}
	}

	vector<IcebergManifestListEntry> result;
	if (single_schema) {
		//! Single-schema fast path: all manifests share `only_schema_id`, so bin-pack directly using
		//! manifest-list lengths and only read the manifests belonging to bins that will actually merge.
		vector<PlannedBin> planned_bins;
		bool any_merge = false;
		for (const auto &group : spec_groups) {
			if (PlanBinsForGroup(input, group.second, only_schema_id, group.first, config, planned_bins)) {
				any_merge = true;
			}
		}

		if (!any_merge) {
			return std::move(input);
		}

		vector<idx_t> to_read;
		for (const auto &planned : planned_bins) {
			if (!planned.should_merge) {
				continue;
			}
			for (auto idx : planned.global_indices) {
				if (!input[idx].HasManifestEntries()) {
					to_read.push_back(idx);
				}
			}
		}
		if (!to_read.empty()) {
			ScanManifestEntriesBatch(input, to_read, commit_state, only_schema_id);
		}

		//! Guard against tables where historical schemas were pruned (e.g. via remove-schemas) while
		//! carried-over manifests still record an older schema_id in their Avro header. If any loaded
		//! manifest disagrees with `only_schema_id`, fall through to the multi-schema path below; already
		//! loaded entries are retained in `input` and will not be re-read.
		bool all_match_only_schema = true;
		for (auto idx : to_read) {
			if (!input[idx].manifest_metadata || input[idx].manifest_metadata->schema_id != only_schema_id) {
				all_match_only_schema = false;
				break;
			}
		}

		if (all_match_only_schema) {
			EmitPlannedBins(input, planned_bins, content, writer, commit_state, result);
			return result;
		}
	}

	//! Multi-schema table: manifest list entries omit schema_id, so read all remaining manifests
	//! before grouping by (schema_id, partition_spec_id), preserving the existing bin-packing semantics.
	vector<idx_t> to_read;
	for (idx_t i = 0; i < input.size(); i++) {
		if (!input[i].HasManifestEntries()) {
			to_read.push_back(i);
		}
	}
	if (!to_read.empty()) {
		ScanManifestEntriesBatch(input, to_read, commit_state, current_schema_id);
	}

	map<std::pair<int32_t, int32_t>, vector<idx_t>> groups;
	for (idx_t i = 0; i < input.size(); i++) {
		auto schema_id = input[i].manifest_metadata->schema_id;
		if (!schema_id) {
			// A V1 manifest can outlive its writer schema. Carry it forward unchanged.
			result.push_back(std::move(input[i]));
			continue;
		}
		auto spec_id = input[i].GetFile().partition_spec_id;
		groups[std::make_pair(*schema_id, spec_id)].push_back(i);
	}

	vector<PlannedBin> planned_bins;
	for (const auto &group : groups) {
		PlanBinsForGroup(input, group.second, group.first.first, group.first.second, config, planned_bins);
	}
	EmitPlannedBins(input, planned_bins, content, writer, commit_state, result);
	return result;
}

void IcebergManifestMerge::MergeManifestList(vector<IcebergManifestListEntry> &manifests, int32_t current_schema_id,
                                             IcebergSnapshotWriter &writer, IcebergCommitState &commit_state) {
	auto config = IcebergManifestMergeConfig::FromTableMetadata(commit_state.GetTableMetadata(), commit_state.context);
	if (!config.enabled) {
		return;
	}

	if (manifests.size() <= 1) {
		return;
	}

	vector<IcebergManifestListEntry> data_input;
	vector<IcebergManifestListEntry> delete_input;
	for (auto &entry : manifests) {
		auto &target = entry.GetFile().content == IcebergManifestContentType::DELETE ? delete_input : data_input;
		target.push_back(std::move(entry));
	}

	auto merged_data = IcebergManifestMerge::MergeManifests(std::move(data_input), IcebergManifestContentType::DATA,
	                                                        config, writer, commit_state, current_schema_id);
	auto merged_delete = IcebergManifestMerge::MergeManifests(
	    std::move(delete_input), IcebergManifestContentType::DELETE, config, writer, commit_state, current_schema_id);

	manifests.clear();
	for (auto &entry : merged_data) {
		manifests.push_back(std::move(entry));
	}
	for (auto &entry : merged_delete) {
		manifests.push_back(std::move(entry));
	}
}

} // namespace duckdb
