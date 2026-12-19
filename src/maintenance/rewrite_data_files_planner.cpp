#include "maintenance/rewrite_data_files_planner.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "iceberg_options.hpp"
#include "maintenance/maintenance_table_loader.hpp"
#include "maintenance/rewrite_data_files_executor.hpp"
#include "planning/deletes/iceberg_delete_candidate_index.hpp"
#include "planning/pruning/iceberg_file_pruner.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "duckdb/logging/logger.hpp"
#include "iceberg_logging.hpp"

#include <algorithm>
#include <map>

namespace duckdb {

namespace {

//! Iceberg spec default for write.target-file-size-bytes (same as IcebergCopyOptions::file_size_bytes).
constexpr int64_t DEFAULT_TARGET_FILE_SIZE_BYTES = 512LL * 1024 * 1024;
constexpr int64_t MIN_TARGET_FILE_SIZE_BYTES = 100;

int64_t ParseTargetFileSizeProperty(const string &value, const string &property) {
	idx_t parsed_value;
	if (!TryCast::Operation<string_t, idx_t>(string_t(value), parsed_value)) {
		auto error = StringUtil::TryParseFormattedBytes(value, parsed_value);
		if (!error.empty()) {
			throw InvalidInputException("iceberg_rewrite_data_files: invalid '%s': %s", property, error);
		}
	}
	if (parsed_value < static_cast<idx_t>(MIN_TARGET_FILE_SIZE_BYTES)) {
		throw InvalidInputException("iceberg_rewrite_data_files: '%s' must be >= %lld bytes, got %llu", property,
		                            MIN_TARGET_FILE_SIZE_BYTES, static_cast<unsigned long long>(parsed_value));
	}
	if (parsed_value > static_cast<idx_t>(NumericLimits<int64_t>::Maximum())) {
		throw InvalidInputException("iceberg_rewrite_data_files: '%s' is too large", property);
	}
	return static_cast<int64_t>(parsed_value);
}

int64_t ResolveTargetFileSizeBytes(const RewriteDataFilesPlanInput &input, const IcebergTableMetadata &metadata) {
	if (input.target_file_size_bytes) {
		return input.target_file_size_bytes.value();
	}
	auto &properties = metadata.GetTableProperties();
	auto it = properties.find("write.parquet.target-file-size-bytes");
	if (it != properties.end()) {
		return ParseTargetFileSizeProperty(it->second, "write.parquet.target-file-size-bytes");
	}
	it = properties.find("write.target-file-size-bytes");
	if (it != properties.end()) {
		return ParseTargetFileSizeProperty(it->second, "write.target-file-size-bytes");
	}
	return DEFAULT_TARGET_FILE_SIZE_BYTES;
}

//! Spark SizeBasedFileRewriter defaults: min = 75% of target, max = 180% of target.
int64_t ResolveMinFileSizeBytes(const RewriteDataFilesPlanInput &input, int64_t target_file_size_bytes) {
	if (input.min_file_size_bytes) {
		return input.min_file_size_bytes.value();
	}
	return (target_file_size_bytes * 3) / 4;
}

int64_t ResolveMaxFileSizeBytes(const RewriteDataFilesPlanInput &input, int64_t target_file_size_bytes) {
	if (input.max_file_size_bytes) {
		return input.max_file_size_bytes.value();
	}
	return (target_file_size_bytes * 9) / 5;
}

bool BucketQualifies(const RewriteBucket &bucket, const RewriteDataFilesPlanInput &input,
                     int64_t target_file_size_bytes) {
	if (input.rewrite_all) {
		return true;
	}
	//! Spark SizeBasedFileRewriter.tooMuchContent: one file above max-file-size-bytes
	//! is rewritten on its own so it can be split. A lone undersized file stays put.
	if (bucket.eligible_count == 1 && bucket.eligible_bytes > input.max_file_size_bytes.value()) {
		return true;
	}
	//! BinPackRewriteFilePlanner.filterFileGroups: a group with a file that has too many deletes or too high a
	//! delete ratio is rewritten whatever its file count.
	if (bucket.too_many_deletes) {
		return true;
	}
	//! Spark SizeBasedFileRewriter: rewrite when the group has enough files,
	//! or at least two files whose total size already meets the target.
	if (bucket.eligible_count >= input.min_input_files) {
		return true;
	}
	//! Spark enoughContent uses a strict greater-than comparison against the target.
	return bucket.eligible_count >= 2 && bucket.eligible_bytes > target_file_size_bytes;
}

void ConsiderCandidate(RewriteBucket &bucket, RewriteCandidate cand, const RewriteDataFilesPlanInput &input,
                       bool too_many_deletes) {
	//! Match Spark: rewrite undersized or oversized files, and files with too many deletes; leave the rest alone.
	if (!input.rewrite_all && !too_many_deletes && cand.file_size_in_bytes >= input.min_file_size_bytes.value() &&
	    cand.file_size_in_bytes <= input.max_file_size_bytes.value()) {
		return;
	}
	bucket.too_many_deletes = bucket.too_many_deletes || too_many_deletes;
	bucket.eligible_count++;
	bucket.eligible_bytes += cand.file_size_in_bytes;
	if (input.max_files_to_rewrite &&
	    bucket.retained.size() >= static_cast<idx_t>(input.max_files_to_rewrite.value())) {
		//! Partition already has a Spark-style subList prefix; keep counting so gating stays cap-independent.
		return;
	}
	bucket.retained.push_back(std::move(cand));
}

bool UnpartitionedCollectionComplete(const RewriteBucket &bucket, const RewriteDataFilesPlanInput &input,
                                     int64_t target_file_size_bytes) {
	if (!input.max_files_to_rewrite) {
		return false;
	}
	if (bucket.retained.size() < static_cast<idx_t>(input.max_files_to_rewrite.value())) {
		return false;
	}
	return BucketQualifies(bucket, input, target_file_size_bytes);
}

void SelectFromBucket(RewritePlan &plan, RewriteBucket &bucket, const RewriteDataFilesPlanInput &input,
                      idx_t &remaining, bool capped) {
	if (!BucketQualifies(bucket, input, plan.target_file_size_bytes)) {
		return;
	}
	for (auto &cand : bucket.retained) {
		if (capped && remaining == 0) {
			return;
		}
		plan.selected_candidates.push_back(std::move(cand));
		if (capped) {
			remaining--;
		}
	}
}

idx_t RemainingRewriteCap(const RewriteDataFilesPlanInput &input, bool &capped) {
	capped = input.max_files_to_rewrite.has_value();
	if (capped) {
		return NumericCast<idx_t>(input.max_files_to_rewrite.value());
	}
	return NumericLimits<idx_t>::Maximum();
}

void SelectCandidates(RewritePlan &plan, const RewriteDataFilesPlanInput &input, RewriteBucket &bucket) {
	bool capped;
	idx_t remaining = RemainingRewriteCap(input, capped);
	SelectFromBucket(plan, bucket, input, remaining, capped);
}

void SelectCandidates(RewritePlan &plan, const RewriteDataFilesPlanInput &input,
                      std::map<string, RewriteBucket> &per_partition, RewriteBucket &other_specs) {
	bool capped;
	idx_t remaining = RemainingRewriteCap(input, capped);
	for (auto &kv : per_partition) {
		if (capped && remaining == 0) {
			return;
		}
		SelectFromBucket(plan, kv.second, input, remaining, capped);
	}
	if (capped && remaining == 0) {
		return;
	}
	SelectFromBucket(plan, other_specs, input, remaining, capped);
}

//! output_spec_id defaults to the current spec. A missing id is rejected before manifests are read.
//! The copy writer only emits the current default spec, so a historical output spec is rejected too.
int32_t ResolveOutputSpecId(const RewriteDataFilesPlanInput &input, const IcebergTableMetadata &metadata) {
	auto output_spec_id = metadata.default_spec_id;
	if (input.output_spec_id) {
		output_spec_id = input.output_spec_id.value();
	}
	if (metadata.partition_specs.find(output_spec_id) == metadata.partition_specs.end()) {
		throw InvalidInputException(
		    "iceberg_rewrite_data_files: 'output_spec_id' %d does not exist in the table partition specs",
		    output_spec_id);
	}
	auto spec = metadata.FindPartitionSpecById(output_spec_id);
	if (!spec) {
		throw InvalidInputException(
		    "iceberg_rewrite_data_files: 'output_spec_id' %d does not exist in the table partition specs",
		    output_spec_id);
	}
	if (spec->spec_id != metadata.default_spec_id) {
		throw InvalidInputException(
		    "iceberg_rewrite_data_files: 'output_spec_id' %d is not the table's current default partition spec %d; "
		    "rewriting data files into a historical partition spec is not supported",
		    spec->spec_id, metadata.default_spec_id);
	}
	return spec->spec_id;
}

optional<RewriteCandidate> TryMakeRewriteCandidate(const IcebergManifestEntry &entry) {
	if (entry.status == IcebergManifestEntryStatusType::DELETED) {
		return nullopt;
	}
	if (entry.data_file.content != IcebergManifestEntryContentType::DATA) {
		return nullopt;
	}
	RewriteCandidate cand;
	cand.file_path = entry.data_file.file_path;
	cand.file_size_in_bytes = entry.data_file.file_size_in_bytes;
	cand.record_count = entry.data_file.record_count;
	cand.partition_info = entry.data_file.partition_info;
	return cand;
}

const Value *PartitionFieldValue(const vector<IcebergPartitionInfo> &partition_info, uint64_t field_id) {
	for (auto &partition : partition_info) {
		if (partition.field_id == field_id) {
			return &partition.value;
		}
	}
	return nullptr;
}

//! The delete files the scan applies to each data file, like the deletes of an Iceberg Java FileScanTask.
class RewriteDeleteIndex {
public:
	RewriteDeleteIndex(ClientContext &context, const IcebergTableMetadata &metadata,
	                   const vector<IcebergManifestListEntry> &manifest_files)
	    : context(context), metadata(metadata), pruner(context, metadata, metadata.GetLatestSchema(), no_filters) {
		for (const auto &list_entry : manifest_files) {
			if (list_entry.GetFile().content == IcebergManifestContentType::DATA) {
				continue;
			}
			auto &manifest = list_entry.GetManifest();
			for (const auto &entry : list_entry.GetManifestEntries()) {
				auto &delete_file = entry.data_file;
				if (entry.status == IcebergManifestEntryStatusType::DELETED ||
				    (delete_file.content != IcebergManifestEntryContentType::POSITION_DELETES &&
				     delete_file.content != IcebergManifestEntryContentType::EQUALITY_DELETES)) {
					continue;
				}
				auto index = deletes.size();
				//! Only the equality matcher reads the bounds state
				auto equality_bounds = delete_file.content == IcebergManifestEntryContentType::EQUALITY_DELETES
				                           ? make_uniq<IcebergEqualityDeleteBounds>()
				                           : nullptr;
				deletes.push_back({manifest, entry, std::move(equality_bounds)});
				auto referenced_data_file = delete_file.SingleReferencedDataFile();
				if (referenced_data_file) {
					by_referenced_path[*referenced_data_file].push_back(index);
				} else {
					unreferenced.push_back(index);
				}
			}
		}
	}

	//! BinPackRewriteFilePlanner: tooManyDeletes || tooHighDeleteRatio.
	bool TooManyDeletes(const IcebergManifest &data_manifest, const IcebergManifestEntry &data_entry,
	                    const RewriteDataFilesPlanInput &input) const {
		//! Every file has at least zero deletes
		if (input.delete_file_threshold == 0) {
			return true;
		}
		auto &data_file = data_entry.data_file;
		auto partition_values = IcebergFilePruner::PartitionValueMap(data_file);
		vector<idx_t> matched;
		bool has_deletion_vector = false;
		auto match_delete = [&](idx_t index) {
			candidate_checks++;
			auto &candidate = deletes[index];
			//! DeleteFileIndex.findPosPartitionDeletes looks up partition-scoped position deletes by spec id and
			//! partition, so for selection they count only towards data files of their own spec, unpartitioned
			//! included (spec: "both spec and partition values"). Global equality deletes still cross specs.
			//! The scan and the cleanup below keep their wider match, so a rewrite never drops a delete a read
			//! still applies.
			if (candidate.entry.data_file.content == IcebergManifestEntryContentType::POSITION_DELETES &&
			    !candidate.entry.data_file.SingleReferencedDataFile() &&
			    candidate.manifest.partition_spec_id != data_manifest.partition_spec_id) {
				return;
			}
			if (!pruner.DeleteFileMatchesDataFile(candidate.entry.data_file, candidate.manifest.partition_spec_id,
			                                      candidate.entry.TryGetSequenceNumber(candidate.manifest), data_file,
			                                      data_manifest.partition_spec_id,
			                                      data_entry.TryGetSequenceNumber(data_manifest), partition_values,
			                                      candidate.equality_bounds.get())) {
				return;
			}
			matched.push_back(index);
			has_deletion_vector = has_deletion_vector || candidate.entry.data_file.IsDeletionVector();
		};
		auto referenced = by_referenced_path.find(data_file.file_path);
		if (referenced != by_referenced_path.end()) {
			for (auto index : referenced->second) {
				match_delete(index);
			}
		}
		//! No file can have more applicable deletes than the table has, so a higher delete_file_threshold (the default)
		//! leaves only the ratio, which counts file-scoped deletes alone: those are all in the referenced bucket. A
		//! partition-scoped delete never counts towards the ratio, even next to a deletion vector.
		if (input.delete_file_threshold <= NumericCast<int64_t>(deletes.size())) {
			for (auto index : unreferenced) {
				match_delete(index);
			}
		}

		int64_t delete_file_count = 0;
		int64_t file_scoped_deleted_rows = 0;
		for (auto index : matched) {
			auto &delete_file = deletes[index].entry.data_file;
			//! DeleteFileIndex.forDataFile: a deletion vector supersedes every position delete file of its data file,
			//! file- and partition-scoped alike, so only the vector and the equality deletes apply.
			if (has_deletion_vector && delete_file.content == IcebergManifestEntryContentType::POSITION_DELETES &&
			    !delete_file.IsDeletionVector()) {
				continue;
			}
			delete_file_count++;
			//! ContentFileUtil.isFileScoped: only deletion vectors and position delete files that reference one
			//! data file count towards the ratio. Capped at the file's rows, so the sum cannot overflow.
			if (delete_file.content == IcebergManifestEntryContentType::POSITION_DELETES &&
			    delete_file.SingleReferencedDataFile() && delete_file.record_count > 0 &&
			    file_scoped_deleted_rows < data_file.record_count) {
				file_scoped_deleted_rows +=
				    MinValue(delete_file.record_count, data_file.record_count - file_scoped_deleted_rows);
			}
		}
		if (delete_file_count >= input.delete_file_threshold) {
			return true;
		}
		if (delete_file_count == 0 || data_file.record_count <= 0) {
			return false;
		}
		auto delete_ratio = static_cast<double>(file_scoped_deleted_rows) / static_cast<double>(data_file.record_count);
		return delete_ratio >= input.delete_ratio_threshold;
	}

	//! The delete files that apply to no data file the rewrite keeps, each once and in manifest order. A delete file
	//! applies to a data file when the scan applies it, or when it names the data file and only its place in the
	//! metadata keeps the scan from applying it. A position delete file does not apply to a data file that has a
	//! deletion vector. A delete file with an entry that lacks a partition value of its spec is not returned.
	vector<IcebergFileIdentity> CollectDanglingDeletes(const vector<IcebergManifestListEntry> &manifest_files,
	                                                   const vector<RewriteCandidate> &rewritten) const {
		vector<IcebergFileIdentity> dangling;
		if (deletes.empty()) {
			return dangling;
		}
		unordered_set<string> rewritten_paths;
		for (auto &candidate : rewritten) {
			rewritten_paths.insert(candidate.file_path);
		}
		vector<bool> applies(deletes.size(), false);
		for (idx_t index = 0; index < deletes.size(); index++) {
			//! An entry without a value for every field of its partition spec cannot be compared with a data file, so
			//! it counts as applying and its delete file stays, as in PositionDeleteApplies
			applies[index] = !HasEveryPartitionValue(deletes[index]);
		}
		//! The deletes that name no data file and are not known to apply yet
		auto pending = IndexPendingDeletes(applies);
		//! How many of them can still apply to a data file
		idx_t open_deletes = 0;
		for (auto &spec_deletes : pending) {
			open_deletes += spec_deletes.delete_indexes.size();
		}
		//! The ones that are too old for every data file still to come
		vector<bool> too_old(deletes.size(), false);

		//! A delete that is too old for a data file is too old for every data file with a higher sequence number, so
		//! the data files are taken in the order of their sequence numbers
		vector<KeptDataFile> kept;
		for (const auto &list_entry : manifest_files) {
			if (list_entry.GetFile().content != IcebergManifestContentType::DATA) {
				continue;
			}
			auto &data_manifest = list_entry.GetManifest();
			for (const auto &data_entry : list_entry.GetManifestEntries()) {
				auto &data_file = data_entry.data_file;
				if (data_entry.status == IcebergManifestEntryStatusType::DELETED ||
				    data_file.content != IcebergManifestEntryContentType::DATA ||
				    rewritten_paths.count(data_file.file_path)) {
					continue;
				}
				if (pending.empty() && !by_referenced_path.count(data_file.file_path)) {
					continue;
				}
				kept.push_back(KeptDataFile {data_manifest, data_entry, data_entry.GetSequenceNumber(data_manifest)});
			}
		}
		std::stable_sort(kept.begin(), kept.end(), [](const KeptDataFile &left, const KeptDataFile &right) {
			return left.sequence_number < right.sequence_number;
		});

		for (auto &kept_file : kept) {
			auto &data_manifest = kept_file.manifest.get();
			auto &data_entry = kept_file.entry.get();
			auto &data_file = data_entry.data_file;
			auto referenced = by_referenced_path.find(data_file.file_path);
			if (referenced == by_referenced_path.end() && open_deletes == 0) {
				continue;
			}
			auto partition_values = IcebergFilePruner::PartitionValueMap(data_file);
			auto matches = [&](const DeleteCandidate &candidate) {
				candidate_checks++;
				return pruner.DeleteFileMatchesDataFile(candidate.manifest, candidate.entry, data_manifest, data_entry,
				                                        partition_values, candidate.equality_bounds.get());
			};
			//! The position delete files that name this data file. They apply only when it has no deletion vector: a
			//! vector supersedes them, file- and partition-scoped alike (DeleteFileIndex.forDataFile), and the scan
			//! drops their rows once it has loaded the vector.
			vector<idx_t> position_deletes;
			bool has_deletion_vector = false;
			if (referenced != by_referenced_path.end()) {
				for (auto index : referenced->second) {
					auto &candidate = deletes[index];
					auto &delete_file = candidate.entry.data_file;
					if (!matches(candidate)) {
						if (!AppliesByPathAlone(candidate, data_manifest, data_entry)) {
							continue;
						}
						//! The scan skips this vector, so it still applies the position delete files
						if (delete_file.IsDeletionVector()) {
							applies[index] = true;
						} else {
							position_deletes.push_back(index);
						}
						continue;
					}
					if (delete_file.content != IcebergManifestEntryContentType::POSITION_DELETES) {
						applies[index] = true;
					} else if (delete_file.IsDeletionVector()) {
						applies[index] = true;
						has_deletion_vector = true;
					} else {
						position_deletes.push_back(index);
					}
				}
			}
			if (!has_deletion_vector) {
				for (auto index : position_deletes) {
					applies[index] = true;
				}
			}
			for (auto &spec_deletes : pending) {
				if (open_deletes == 0) {
					break;
				}
				//! As in the scan, only the deletes the candidate index has for this data file are compared with it
				auto buckets = spec_deletes.candidates->Lookup(data_file.file_path, data_manifest.partition_spec_id,
				                                               partition_values);
				for (auto &bucket : buckets) {
					auto &open = spec_deletes.OpenDeletes(bucket);
					idx_t still_open = 0;
					for (idx_t position = 0; position < open.size(); position++) {
						auto index = open[position];
						if (applies[index] || too_old[index]) {
							continue;
						}
						auto &candidate = deletes[index];
						if (TooOldFor(candidate, kept_file.sequence_number)) {
							too_old[index] = true;
							open_deletes--;
							continue;
						}
						const bool superseded =
						    has_deletion_vector &&
						    candidate.entry.data_file.content == IcebergManifestEntryContentType::POSITION_DELETES;
						if (!superseded && matches(candidate)) {
							applies[index] = true;
							open_deletes--;
							continue;
						}
						open[still_open++] = index;
					}
					open.resize(still_open);
				}
			}
		}
		//! A delete file that several entries list is removed only when none of them applies
		unordered_set<IcebergFileIdentity, IcebergFileIdentityHash> decided;
		for (idx_t index = 0; index < deletes.size(); index++) {
			if (applies[index]) {
				auto &delete_file = deletes[index].entry.data_file;
				decided.emplace(delete_file.file_path, delete_file.content_offset);
			}
		}
		for (auto &candidate : deletes) {
			auto &delete_file = candidate.entry.data_file;
			IcebergFileIdentity identity(delete_file.file_path, delete_file.content_offset);
			if (decided.insert(identity).second) {
				dangling.push_back(std::move(identity));
			}
		}
		return dangling;
	}

	//! How many delete files were checked against a data file, for the planning log
	idx_t CandidateChecks() const {
		return candidate_checks;
	}

private:
	struct DeleteCandidate {
		const IcebergManifest &manifest;
		const IcebergManifestEntry &entry;
		unique_ptr<IcebergEqualityDeleteBounds> equality_bounds;
	};

	//! A data file the rewrite keeps
	struct KeptDataFile {
		reference<const IcebergManifest> manifest;
		reference<const IcebergManifestEntry> entry;
		sequence_number_t sequence_number;
	};

	//! The deletes of one partition spec that name no data file, in the candidate index of the scan
	struct PendingDeletes {
		//! The deletes of a bucket of the index that can still apply to a data file
		vector<idx_t> &OpenDeletes(const vector<idx_t> &bucket) {
			auto entry = open.find(bucket);
			if (entry == open.end()) {
				vector<idx_t> bucket_deletes;
				bucket_deletes.reserve(bucket.size());
				for (auto entry_index : bucket) {
					bucket_deletes.push_back(delete_indexes[entry_index]);
				}
				entry = open.emplace(bucket, std::move(bucket_deletes)).first;
			}
			return entry->second;
		}

		//! The position in `deletes` of each entry of the index
		vector<idx_t> delete_indexes;
		unique_ptr<IcebergDeleteCandidateIndex> candidates;
		//! By bucket of the index, once a data file has it
		reference_map_t<const vector<idx_t>, vector<idx_t>> open;
	};

	//! The deletes that name no data file and do not apply by `applies`, indexed per partition spec
	vector<PendingDeletes> IndexPendingDeletes(const vector<bool> &applies) const {
		std::map<int32_t, vector<idx_t>> by_spec;
		for (auto index : unreferenced) {
			if (!applies[index]) {
				by_spec[deletes[index].manifest.partition_spec_id].push_back(index);
			}
		}
		vector<PendingDeletes> result;
		for (auto &spec_deletes : by_spec) {
			//! The index owns its entries
			vector<IcebergManifestEntry> entries;
			entries.reserve(spec_deletes.second.size());
			for (auto index : spec_deletes.second) {
				entries.push_back(deletes[index].entry);
			}
			PendingDeletes pending;
			pending.candidates = make_uniq<IcebergDeleteCandidateIndex>(
			    context, std::move(entries), *metadata.FindPartitionSpecById(spec_deletes.first));
			pending.delete_indexes = std::move(spec_deletes.second);
			result.push_back(std::move(pending));
		}
		return result;
	}

	//! Whether the sequence number rule of the scan (DeleteFileMatchesDataFile) keeps the delete from applying to a
	//! data file with this sequence number, and so to every data file with a higher one
	static bool TooOldFor(const DeleteCandidate &candidate, sequence_number_t data_sequence_number) {
		auto delete_sequence_number = candidate.entry.GetSequenceNumber(candidate.manifest);
		if (candidate.entry.data_file.content == IcebergManifestEntryContentType::EQUALITY_DELETES) {
			return delete_sequence_number <= data_sequence_number;
		}
		return delete_sequence_number < data_sequence_number;
	}

	//! Whether a position delete file or deletion vector that names this data file is not older than it. One that
	//! the scan's matcher skips is then listed under another partition spec or partition than the data file. A reader
	//! that matches such a file by path and sequence number alone still applies it, as Iceberg Java does up to 1.11
	//! (DeleteFileIndex.findPathDeletes), so it is not dangling.
	static bool AppliesByPathAlone(const DeleteCandidate &candidate, const IcebergManifest &data_manifest,
	                               const IcebergManifestEntry &data_entry) {
		return candidate.entry.data_file.content == IcebergManifestEntryContentType::POSITION_DELETES &&
		       candidate.entry.GetSequenceNumber(candidate.manifest) >= data_entry.GetSequenceNumber(data_manifest);
	}

	//! Whether the entry has a value for every field of its partition spec
	bool HasEveryPartitionValue(const DeleteCandidate &candidate) const {
		auto spec = metadata.FindPartitionSpecById(candidate.manifest.partition_spec_id);
		for (auto &field : spec->GetFields()) {
			if (!PartitionFieldValue(candidate.entry.data_file.partition_info, field.partition_field_id)) {
				return false;
			}
		}
		return true;
	}

	mutable idx_t candidate_checks = 0;

	ClientContext &context;
	const IcebergTableMetadata &metadata;
	IcebergTableFilters no_filters;
	IcebergFilePruner pruner;
	vector<DeleteCandidate> deletes;
	unordered_map<string, vector<idx_t>> by_referenced_path;
	vector<idx_t> unreferenced;
};

bool TooManyDeletes(optional_ptr<const RewriteDeleteIndex> delete_index, const IcebergManifest &data_manifest,
                    const IcebergManifestEntry &data_entry, const RewriteDataFilesPlanInput &input) {
	return delete_index && delete_index->TooManyDeletes(data_manifest, data_entry, input);
}

void CollectUnpartitionedCandidates(RewriteBucket &bucket, const vector<IcebergManifestListEntry> &manifest_files,
                                    const RewriteDataFilesPlanInput &input, int64_t target_file_size_bytes,
                                    optional_ptr<const RewriteDeleteIndex> delete_index) {
	for (const auto &list_entry : manifest_files) {
		if (list_entry.GetFile().content != IcebergManifestContentType::DATA) {
			continue;
		}
		if (UnpartitionedCollectionComplete(bucket, input, target_file_size_bytes)) {
			continue;
		}
		auto &manifest = list_entry.GetManifest();
		for (const auto &entry : list_entry.GetManifestEntries()) {
			auto cand = TryMakeRewriteCandidate(entry);
			if (!cand) {
				continue;
			}
			ConsiderCandidate(bucket, std::move(*cand), input, TooManyDeletes(delete_index, manifest, entry, input));
			if (UnpartitionedCollectionComplete(bucket, input, target_file_size_bytes)) {
				break;
			}
		}
	}
}

//! Canonical partition key used by the bin-packer.
string PartitionBucketKey(const vector<IcebergPartitionInfo> &partition_info) {
	if (partition_info.empty()) {
		return "";
	}
	vector<IcebergPartitionInfo> sorted = partition_info;
	std::sort(sorted.begin(), sorted.end(),
	          [](const IcebergPartitionInfo &a, const IcebergPartitionInfo &b) { return a.field_id < b.field_id; });
	//! Length-prefix values so partition keys cannot collide on delimiters.
	string out;
	for (auto &p : sorted) {
		out += std::to_string(p.field_id);
		out += ":";
		if (p.value.IsNull()) {
			out += "NULL";
		} else {
			auto val_str = p.value.ToString();
			out += std::to_string(val_str.size());
			out += ":";
			out += val_str;
		}
		out += ";";
	}
	return out;
}

void CollectPartitionedCandidates(std::map<string, RewriteBucket> &per_partition, RewriteBucket &other_specs,
                                  const vector<IcebergManifestListEntry> &manifest_files,
                                  const RewriteDataFilesPlanInput &input, int32_t output_spec_id,
                                  optional_ptr<const RewriteDeleteIndex> delete_index) {
	for (const auto &list_entry : manifest_files) {
		if (list_entry.GetFile().content != IcebergManifestContentType::DATA) {
			continue;
		}
		//! Spark keeps output-spec files in per-partition buckets and groups every other spec together.
		const auto on_output_spec = list_entry.GetFile().partition_spec_id == output_spec_id;
		auto &manifest = list_entry.GetManifest();
		for (const auto &entry : list_entry.GetManifestEntries()) {
			auto cand = TryMakeRewriteCandidate(entry);
			if (!cand) {
				continue;
			}
			auto too_many_deletes = TooManyDeletes(delete_index, manifest, entry, input);
			if (!on_output_spec) {
				ConsiderCandidate(other_specs, std::move(*cand), input, too_many_deletes);
				continue;
			}
			auto &bucket = per_partition[PartitionBucketKey(cand->partition_info)];
			ConsiderCandidate(bucket, std::move(*cand), input, too_many_deletes);
		}
	}
}

enum class DeleteApplyMatch { NO, YES, AMBIGUOUS };

using LiveDataFiles = unordered_map<string, std::pair<const IcebergManifest *, const IcebergManifestEntry *>>;

//! Apply the partition and sequence rules from IcebergFilePruner::DeleteFileMatchesDataFile.
//! A missing spec or partition value is ambiguous, so the caller leaves the delete file in place.
DeleteApplyMatch PositionDeleteApplies(const IcebergTableMetadata &metadata, const IcebergManifest &delete_manifest,
                                       const IcebergManifestEntry &delete_entry, const IcebergManifest &data_manifest,
                                       const IcebergManifestEntry &data_entry) {
	if (delete_entry.GetSequenceNumber(delete_manifest) < data_entry.GetSequenceNumber(data_manifest)) {
		return DeleteApplyMatch::NO;
	}
	auto spec_it = metadata.GetPartitionSpecs().find(delete_manifest.partition_spec_id);
	if (spec_it == metadata.GetPartitionSpecs().end()) {
		return DeleteApplyMatch::AMBIGUOUS;
	}
	if (delete_manifest.partition_spec_id != data_manifest.partition_spec_id) {
		return DeleteApplyMatch::NO;
	}
	for (auto &field : spec_it->second.GetFields()) {
		auto delete_value = PartitionFieldValue(delete_entry.data_file.partition_info, field.partition_field_id);
		auto data_value = PartitionFieldValue(data_entry.data_file.partition_info, field.partition_field_id);
		if (!delete_value || !data_value) {
			return DeleteApplyMatch::AMBIGUOUS;
		}
		if (!IcebergFilePruner::PartitionValuesMatch(*delete_value, *data_value)) {
			return DeleteApplyMatch::NO;
		}
	}
	return DeleteApplyMatch::YES;
}

LiveDataFiles CollectLiveDataFiles(const vector<IcebergManifestListEntry> &manifest_files) {
	LiveDataFiles live_data;
	for (const auto &list_entry : manifest_files) {
		auto &manifest = list_entry.GetManifest();
		for (const auto &entry : list_entry.GetManifestEntries()) {
			if (entry.status == IcebergManifestEntryStatusType::DELETED) {
				continue;
			}
			if (entry.data_file.content != IcebergManifestEntryContentType::DATA) {
				continue;
			}
			live_data.emplace(entry.data_file.file_path, std::make_pair(&manifest, &entry));
		}
	}
	return live_data;
}

//! Drop a delete file only when every data file it references is in the rewritten set.
//! referenced_data_file names that file directly. Otherwise a position delete is removed only when every
//! live data file it can match was rewritten. Dangling deletes stay (Spark remove-dangling-deletes defaults
//! to false). Equality deletes without referenced_data_file stay.
bool DeleteFileFullyApplied(const IcebergTableMetadata &metadata, const IcebergManifest &delete_manifest,
                            const IcebergManifestEntry &delete_entry, const LiveDataFiles &live_data,
                            const unordered_set<string> &rewritten_paths) {
	auto &delete_file = delete_entry.data_file;
	if (delete_file.file_path.empty()) {
		return false;
	}
	const bool has_reference = delete_file.referenced_data_file && !delete_file.referenced_data_file->empty();
	if (delete_file.content == IcebergManifestEntryContentType::EQUALITY_DELETES) {
		return has_reference && rewritten_paths.count(*delete_file.referenced_data_file) > 0;
	}
	if (delete_file.content != IcebergManifestEntryContentType::POSITION_DELETES) {
		return false;
	}
	//! A deletion vector is one blob of a Puffin file that other data files' vectors may share. Its offset
	//! identifies it, and the spec requires it to reference its data file.
	if (delete_file.content_offset && !has_reference) {
		return false;
	}
	//! A position delete is file-scoped by referenced_data_file or by equal file_path bounds.
	auto single_referenced = delete_file.SingleReferencedDataFile();
	if (single_referenced) {
		if (rewritten_paths.count(*single_referenced) == 0) {
			return false;
		}
		auto live = live_data.find(*single_referenced);
		//! A reference identifies the file, but a stale delete may no longer apply to it.
		return live != live_data.end() &&
		       PositionDeleteApplies(metadata, delete_manifest, delete_entry, *live->second.first,
		                             *live->second.second) == DeleteApplyMatch::YES;
	}

	bool matched_live_file = false;
	for (auto &live : live_data) {
		auto match =
		    PositionDeleteApplies(metadata, delete_manifest, delete_entry, *live.second.first, *live.second.second);
		if (match == DeleteApplyMatch::AMBIGUOUS) {
			return false;
		}
		if (match == DeleteApplyMatch::NO) {
			continue;
		}
		matched_live_file = true;
		if (rewritten_paths.count(live.first) == 0) {
			return false;
		}
	}
	return matched_live_file;
}

void CollectFullyAppliedDeleteFiles(RewritePlan &plan, const IcebergTableMetadata &metadata,
                                    const vector<IcebergManifestListEntry> &manifest_files) {
	if (plan.selected_candidates.empty()) {
		return;
	}
	unordered_set<string> rewritten_paths;
	for (auto &candidate : plan.selected_candidates) {
		rewritten_paths.insert(candidate.file_path);
	}

	auto live_data = CollectLiveDataFiles(manifest_files);

	unordered_set<IcebergFileIdentity, IcebergFileIdentityHash> blocked_files;
	vector<IcebergFileIdentity> removable_files;
	unordered_set<IcebergFileIdentity, IcebergFileIdentityHash> seen_removable;
	for (const auto &list_entry : manifest_files) {
		auto &manifest = list_entry.GetManifest();
		for (const auto &entry : list_entry.GetManifestEntries()) {
			if (entry.status == IcebergManifestEntryStatusType::DELETED) {
				continue;
			}
			auto &delete_file = entry.data_file;
			if (delete_file.content != IcebergManifestEntryContentType::POSITION_DELETES &&
			    delete_file.content != IcebergManifestEntryContentType::EQUALITY_DELETES) {
				continue;
			}
			IcebergFileIdentity identity(delete_file.file_path, delete_file.content_offset);
			if (!DeleteFileFullyApplied(metadata, manifest, entry, live_data, rewritten_paths)) {
				blocked_files.insert(identity);
				continue;
			}
			if (seen_removable.insert(identity).second) {
				removable_files.push_back(identity);
			}
		}
	}
	for (auto &file : removable_files) {
		if (blocked_files.count(file)) {
			continue;
		}
		plan.delete_files_to_remove.push_back(file);
	}
}

//! Bounds the rows the rewrite must write, which the commit checks. Deletes are matched to the selected files with
//! the scan's own rule, and a position delete file counts all its rows, so the bound only errs towards allowing
//! more deleted rows.
void BoundRewrittenRows(ClientContext &context, RewritePlan &plan, const IcebergTableMetadata &metadata,
                        const vector<IcebergManifestListEntry> &manifest_files) {
	plan.selected_record_count = 0;
	plan.max_deleted_rows = 0;
	for (auto &candidate : plan.selected_candidates) {
		int64_t total;
		if (!TryAddOperator::Operation(plan.selected_record_count, candidate.record_count, total)) {
			throw InvalidConfigurationException(
			    "iceberg_rewrite_data_files: selected data-file record counts exceed the supported BIGINT range");
		}
		plan.selected_record_count = total;
	}
	if (plan.selected_candidates.empty()) {
		return;
	}
	auto live_data = CollectLiveDataFiles(manifest_files);
	IcebergTableFilters no_filters;
	IcebergFilePruner pruner(context, metadata, metadata.GetLatestSchema(), no_filters);
	vector<std::pair<const IcebergManifestEntry *, partition_value_map_t>> selected;
	for (auto &candidate : plan.selected_candidates) {
		auto live = live_data.find(candidate.file_path);
		if (live == live_data.end()) {
			throw InternalException("iceberg_rewrite_data_files: selected file '%s' is not live", candidate.file_path);
		}
		selected.emplace_back(live->second.second,
		                      IcebergFilePruner::PartitionValueMap(live->second.second->data_file));
	}
	unordered_set<string> counted;
	for (const auto &list_entry : manifest_files) {
		auto &manifest = list_entry.GetManifest();
		for (const auto &entry : list_entry.GetManifestEntries()) {
			auto &delete_file = entry.data_file;
			if (entry.status == IcebergManifestEntryStatusType::DELETED ||
			    (delete_file.content != IcebergManifestEntryContentType::POSITION_DELETES &&
			     delete_file.content != IcebergManifestEntryContentType::EQUALITY_DELETES)) {
				continue;
			}
			bool applies = false;
			IcebergEqualityDeleteBounds delete_bounds;
			for (auto &data : selected) {
				auto &data_manifest = *live_data.at(data.first->data_file.file_path).first;
				if (pruner.DeleteFileMatchesDataFile(
				        entry.data_file, manifest.partition_spec_id, entry.TryGetSequenceNumber(manifest),
				        data.first->data_file, data_manifest.partition_spec_id,
				        data.first->TryGetSequenceNumber(data_manifest), data.second, &delete_bounds)) {
					applies = true;
					break;
				}
			}
			if (!applies) {
				continue;
			}
			if (delete_file.content == IcebergManifestEntryContentType::EQUALITY_DELETES) {
				// an equality delete can remove any number of rows
				plan.max_deleted_rows.reset();
				return;
			}
			// a deletion vector shares its Puffin file with others, so it's identified by its offset too
			auto key = delete_file.file_path + "@" +
			           (delete_file.content_offset ? std::to_string(*delete_file.content_offset) : string());
			if (counted.insert(key).second) {
				// More deletes cannot lower the bound below zero, even when their counts overlap or overflow.
				*plan.max_deleted_rows +=
				    MinValue(delete_file.record_count, plan.selected_record_count - *plan.max_deleted_rows);
			}
		}
	}
}

} // namespace

//! The rewrite plans from the committed table: the files it selects and the schema and partition spec it writes
//! with are the committed ones. Files this transaction already added, replaced or deleted would be rewritten
//! again or lost, and a pending schema or spec change would not reach the files it writes, so the rewrite is
//! refused after any change to the table. The one exception is a format-version upgrade, which the rewrite
//! follows: its snapshot uses the new version.
static void ThrowIfTableHasPendingChanges(ClientContext &context, const IcebergTable &table_info) {
	auto &transaction = IcebergTransaction::Get(context, table_info.catalog);
	auto state = transaction.GetLatestTableState(table_info.GetEntryId());
	if (!state || state->IsMissing() || !state->GetInfo().transaction_data) {
		return;
	}
	auto &transaction_data = *state->GetInfo().transaction_data;
	ValidateRewriteTransaction(transaction_data);
}

RewritePlan PlanRewrite(ClientContext &context, RewriteDataFilesPlanInput input) {
	RewritePlan plan;
	auto &catalog = GetMaintenanceIcebergCatalog(context, input.table_name, "iceberg_rewrite_data_files");
	plan.table_name = catalog.FoldName(input.table_name);

	auto table_info_ptr = ReloadIcebergTableShared(context, plan.table_name, "iceberg_rewrite_data_files");
	auto &table_info = *table_info_ptr;
	ThrowIfTableHasPendingChanges(context, table_info);
	auto &table_metadata = table_info.GetMetadata();
	if (table_metadata.iceberg_version < 2) {
		throw NotImplementedException("iceberg_rewrite_data_files on Iceberg V%d tables",
		                              table_metadata.iceberg_version);
	}
	plan.target_file_size_bytes = ResolveTargetFileSizeBytes(input, table_metadata);
	input.min_file_size_bytes = ResolveMinFileSizeBytes(input, plan.target_file_size_bytes);
	input.max_file_size_bytes = ResolveMaxFileSizeBytes(input, plan.target_file_size_bytes);
	if (input.min_file_size_bytes.value() > input.max_file_size_bytes.value()) {
		throw InvalidInputException("iceberg_rewrite_data_files: resolved 'min_file_size_bytes' (%lld) must be <= "
		                            "'max_file_size_bytes' (%lld)",
		                            input.min_file_size_bytes.value(), input.max_file_size_bytes.value());
	}
	//! Parse only compares explicit arguments. These checks run after table properties and the
	//! 75% / 180% defaults are filled in.
	if (plan.target_file_size_bytes <= input.min_file_size_bytes.value()) {
		throw InvalidInputException("iceberg_rewrite_data_files: resolved 'target_file_size_bytes' (%lld) must be > "
		                            "'min_file_size_bytes' (%lld)",
		                            plan.target_file_size_bytes, input.min_file_size_bytes.value());
	}
	if (plan.target_file_size_bytes >= input.max_file_size_bytes.value()) {
		throw InvalidInputException("iceberg_rewrite_data_files: resolved 'target_file_size_bytes' (%lld) must be < "
		                            "'max_file_size_bytes' (%lld)",
		                            plan.target_file_size_bytes, input.max_file_size_bytes.value());
	}
	plan.table_info = std::move(table_info_ptr);
	table_info.VerifyWriteSupported();

	//! Reject an unknown or historical output spec before reading manifests.
	auto output_spec_id = ResolveOutputSpecId(input, table_metadata);

	auto latest_snapshot = table_metadata.GetLatestSnapshot();
	if (!latest_snapshot) {
		//! Brand-new table — no snapshot to rewrite against. Caller treats this
		//! as a no-op success; executor and commit step must not run on this plan.
		return plan;
	}

	if (!latest_snapshot->sequence_number) {
		throw InvalidConfigurationException("snapshot.sequence_number is not set");
	}
	plan.starting_snapshot_id = latest_snapshot->snapshot_id;
	//! Rewritten files use the sequence number of the snapshot being compacted.
	plan.starting_sequence_number = *latest_snapshot->sequence_number;

	IcebergSnapshotScanInfo snapshot_info;
	snapshot_info.snapshot = latest_snapshot;
	snapshot_info.schema_id = table_metadata.GetCurrentSchemaId();

	//! Install vended storage secrets before reading manifest lists from object storage.
	table_info.LoadCredentials(context);

	IcebergOptions options;
	auto manifest_list =
	    IcebergManifestList::Load(table_metadata.GetLocation(), table_metadata, snapshot_info, context, options);

	const auto &manifest_files = manifest_list->GetManifestFilesConst();
	if (manifest_files.empty()) {
		return plan;
	}

	//! rewrite_all selects every file, so the selection doesn't need the deletes of each.
	unique_ptr<RewriteDeleteIndex> delete_index;
	if (!input.rewrite_all || input.remove_dangling_deletes) {
		delete_index = make_uniq<RewriteDeleteIndex>(context, table_metadata, manifest_files);
	}
	optional_ptr<const RewriteDeleteIndex> selection_index = input.rewrite_all ? nullptr : delete_index.get();

	const bool unpartitioned = !table_metadata.HasPartitionSpec();
	if (unpartitioned) {
		//! All files share the same output partition, including files written before partitioning was removed.
		//! Apply size/count gating and the rewrite cap to that single group.
		RewriteBucket bucket;
		CollectUnpartitionedCandidates(bucket, manifest_files, input, plan.target_file_size_bytes, selection_index);
		SelectCandidates(plan, input, bucket);
	} else {
		//! Files already on the output spec keep per-partition gating. Every other spec shares one group,
		//! then the existing COPY rewrites both with the current spec (which partitions output files).
		RewriteBucket other_specs;
		std::map<string, RewriteBucket> per_partition;
		CollectPartitionedCandidates(per_partition, other_specs, manifest_files, input, output_spec_id,
		                             selection_index);
		SelectCandidates(plan, input, per_partition, other_specs);
	}

	if (input.remove_dangling_deletes) {
		//! These include the delete files whose data files were all selected
		plan.delete_files_to_remove = delete_index->CollectDanglingDeletes(manifest_files, plan.selected_candidates);
	} else {
		CollectFullyAppliedDeleteFiles(plan, table_metadata, manifest_files);
	}
	if (delete_index) {
		DUCKDB_LOG(context, IcebergLogType, "iceberg_rewrite_data_files: delete_candidate_checks=%llu",
		           delete_index->CandidateChecks());
	}
	BoundRewrittenRows(context, plan, table_metadata, manifest_files);
	return plan;
}

} // namespace duckdb
