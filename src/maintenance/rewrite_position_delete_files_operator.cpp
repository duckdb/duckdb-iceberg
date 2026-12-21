#include "maintenance/rewrite_position_delete_files_operator.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/logging/logger.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "core/deletes/iceberg_deletion_vector.hpp"
#include "core/deletes/iceberg_positional_delete.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/puffin/iceberg_puffin_metadata.hpp"
#include "execution/helpers/iceberg_position_delete_writer.hpp"
#include "iceberg_logging.hpp"
#include "iceberg_options.hpp"
#include "maintenance/delete_file_matching.hpp"
#include "maintenance/maintenance_table_loader.hpp"
#include "maintenance/rewrite_data_files_executor.hpp"
#include "planning/deletes/iceberg_delete_file_scanner.hpp"
#include "planning/pruning/iceberg_file_pruner.hpp"

#include <algorithm>
#include <map>

namespace duckdb {

namespace {

vector<LogicalType> RewritePositionDeleteFilesResultTypes() {
	return {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT};
}

struct RewritePositionDeleteFilesResult {
	int64_t rewritten_delete_files = 0;
	int64_t added_delete_files = 0;
	int64_t rewritten_bytes = 0;
	int64_t added_bytes = 0;
};

//! Removes the files this call wrote unless they were staged, like IcebergInsertGlobalState does for data files.
struct WrittenDeleteFiles {
	WrittenDeleteFiles(ClientContext &context, bool cleanup_enabled)
	    : context(context), cleanup_enabled(cleanup_enabled) {
	}
	~WrittenDeleteFiles() { // NOLINT: allow internal exceptions
		if (staged || !cleanup_enabled) {
			return;
		}
		auto &fs = FileSystem::GetFileSystem(context);
		for (auto &path : paths) {
			try {
				fs.TryRemoveFile(path);
			} catch (...) {
				DUCKDB_LOG_DEBUG(context, "Failed to clean up unstaged output file '%s'", path);
			}
		}
	}

	ClientContext &context;
	bool cleanup_enabled;
	bool staged = false;
	vector<string> paths;
};

using kept_deletes_t = std::map<string, unique_ptr<IcebergPositionalDeleteData>>;

//! The deletes kept for the output files, and which of the group's files the rewrite replaces.
struct GroupDeletes {
	kept_deletes_t kept;
	//! By position in the group's files; a file that is not rewritten stays in the table unchanged.
	vector<bool> rewritten;
	sequence_number_t max_data_sequence_number = 0;
	//! The data files that each rewritten file kept deletes for, sorted, to tell whether the outputs only repeat them
	vector<vector<string>> rewritten_data_files;
	uint64_t read_records = 0;
};

//! Whether Iceberg Java applies the delete file to the data file: a file-scoped delete file by path and sequence
//! number only (DeleteFileIndex::findPathDeletes), a partition-scoped one by spec, partition and sequence number.
//! Unset when the partition values cannot be compared.
optional<bool> JavaAppliesDeleteFile(const IcebergTableMetadata &metadata, const PositionDeleteRewriteFile &file,
                                     const IcebergManifest &data_manifest, const IcebergManifestEntry &data_entry) {
	if (file.entry->GetSequenceNumber(*file.manifest) < data_entry.GetSequenceNumber(data_manifest)) {
		return false;
	}
	if (auto referenced_data_file = file.entry->data_file.SingleReferencedDataFile()) {
		return *referenced_data_file == data_entry.data_file.file_path;
	}
	auto match = PositionDeletePartitionMatch(metadata, *file.manifest, *file.entry, data_manifest, data_entry);
	if (match == DeleteApplyMatch::AMBIGUOUS) {
		return optional<bool>();
	}
	return match == DeleteApplyMatch::YES;
}

uint64_t Cardinality(const IcebergPositionalDeleteData &data) {
	return roaring::api::roaring64_bitmap_get_cardinality(data.invalid_rows.get());
}

//! The deletes of the group's files that the read path applies now, by data file path; the rest are dropped.
//! A record is kept iff its data file is live and IcebergFilePruner::DeleteFileMatchesDataFile applies the record's
//! own delete file to it. The check uses that file's sequence number, not the group's highest one that the output
//! gets, so a delete does not start to apply to a data file that was re-added at its path.
//!
//! Iceberg Java applies a file-scoped delete file by path alone, DuckDB also by partition. A delete file that the two
//! readers apply differently to a live data file is not rewritten: its records would change meaning in the output.
GroupDeletes ReadGroupDeletes(const IcebergDeleteExecutionContext &delete_context, const IcebergTableMetadata &metadata,
                              const IcebergFilePruner &pruner, const LiveDataFiles &live_data,
                              const PositionDeleteRewriteGroup &group) {
	vector<IcebergDeleteScanEntry> scan_entries;
	scan_entries.reserve(group.files.size());
	for (auto &file : group.files) {
		scan_entries.push_back(
		    {IcebergDeleteFile(file.entry->data_file), make_shared_ptr<IcebergDeleteFileLoadState>()});
	}
	IcebergDeleteFileScanner::ScanFiles(delete_context, scan_entries);
	for (idx_t i = 0; i < group.files.size(); i++) {
		auto &delete_file = group.files[i].entry->data_file;
		auto &load = *scan_entries[i].load;
		//! The writer emits file_path and pos only, so replacing the file would lose the deleted rows' values.
		if (load.has_row_column) {
			throw NotImplementedException("Cannot rewrite position delete file '%s': contains deleted row values",
			                              delete_file.file_path);
		}
		//! rows_read counts a repeated position every time, as the record count does.
		if (NumericCast<int64_t>(load.rows_read) != delete_file.record_count) {
			throw InvalidConfigurationException(
			    "Position delete file '%s' has %llu records, manifest record count is %lld", delete_file.file_path,
			    load.rows_read, delete_file.record_count);
		}
	}
	GroupDeletes result;
	result.rewritten.resize(group.files.size(), false);
	for (idx_t i = 0; i < group.files.size(); i++) {
		auto &file = group.files[i];
		//! First decide for the whole file, so a file that stays is not partly copied into the outputs.
		vector<pair<const string *, const IcebergPositionalDeleteData *>> kept_positions;
		bool rewrite_file = true;
		for (auto &deletes : scan_entries[i].load->positional_deletes) {
			if (deletes.second->type != IcebergDeleteType::POSITIONAL_DELETE) {
				throw InternalException("%s: reading position delete file '%s' produced a deletion vector",
				                        REWRITE_POSITION_DELETE_FILES_NAME, file.entry->data_file.file_path);
			}
			auto &positions = static_cast<const IcebergPositionalDeleteData &>(*deletes.second);
			auto &data_file_path = deletes.first;
			auto live = live_data.find(data_file_path);
			if (live == live_data.end()) {
				continue;
			}
			auto &data_manifest = *live->second.first;
			auto &data_entry = *live->second.second;
			auto partition_values = IcebergFilePruner::PartitionValueMap(data_entry.data_file);
			bool duckdb_applies = pruner.DeleteFileMatchesDataFile(*file.manifest, *file.entry, data_manifest,
			                                                       data_entry, partition_values, nullptr);
			auto java_applies = JavaAppliesDeleteFile(metadata, file, data_manifest, data_entry);
			if (!java_applies || *java_applies != duckdb_applies) {
				rewrite_file = false;
				break;
			}
			if (!duckdb_applies) {
				continue;
			}
			kept_positions.emplace_back(&data_file_path, &positions);
		}
		if (rewrite_file) {
			vector<string> data_files;
			for (const auto &kept : kept_positions) {
				auto &target = result.kept[*kept.first];
				if (!target) {
					target = make_uniq<IcebergPositionalDeleteData>();
				}
				target->MergeRows(*kept.second);
				data_files.push_back(*kept.first);
			}
			std::sort(data_files.begin(), data_files.end());
			result.rewritten_data_files.push_back(std::move(data_files));
			result.rewritten[i] = true;
			result.max_data_sequence_number =
			    MaxValue(result.max_data_sequence_number, file.entry->GetSequenceNumber(*file.manifest));
			result.read_records += NumericCast<uint64_t>(file.entry->data_file.record_count);
		} else {
			DUCKDB_LOG(delete_context.context, IcebergLogType,
			           "%s: keeping '%s' unchanged: Iceberg readers apply some of its deletes differently",
			           REWRITE_POSITION_DELETE_FILES_NAME, file.entry->data_file.file_path);
		}
		//! Release each input bitmap once its positions have been merged.
		scan_entries[i].load.reset();
	}
	return result;
}

//! The deletes of one data file in an output file.
struct OutputRun {
	const string *data_file_path;
	const roaring::api::roaring64_bitmap_t *positions;
};

//! The data files each output file holds deletes for. FILE granularity writes one file per data file. PARTITION
//! granularity fills a file in data file order and starts a new one before a data file whose deletes would take it
//! past the target size, estimated from the input bytes per record. The deletes of one data file are never split.
vector<vector<OutputRun>> LayoutOutputs(const kept_deletes_t &kept, const PositionDeleteRewriteGroup &group,
                                        const RewritePositionDeleteFilesPlan &plan) {
	vector<vector<OutputRun>> outputs;
	double bytes_per_record = 0;
	if (group.total_records > 0) {
		bytes_per_record = static_cast<double>(group.total_bytes) / static_cast<double>(group.total_records);
	}
	uint64_t current_records = 0;
	for (auto &entry : kept) {
		auto count = Cardinality(*entry.second);
		bool start_new = outputs.empty() || plan.granularity == IcebergDeleteGranularity::FILE;
		if (!start_new && static_cast<double>(current_records + count) * bytes_per_record >
		                      static_cast<double>(plan.target_file_size_bytes)) {
			start_new = true;
		}
		if (start_new) {
			outputs.emplace_back();
			current_records = 0;
		}
		outputs.back().push_back(OutputRun {&entry.first, entry.second->invalid_rows.get()});
		current_records += count;
	}
	return outputs;
}

//! With equal record counts, rewriting changes nothing if each output covers the data files of one input.
bool SameFileLayout(vector<vector<string>> &input_data_files, const vector<vector<OutputRun>> &outputs) {
	if (outputs.size() != input_data_files.size()) {
		return false;
	}
	vector<vector<string>> output_data_files;
	for (auto &runs : outputs) {
		vector<string> data_files;
		for (auto &run : runs) {
			data_files.push_back(*run.data_file_path);
		}
		output_data_files.push_back(std::move(data_files));
	}
	std::sort(output_data_files.begin(), output_data_files.end());
	std::sort(input_data_files.begin(), input_data_files.end());
	return output_data_files == input_data_files;
}

//! The ADDED manifest entry of a written file. The file_path bounds span its data files; 'referenced_data_file' is set
//! only when it holds the deletes of one data file, as the spec allows.
IcebergManifestEntry MakeDeleteFileEntry(const string &path, const CopyFunctionFileStatistics &stats,
                                         const vector<OutputRun> &runs, const PositionDeleteRewriteGroup &group,
                                         sequence_number_t data_sequence_number) {
	IcebergManifestEntry entry;
	entry.status = IcebergManifestEntryStatusType::ADDED;
	auto &data_file = entry.data_file;
	data_file.content = IcebergManifestEntryContentType::POSITION_DELETES;
	data_file.file_path = path;
	data_file.file_format = "parquet";
	data_file.record_count = NumericCast<int64_t>(stats.row_count);
	data_file.file_size_in_bytes = NumericCast<int64_t>(stats.file_size_bytes);
	data_file.partition_info = group.partition_info;
	// Filename bounds contain raw UTF-8 bytes, not escaped BLOB literals.
	auto &lower = *runs.front().data_file_path;
	auto &upper = *runs.back().data_file_path;
	data_file.lower_bounds[MultiFileReader::DELETE_FILE_PATH_FIELD_ID] = Value::BLOB_RAW(lower);
	data_file.upper_bounds[MultiFileReader::DELETE_FILE_PATH_FIELD_ID] = Value::BLOB_RAW(upper);
	if (runs.size() == 1) {
		data_file.referenced_data_file = lower;
	}
	//! The outputs hold deletes from older snapshots, so they keep the newest data sequence number of their inputs
	//! and apply to the same data files. The file sequence number is inherited from the new snapshot.
	entry.SetSequenceNumber(data_sequence_number);
	return entry;
}

//! A deletion vector to write for one data file: all of its kept position deletes.
struct PendingDeletionVector {
	string data_file_path;
	vector<data_t> blob;
	idx_t cardinality = 0;
	int32_t spec_id = 0;
	vector<IcebergPartitionInfo> partition_info;
	sequence_number_t data_sequence_number = 0;
};

//! The ADDED manifest entry of a deletion vector written to a Puffin file.
IcebergManifestEntry MakeDeletionVectorEntry(const PendingDeletionVector &pending, const string &path,
                                             idx_t content_offset, idx_t file_size) {
	IcebergManifestEntry entry;
	entry.status = IcebergManifestEntryStatusType::ADDED;
	auto &data_file = entry.data_file;
	data_file.content = IcebergManifestEntryContentType::POSITION_DELETES;
	data_file.file_path = path;
	data_file.file_format = "puffin";
	data_file.record_count = NumericCast<int64_t>(pending.cardinality);
	data_file.file_size_in_bytes = NumericCast<int64_t>(file_size);
	data_file.content_offset = NumericCast<int64_t>(content_offset);
	data_file.content_size_in_bytes = NumericCast<int64_t>(pending.blob.size());
	data_file.referenced_data_file = pending.data_file_path;
	data_file.partition_info = pending.partition_info;
	data_file.lower_bounds[MultiFileReader::DELETE_FILE_PATH_FIELD_ID] = Value::BLOB_RAW(pending.data_file_path);
	data_file.upper_bounds[MultiFileReader::DELETE_FILE_PATH_FIELD_ID] = Value::BLOB_RAW(pending.data_file_path);
	entry.SetSequenceNumber(pending.data_sequence_number);
	return entry;
}

//! The plan decided between position delete files and deletion vectors by the format version. An upgrade does not
//! change the snapshot, so it is checked separately.
void VerifyPlannedFormatVersion(const RewritePositionDeleteFilesPlan &plan, const IcebergTableMetadata &metadata) {
	if (plan.deletion_vectors != (metadata.iceberg_version >= 3)) {
		throw CatalogException("%s: table format version changed to %d after planning",
		                       REWRITE_POSITION_DELETE_FILES_NAME, metadata.iceberg_version);
	}
}

RewritePositionDeleteFilesResult ExecuteRewritePositionDeleteFiles(ClientContext &context,
                                                                   const RewritePositionDeleteFilesPlan &plan) {
	RewritePositionDeleteFilesResult result;
	auto table_info = ReloadIcebergTableShared(context, plan.table_name, REWRITE_POSITION_DELETE_FILES_NAME);
	ValidateRewriteSnapshot(plan.starting_snapshot_id, *table_info, "execution", REWRITE_POSITION_DELETE_FILES_NAME);
	VerifyRewritePositionDeletesVersion(table_info->GetMetadata());
	VerifyPlannedFormatVersion(plan, table_info->GetMetadata());
	if (plan.groups.empty()) {
		return result;
	}
	if (!plan.table_info || !plan.manifest_list) {
		throw InternalException("%s: the plan has groups but no planning snapshot", REWRITE_POSITION_DELETE_FILES_NAME);
	}
	//! The snapshot is the planning snapshot, so the planned manifests describe it.
	auto &metadata = plan.table_info->GetMetadata();
	table_info->LoadCredentials(context);

	auto &fs = FileSystem::GetFileSystem(context);
	IcebergOptions options;
	IcebergDeleteExecutionContext delete_context {context, fs, metadata.location, options, metadata};
	IcebergTableFilters no_filters;
	IcebergFilePruner pruner(context, metadata, metadata.GetLatestSchema(), no_filters);
	auto live_data = CollectLiveDataFiles(plan.manifest_list->GetManifestFilesConst());

	WrittenDeleteFiles written(context, table_info->catalog.attach_options.remove_files_on_delete);
	partitioned_manifest_entry_map_t new_entries;
	IcebergManifestDeletes replaced_files;
	uint64_t total_dropped = 0;
	idx_t skipped_groups = 0;
	vector<PendingDeletionVector> deletion_vectors;
	for (auto &group : plan.groups) {
		context.InterruptCheck();
		auto deletes = ReadGroupDeletes(delete_context, metadata, pruner, live_data, group);
		if (deletes.rewritten_data_files.empty()) {
			skipped_groups++;
			continue;
		}
		if (plan.deletion_vectors) {
			//! A deletion vector replaces every position delete file of its data file, so a partition is converted
			//! only if all of its files are.
			if (deletes.rewritten_data_files.size() != group.files.size()) {
				DUCKDB_LOG(context, IcebergLogType,
				           "%s: keeping a partition of spec %d unchanged: some of its files can't be converted",
				           REWRITE_POSITION_DELETE_FILES_NAME, group.spec_id);
				skipped_groups++;
				continue;
			}
			uint64_t kept_records = 0;
			for (auto &kept : deletes.kept) {
				auto cardinality = Cardinality(*kept.second);
				//! Readers apply only the existing deletion vector, which already holds what applies of these.
				if (plan.data_files_with_deletion_vector.count(kept.first)) {
					continue;
				}
				kept_records += cardinality;
				PendingDeletionVector pending;
				pending.data_file_path = kept.first;
				pending.blob = IcebergDeletionVectorData::ToBlob(*kept.second->invalid_rows);
				pending.cardinality = cardinality;
				pending.spec_id = group.spec_id;
				pending.partition_info = group.partition_info;
				pending.data_sequence_number = deletes.max_data_sequence_number;
				deletion_vectors.push_back(std::move(pending));
			}
			for (auto &file : group.files) {
				auto &delete_file = file.entry->data_file;
				replaced_files.InvalidateFile(IcebergFileIdentity(delete_file.file_path, delete_file.content_offset));
				result.rewritten_delete_files++;
				result.rewritten_bytes += delete_file.file_size_in_bytes;
			}
			// The per-file counts include duplicate positions. The deletion vectors count each position once.
			total_dropped += deletes.read_records - kept_records;
			continue;
		}
		auto outputs = LayoutOutputs(deletes.kept, group, plan);
		uint64_t kept_records = 0;
		for (const auto &entry : deletes.kept) {
			kept_records += Cardinality(*entry.second);
		}
		// The per-file counts include duplicate positions. The merged output bitmaps count each position once.
		auto dropped_records = deletes.read_records - kept_records;
		if (!plan.rewrite_all && dropped_records == 0 && SameFileLayout(deletes.rewritten_data_files, outputs)) {
			skipped_groups++;
			continue;
		}
		for (auto &runs : outputs) {
			uint64_t expected = 0;
			for (auto &run : runs) {
				expected += roaring::api::roaring64_bitmap_get_cardinality(run.positions);
			}
			auto path = IcebergPositionDeleteWriter::DeleteFilePath(fs, *runs.front().data_file_path, "parquet");
			//! Recorded before writing, so a failed write is cleaned up too.
			written.paths.push_back(path);
			IcebergPositionDeleteWriter writer(context, metadata, path);
			for (auto &run : runs) {
				writer.AddDeletes(*run.data_file_path, *run.positions);
			}
			auto &stats = writer.Finalize();
			if (stats.row_count != expected) {
				throw InternalException("%s: wrote %llu records to '%s', expected %llu",
				                        REWRITE_POSITION_DELETE_FILES_NAME, stats.row_count, path, expected);
			}
			new_entries[group.spec_id].push_back(
			    MakeDeleteFileEntry(path, stats, runs, group, deletes.max_data_sequence_number));
			result.added_delete_files++;
			result.added_bytes = AddOperatorOverflowCheck::Operation<int64_t, int64_t, int64_t>(
			    result.added_bytes, NumericCast<int64_t>(stats.file_size_bytes));
		}
		for (idx_t i = 0; i < group.files.size(); i++) {
			if (!deletes.rewritten[i]) {
				continue;
			}
			auto &delete_file = group.files[i].entry->data_file;
			replaced_files.InvalidateFile(IcebergFileIdentity(delete_file.file_path, delete_file.content_offset));
			result.rewritten_delete_files++;
			result.rewritten_bytes = AddOperatorOverflowCheck::Operation<int64_t, int64_t, int64_t>(
			    result.rewritten_bytes, delete_file.file_size_in_bytes);
		}
		total_dropped += dropped_records;
		DUCKDB_LOG(
		    context, IcebergLogType,
		    "%s: spec %d group of %llu file(s): read %llu record(s), kept %llu, dropped %llu, wrote %llu file(s)",
		    REWRITE_POSITION_DELETE_FILES_NAME, group.spec_id,
		    static_cast<uint64_t>(deletes.rewritten_data_files.size()), deletes.read_records, kept_records,
		    dropped_records, static_cast<uint64_t>(outputs.size()));
	}
	if (!deletion_vectors.empty()) {
		//! Puffin files may hold the vectors of several partitions and specs, so they are packed across groups.
		vector<idx_t> sizes;
		vector<IcebergPuffinBlobMetadata> blob_metadata;
		for (auto &pending : deletion_vectors) {
			sizes.push_back(pending.blob.size());
			blob_metadata.push_back(
			    IcebergPuffinBlobMetadata::DeletionVector(pending.data_file_path, pending.cardinality));
		}
		auto starts = IcebergPuffinFileLayout::FileStarts(sizes, blob_metadata, plan.target_file_size_bytes);
		for (idx_t file = 0; file < starts.size(); file++) {
			context.InterruptCheck();
			auto end = file + 1 < starts.size() ? starts[file + 1] : deletion_vectors.size();
			auto path = IcebergPositionDeleteWriter::DeleteFilePath(fs, deletion_vectors[starts[file]].data_file_path,
			                                                        "puffin");
			//! Recorded before writing, so a failed write is cleaned up too.
			written.paths.push_back(path);
			IcebergPuffinWriter writer(fs, path, context);
			vector<idx_t> offsets;
			for (idx_t i = starts[file]; i < end; i++) {
				offsets.push_back(writer.WriteBlob(deletion_vectors[i].blob, blob_metadata[i]));
			}
			auto file_size = writer.Finish();
			for (idx_t i = starts[file]; i < end; i++) {
				auto &pending = deletion_vectors[i];
				new_entries[pending.spec_id].push_back(
				    MakeDeletionVectorEntry(pending, path, offsets[i - starts[file]], file_size));
				result.added_delete_files++;
				result.added_bytes += NumericCast<int64_t>(pending.blob.size());
			}
		}
	}
	DUCKDB_LOG(context, IcebergLogType, "%s: skipped %llu group(s) that would not change, dropped %llu record(s)",
	           REWRITE_POSITION_DELETE_FILES_NAME, static_cast<uint64_t>(skipped_groups), total_dropped);
	if (result.rewritten_delete_files == 0) {
		return result;
	}

	auto &transaction = IcebergTransaction::Get(context, table_info->catalog);
	//! ApplyTableUpdate runs the table changes of one statement one at a time
	ApplyTableUpdate(*table_info, transaction, [&](IcebergTable &table) {
		auto &transaction_data = table.GetOrCreateTransactionData(transaction);
		ValidateRewriteSnapshot(plan.starting_snapshot_id, transaction_data.table_info, "transaction commit",
		                        REWRITE_POSITION_DELETE_FILES_NAME);
		VerifyRewritePositionDeletesVersion(transaction_data.table_info.GetMetadata());
		VerifyPlannedFormatVersion(plan, transaction_data.table_info.GetMetadata());
		{
			lock_guard<mutex> guard(transaction_data.lock);
			transaction_data.VerifyCanAddSnapshot();
			//! Recheck at execution: other operators in this statement may have staged changes since binding.
			ValidateRewriteTransaction(transaction_data, REWRITE_POSITION_DELETE_FILES_NAME, false);
		}
		transaction_data.AddRewriteDeletesSnapshot(std::move(new_entries), std::move(replaced_files));
		//! This is a maintenance restriction, not an implicit side effect of writing a REPLACE snapshot.
		lock_guard<mutex> guard(transaction_data.lock);
		transaction_data.maintenance_rewrite = "delete files";
	});
	written.staged = true;
	return result;
}

struct RewritePositionDeleteFilesGlobalSourceState : public GlobalSourceState {
	idx_t MaxThreads() override {
		return 1;
	}

	bool emitted = false;
};

} // namespace

LogicalRewritePositionDeleteFiles::LogicalRewritePositionDeleteFiles(idx_t bind_index_p,
                                                                     RewritePositionDeleteFilesPlan plan_p)
    : LogicalExtensionOperator(), bind_index(bind_index_p), plan(std::move(plan_p)) {
	SetEstimatedCardinality(1);
}

void LogicalRewritePositionDeleteFiles::ResolveTypes() {
	types = RewritePositionDeleteFilesResultTypes();
}

vector<ColumnBinding> LogicalRewritePositionDeleteFiles::GetColumnBindings() {
	return GenerateColumnBindings(TableIndex(bind_index), 4);
}

vector<TableIndex> LogicalRewritePositionDeleteFiles::GetTableIndex() const {
	return {TableIndex(bind_index)};
}

string LogicalRewritePositionDeleteFiles::GetName() const {
	return "ICEBERG_REWRITE_POSITION_DELETE_FILES";
}

PhysicalOperator &LogicalRewritePositionDeleteFiles::CreatePlan(ClientContext &context,
                                                                PhysicalPlanGenerator &planner) {
	return planner.Make<PhysicalRewritePositionDeleteFiles>(std::move(plan), estimated_cardinality);
}

PhysicalRewritePositionDeleteFiles::PhysicalRewritePositionDeleteFiles(PhysicalPlan &physical_plan,
                                                                       RewritePositionDeleteFilesPlan plan_p,
                                                                       idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, RewritePositionDeleteFilesResultTypes(),
                       estimated_cardinality),
      plan(std::move(plan_p)) {
}

unique_ptr<GlobalSourceState> PhysicalRewritePositionDeleteFiles::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<RewritePositionDeleteFilesGlobalSourceState>();
}

SourceResultType PhysicalRewritePositionDeleteFiles::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                                     OperatorSourceInput &input) const {
	auto &state = input.global_state.Cast<RewritePositionDeleteFilesGlobalSourceState>();
	if (state.emitted) {
		return SourceResultType::FINISHED;
	}
	state.emitted = true;

	auto result = ExecuteRewritePositionDeleteFiles(context.client, plan);
	chunk.data[0].Append(Value::BIGINT(result.rewritten_delete_files));
	chunk.data[1].Append(Value::BIGINT(result.added_delete_files));
	chunk.data[2].Append(Value::BIGINT(result.rewritten_bytes));
	chunk.data[3].Append(Value::BIGINT(result.added_bytes));
	return SourceResultType::FINISHED;
}

string PhysicalRewritePositionDeleteFiles::GetName() const {
	return "ICEBERG_REWRITE_POSITION_DELETE_FILES";
}

InsertionOrderPreservingMap<string> PhysicalRewritePositionDeleteFiles::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Table"] = plan.table_name.ToString();
	result["Groups"] = std::to_string(plan.groups.size());
	return result;
}

} // namespace duckdb
