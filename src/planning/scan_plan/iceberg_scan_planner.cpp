#include "storage/metadata/iceberg_snapshot_selection.hpp"
#include "storage/iceberg_file_utils.hpp"
#include "planning/scan_plan/iceberg_scan_planner.hpp"

#include "catalog/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/transaction/iceberg_transaction_data.hpp"
#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "planning/scan_plan/iceberg_partition_constants.hpp"
#include "planning/pruning/iceberg_file_pruner.hpp"
#include "planning/scan_plan/iceberg_scan_plan_provider.hpp"
#include "planning/scan_plan/iceberg_scan_statistics.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/operator/numeric_cast.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/table/row_group_reorderer.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/storage/statistics/node_statistics.hpp"
#include "iceberg_logging.hpp"
#include "iceberg_options.hpp"

namespace duckdb {

IcebergScanPlanner::IcebergScanPlanner(ClientContext &context_p, shared_ptr<IcebergScanInfo> scan_info,
                                       const string &path, const IcebergOptions &options_p)
    : shared_state(make_shared_ptr<IcebergScanPlanState>(context_p, std::move(scan_info), path, options_p)),
      context(shared_state->context), fs(shared_state->fs) {
}

IcebergScanPlanner::IcebergScanPlanner(shared_ptr<IcebergScanPlanState> shared_state_p)
    : shared_state(std::move(shared_state_p)), context(shared_state->context), fs(shared_state->fs) {
}

IcebergScanPlanner::~IcebergScanPlanner() {
	if (scan_tasks) {
		DUCKDB_LOG(context, IcebergLogType,
		           "Iceberg metadata phase=delete_planning scope=planner_view scan_tasks=%llu "
		           "delete_candidate_visits=%llu delete_predicate_evaluations=%llu",
		           scan_tasks, delete_candidate_visits.load(), delete_predicate_evaluations.load());
	}
}

unique_ptr<IcebergScanPlanner> IcebergScanPlanner::CreateView(IcebergTableFilters filters) const {
	unique_ptr<RowGroupOrderOptions> filtered_scan_order;
	{
		annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
		shared_state->FreezeConfiguration();
		filtered_scan_order = scan_order.CopyOptions();
	}
	auto result = unique_ptr<IcebergScanPlanner>(new IcebergScanPlanner(shared_state));
	result->table_filters = std::move(filters);
	if (filtered_scan_order) {
		result->SetScanOrder(std::move(filtered_scan_order));
	}
	return result;
}

const string &IcebergScanPlanner::GetPath() const {
	return shared_state->Configuration().path;
}

const IcebergOptions &IcebergScanPlanner::GetOptions() const {
	return shared_state->Configuration().options;
}

bool IcebergScanPlanner::ShouldRelocateFiles() const {
	return GetOptions().allow_moved_paths && !GetSnapshot().HasRootManifest();
}

const IcebergFileSecret &IcebergScanPlanner::GetFileSecret() const {
	return shared_state->Configuration().scan_info->file_secret;
}

const IcebergTableMetadata &IcebergScanPlanner::GetMetadata() const {
	return shared_state->Configuration().scan_info->metadata;
}

const IcebergTableSchema &IcebergScanPlanner::GetSchema() const {
	return shared_state->Configuration().scan_info->schema;
}

ClientContext &IcebergScanPlanner::GetContext() const {
	return context;
}

bool IcebergScanPlanner::HasScanInfo() const {
	return shared_state->Configuration().scan_info != nullptr;
}

bool IcebergScanPlanner::HasTransactionData() const {
	return shared_state->Configuration().scan_info->transaction_data;
}

const IcebergSnapshotScanInfo &IcebergScanPlanner::GetSnapshot() const {
	return shared_state->Configuration().scan_info->snapshot_info;
}

optional_ptr<IcebergTableSchemaVersion> IcebergScanPlanner::GetTable() const {
	return shared_state->Configuration().table;
}

void IcebergScanPlanner::SetTable(IcebergTableSchemaVersion &table) {
	annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
	shared_state->SetTable(table);
}

void IcebergScanPlanner::SetScanInfo(shared_ptr<IcebergScanInfo> scan_info) {
	annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
	shared_state->SetScanInfo(std::move(scan_info));
}

void IcebergScanPlanner::SetOptions(const IcebergOptions &new_options) {
	annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
	shared_state->SetOptions(new_options);
}

void IcebergScanPlanner::SetScanOrder(unique_ptr<RowGroupOrderOptions> order_options) {
	annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
	scan_order.Set(std::move(order_options));
}

void IcebergScanPlanner::DisableServerSidePlanning() {
	annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
	shared_state->DisableServerSidePlanning();
}

void IcebergScanPlanner::RequireRowIds() {
	annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
	shared_state->RequireRowIds();
}

void IcebergScanPlanner::RequireCompleteDeleteFiles() {
	annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
	shared_state->RequireCompleteDeleteFiles();
}

const IcebergScanConfiguration &IcebergScanPlanner::Configuration() const {
	return shared_state->Configuration();
}

const IcebergTableFilters &IcebergScanPlanner::Filters() const {
	return table_filters;
}

IcebergScanPlanProvider &IcebergScanPlanner::GetScanPlanProvider() const {
	return shared_state->GetScanPlanProvider(table_filters, scan_order);
}

IcebergDeletePlanningContext IcebergScanPlanner::GetDeletePlanningContext(IcebergScanPlanProvider &provider) const {
	return {context,
	        fs,
	        GetPath(),
	        GetOptions(),
	        GetMetadata(),
	        GetSchema(),
	        table_filters,
	        delete_manifests,
	        delete_manifest_matches,
	        provider,
	        shared_state->Configuration().complete_delete_files};
}

void IcebergScanPlanner::InitializeView() const {
	if (view_initialized) {
		return;
	}
	auto &provider = GetScanPlanProvider();
	provider.LoadManifestList();
	IcebergFilePruner pruner(context, GetMetadata(), GetSchema(), table_filters);
	auto &committed_data = provider.DataManifests();
	for (auto &manifest : committed_data) {
		data_scan.manifests.emplace_back(manifest);
		data_scan.matching_manifests.push_back(pruner.ManifestMatchesFilter(manifest));
	}
	for (auto &manifest : provider.TransactionDataManifests()) {
		auto &metadata = manifest.get().manifest_metadata;
		D_ASSERT(metadata);
		auto lineage_mode =
		    metadata->format_version >= 3 ? IcebergRowLineageMode::STORED_ONLY : IcebergRowLineageMode::NONE;
		data_scan.manifests.emplace_back(manifest, lineage_mode);
		data_scan.matching_manifests.push_back(pruner.ManifestMatchesFilter(manifest.get()));
	}
	provider.AppendParquetManifestMatches(pruner, data_scan.matching_manifests);
	auto &committed_deletes = provider.DeleteManifests();
	bool has_matching_deletes = false;
	// A V4 DELETE must find earlier positional deletes for each target file, even when the
	// deleted rows fall outside WHERE. Its new vector supersedes those positions for future reads.
	IcebergTableFilters unfiltered;
	IcebergFilePruner delete_pruner(context, GetMetadata(), GetSchema(),
	                                shared_state->Configuration().complete_delete_files ? unfiltered : table_filters);
	for (auto &manifest : committed_deletes) {
		delete_manifests.emplace_back(manifest);
		auto matches = delete_pruner.ManifestMatchesFilter(manifest);
		delete_manifest_matches.push_back(matches);
		has_matching_deletes |= matches;
	}
	for (auto &manifest : provider.TransactionDeleteManifests()) {
		delete_manifests.emplace_back(manifest);
		auto matches = pruner.ManifestMatchesFilter(manifest.get());
		delete_manifest_matches.push_back(matches);
		has_matching_deletes |= matches;
	}
	has_matching_delete_manifests.store(has_matching_deletes);
	view_initialized = true;
}

bool IcebergScanPlanner::ConsumeDataFileBatches(idx_t file_id, IcebergScanPlanProvider &provider) const {
	auto &transaction_data = shared_state->Configuration().scan_info->transaction_data;
	// Applying a scan order needs every matching file. An unordered scan can stop at the requested file.
	while (file_id >= data_files.size() || scan_order.IsPending()) {
		if (data_scan.next_file == data_scan.files.size()) {
			provider.GetDataFileBatch(data_scan);
			if (data_scan.files.empty()) {
				return false;
			}
		}
		auto &data = data_scan.files[data_scan.next_file++];
		auto &file = data.file;
		if (!data.is_live ||
		    (transaction_data && transaction_data->IsFileInvalidated({file.file_path, file.content_offset}))) {
			continue;
		}
		if (table_filters.HasFilters() &&
		    IcebergFilePruner(context, GetMetadata(), GetSchema(), table_filters)
		            .FileMatchesFilter(data.partition_spec_id, file) == IcebergMetricsMatch::ROWS_CANNOT_MATCH) {
			continue;
		}
		IcebergDeleteTarget target {{data.partition_spec_id, file.partition_info}, data.leaf_location};
		if (ShouldRelocateFiles()) {
			auto entry_path = IcebergFileUtils::GetFullPath(GetPath(), file.file_path, fs);
			if (entry_path != file.file_path) {
				shared_state->delete_targets[entry_path] = target;
			}
		}
		shared_state->delete_targets[file.file_path] = std::move(target);
		if (!StringUtil::CIEquals(file.file_format, "puffin")) {
			data_files.push_back(data);
		}
	}
	return true;
}

optional<IcebergResolvedDataFile> IcebergScanPlanner::GetDataFile(idx_t file_id) const {
	while (true) {
		optional_ptr<IcebergScanPlanProvider> provider;
		idx_t next_batch;
		{
			annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
			InitializeView();
			provider = &GetScanPlanProvider();
			if (!data_scan.started) {
				provider->StartDataManifestScan(data_scan.matching_manifests, table_filters.FilterCount());
				data_scan.started = true;
			}
			if (ConsumeDataFileBatches(file_id, *provider)) {
				return data_files[file_id];
			}
			next_batch = data_scan.manifest_cursor.next_batch_idx;
		}
		// Help the readers or wait for their next batch without holding up another scan view.
		if (!provider->WaitForDataFileBatch(next_batch)) {
			annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
			if (!provider->TryFinishScanTasks()) {
				continue;
			}
			scan_order.Apply(context, GetSchema(), has_matching_delete_manifests.load(), data_files);
			if (file_id >= data_files.size()) {
				return nullopt;
			}
			return data_files[file_id];
		}
	}
}

IcebergDataFileDescriptor IcebergScanPlanner::CreateDataFileDescriptor(const IcebergResolvedDataFile &entry) const {
	auto &file = entry.file;
	IcebergDataFileDescriptor task;
	task.original_file_path = file.file_path;
	task.file_path =
	    ShouldRelocateFiles() ? IcebergFileUtils::GetFullPath(GetPath(), file.file_path, fs) : file.file_path;
	task.file_format = file.file_format;
	task.file_size_in_bytes = file.file_size_in_bytes;
	task.record_count = file.record_count;
	task.sequence_number = RequireDataSequenceNumber(entry.sequence_number);
	task.first_row_id = entry.first_row_id;
	task.row_lineage_mode = entry.row_lineage_mode;
	task.partition_spec_id = entry.partition_spec_id;
	return task;
}

optional<IcebergDataFileDescriptor> IcebergScanPlanner::GetDataFileDescriptor(idx_t file_id) const {
	auto entry = GetDataFile(file_id);
	if (!entry) {
		return nullopt;
	}
	return CreateDataFileDescriptor(*entry);
}

optional<IcebergFileScanTask> IcebergScanPlanner::GetScanTask(idx_t file_id) const {
	auto entry = GetDataFile(file_id);
	if (!entry) {
		return nullopt;
	}
	IcebergFileScanTask task;
	{
		annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
		task = IcebergFileScanTask(CreateDataFileDescriptor(*entry));
		task.partition_constants = IcebergPartitionConstants::Resolve(
		    context, task.partition_spec_id, entry->file.partition_info, GetMetadata(), GetSchema());
		task.partition_values = entry->file.partition_info;
		scan_tasks++;
	}
	// Delete manifest I/O must run without the shared planning lock.
	task.delete_files = ResolveApplicableDeleteFiles(*entry);
	task.qualify_delete_paths = GetSnapshot().HasRootManifest();
	return task;
}

idx_t IcebergScanPlanner::GetTotalFileCount() const {
	idx_t file_id = 0;
	while (GetDataFileDescriptor(file_id)) {
		file_id++;
	}
	return file_id;
}

bool IcebergScanPlanner::HasInvalidatedFiles() const {
	auto &transaction_data = shared_state->Configuration().scan_info->transaction_data;
	return transaction_data && transaction_data->HasInvalidatedFiles();
}

unique_ptr<NodeStatistics> IcebergScanPlanner::GetCardinality() const {
	//! The manifest counts still include the files replaced earlier in this transaction
	if (GetMetadata().iceberg_version == 1 || HasInvalidatedFiles()) {
		return nullptr;
	}
	annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
	InitializeView();
	auto parquet_rows = GetScanPlanProvider().EstimateParquetRows(table_filters, data_scan.matching_manifests);
	if (!parquet_rows) {
		return nullptr;
	}
	IcebergScanStatistics statistics(data_scan.manifests, data_scan.matching_manifests, delete_manifests,
	                                 delete_manifest_matches);
	auto cardinality = statistics.EstimateCardinality(*parquet_rows);
	if (!cardinality) {
		return nullptr;
	}
	if (GetSnapshot().HasRootManifest()) {
		// Matching delete summaries can overlap or refer to other files. The estimate is not an upper bound.
		return make_uniq<NodeStatistics>(*cardinality);
	}
	auto max_cardinality = statistics.MaxCardinality(*parquet_rows);
	if (!max_cardinality) {
		return nullptr;
	}
	// The estimate subtracts delete records, which is not a bound: delete records can overlap (two position delete
	// files that delete the same rows) or match nothing (an equality delete record for a key with no older row).
	// A maximum below the real row count lets the optimizer remove a LIMIT.
	return make_uniq<NodeStatistics>(*cardinality, *max_cardinality);
}

static bool TableStatisticsEnabled(ClientContext &context) {
	Value setting;
	if (context.TryGetCurrentSetting(ENABLE_TABLE_STATISTICS_CONFIG_VARIABLE, setting) && !setting.IsNull()) {
		return setting.GetValue<bool>();
	}
	return DEFAULT_ENABLE_TABLE_STATISTICS;
}

unique_ptr<BaseStatistics> IcebergScanPlanner::GetColumnStatistics(column_t column_index) const {
	//! Changes made earlier in this transaction are not in any statistics file
	if (!HasScanInfo() || HasTransactionData() || !TableStatisticsEnabled(context)) {
		return nullptr;
	}
	auto snapshot = GetSnapshot().snapshot;
	if (!snapshot) {
		return nullptr;
	}
	auto statistics_file = GetMetadata().FindStatisticsFile(snapshot->snapshot_id);
	if (!statistics_file) {
		return nullptr;
	}
	auto &columns = GetSchema().columns;
	if (column_index >= columns.size()) {
		return nullptr;
	}
	auto &column = *columns[column_index];
	auto distinct_count = statistics_file->GetDistinctCount(column.id);
	if (!distinct_count || *distinct_count == 0) {
		return nullptr;
	}
	auto result = BaseStatistics::CreateUnknown(column.type);
	result.SetDistinctCount(NumericCast<idx_t>(*distinct_count));
	return result.ToUnique();
}

void IcebergScanPlanner::GetStatistics(vector<PartitionStatistics> &result) const {
	// Manifest counts still include files invalidated by uncommitted rewrites.
	if (GetMetadata().iceberg_version == 1 || HasInvalidatedFiles() || table_filters.HasFilters()) {
		return;
	}
	auto &transaction_data = shared_state->Configuration().scan_info->transaction_data;
	PartitionStatistics stats;
	if (GetSnapshot().HasRootManifest() || (transaction_data && GetMetadata().iceberg_version >= 4)) {
		// Child summaries describe groups of files. Inspect the visible entries to validate formats
		// and resolve per-file delete effects, using the same masks and sequence numbers as execution.
		int64_t total = 0;
		for (idx_t i = 0;; i++) {
			context.InterruptCheck();
			auto task = GetScanTask(i);
			if (!task) {
				break;
			}
			auto rows = IcebergScanStatistics::ExactTaskRowCount(*task);
			if (!rows || !TryAddOperator::Operation(total, *rows, total)) {
				return;
			}
		}
		stats.count = NumericCast<idx_t>(total);
	} else {
		annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
		InitializeView();
		auto count = IcebergScanStatistics(data_scan.manifests, data_scan.matching_manifests, delete_manifests,
		                                   delete_manifest_matches)
		                 .ExactManifestListRowCount();
		if (!count) {
			return;
		}
		stats.count = *count;
	}
	stats.count_type = CountType::COUNT_EXACT;
	result.push_back(stats);
}

IcebergDeleteTarget IcebergScanPlanner::GetDeleteTarget(const string &file_path) const {
	annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
	auto entry = shared_state->delete_targets.find(file_path);
	if (entry != shared_state->delete_targets.end()) {
		return entry->second;
	}
	throw InvalidConfigurationException("Could not find data file '%s' in manifest entries", file_path);
}

vector<IcebergDeleteFile> IcebergScanPlanner::ResolveApplicableDeleteFiles(const IcebergResolvedDataFile &data) const {
	vector<IcebergDeleteFile> result;
	if (data.deletion_vector) {
		result.push_back(*data.deletion_vector);
	}
	if (!has_matching_delete_manifests.load()) {
		return result;
	}
	optional_ptr<IcebergScanPlanProvider> provider;
	{
		annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
		InitializeView();
		provider = &GetScanPlanProvider();
	}
	// Descriptors and view filters are frozen. Only cursor/data-file publication
	// and acquisition of completed index handles use the broad planning lock.
	auto delete_context = GetDeletePlanningContext(*provider);
	auto manifest_indexes = IcebergDeletePlanner::GetDeleteManifestsForDataFile(delete_context, data);
	if (manifest_indexes.empty()) {
		return result;
	}
	provider->ReadDeleteManifests(manifest_indexes, table_filters.FilterCount());
	vector<IcebergDeleteManifestHandle> indexes;
	{
		annotated_lock_guard<annotated_mutex> guard(shared_state->lock);
		indexes = provider->GetDeleteIndexes(manifest_indexes);
	}
	auto &data_file = data.file;
	auto partition_values = IcebergFilePruner::PartitionValueMap(data_file);
	idx_t candidates_visited = 0;
	for (auto &handle : indexes) {
		auto root_ref = delete_manifests[handle.manifest_idx].entry.GetRootReference();
		auto buckets = handle.index->Lookup(data_file.file_path, data.partition_spec_id, partition_values);
		for (auto &bucket : buckets) {
			candidates_visited += bucket.get().size();
			for (auto entry_idx : bucket.get()) {
				// The cached index returns physical Avro positions. Visibility belongs to this root.
				if (root_ref && root_ref->manifest_info.IsMasked(entry_idx)) {
					continue;
				}
				auto &delete_entry = handle.index->Entries()[entry_idx];
				if (!IcebergDeletePlanner::DeleteEntryMatchesDataFileReference(delete_context, delete_entry, data,
				                                                               root_ref != nullptr)) {
					continue;
				}
				if (table_filters.HasFilters() &&
				    !DeleteEntryMatchesFilters(delete_context, handle, entry_idx, delete_entry)) {
					continue;
				}
				optional_ptr<IcebergEqualityDeleteBounds> bounds;
				if (delete_entry.data_file.content == IcebergManifestEntryContentType::EQUALITY_DELETES) {
					bounds = &shared_state->GetEqualityDeleteBounds(handle.manifest_idx, entry_idx);
				}
				if (IcebergDeletePlanner::DeleteEntryAppliesToDataFile(delete_context, handle, delete_entry, data,
				                                                       partition_values, bounds)) {
					result.emplace_back(delete_entry.data_file);
					if (root_ref && delete_context.complete_delete_files) {
						result.back().manifest_location = root_ref->location;
					}
				}
			}
		}
	}
	delete_candidate_visits += candidates_visited;
	return result;
}

bool IcebergScanPlanner::DeleteEntryMatchesFilters(const IcebergDeletePlanningContext &delete_context,
                                                   const IcebergDeleteManifestHandle &handle, idx_t entry_idx,
                                                   const IcebergManifestEntry &entry) const {
	optional_ptr<DeletePredicateResult> cached;
	{
		lock_guard<mutex> guard(delete_predicate_lock);
		auto &slot = delete_entry_matches[handle.manifest_idx][entry_idx];
		if (!slot) {
			slot = make_uniq<DeletePredicateResult>();
		}
		cached = slot.get();
	}
	// The stable entry allocation survives map growth. No cache lock is held
	// while acquiring the planning lock (matching never reacquires that lock).
	lock_guard<mutex> guard(cached->lock);
	if (!cached->matches) {
		auto matches = IcebergDeletePlanner::DeleteEntryMatchesFilters(delete_context, handle, entry);
		cached->matches = matches;
		delete_predicate_evaluations++;
	}
	return *cached->matches;
}

} // namespace duckdb
