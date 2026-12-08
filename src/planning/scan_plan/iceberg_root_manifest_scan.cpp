#include "planning/scan_plan/iceberg_manifest_store.hpp"

#include "common/iceberg_utils.hpp"
#include "core/deletes/iceberg_delete_file.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "planning/metadata_io/parquet/parquet_manifest_reader.hpp"
#include "planning/metadata_io/iceberg_manifest_cache.hpp"
#include "planning/pruning/iceberg_file_pruner.hpp"
#include "duckdb/logging/logger.hpp"
#include "iceberg_logging.hpp"

namespace duckdb {
namespace {

bool IsLive(IcebergTrackingStatus status) {
	return status != IcebergTrackingStatus::DELETED && status != IcebergTrackingStatus::REPLACED;
}

OpenFileInfo ManifestFileInfo(const IcebergScanPlanContext &context, const string &location, optional<int64_t> size) {
	OpenFileInfo file(IcebergUtils::ResolveTableRelativeLocation(context.path, location));
	file.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	context.file_secret.Apply(file);
	if (size) {
		file.extended_info->options["file_size"] = Value::UBIGINT(NumericCast<idx_t>(*size));
	}
	file.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);
	return file;
}

IcebergResolvedDataFile ResolveDataFile(const IcebergScanPlanContext &context,
                                        const IcebergParsedParquetManifest &parsed, idx_t position,
                                        const IcebergTrackedDataFile &entry, int64_t first_row_id,
                                        optional<int64_t> inherited_sequence = nullopt) {
	auto sequence = entry.tracking.sequence_number;
	auto file_sequence = entry.tracking.file_sequence_number;
	if (entry.tracking.status == IcebergTrackingStatus::ADDED && inherited_sequence) {
		sequence = sequence.value_or(*inherited_sequence);
		file_sequence = file_sequence.value_or(*inherited_sequence);
	}
	if (!sequence || !file_sequence) {
		throw InvalidInputException("Missing sequence number for V4 data file '%s'", entry.location);
	}
	IcebergResolvedDataFile result {parsed.DataFile(context, position, entry),
	                                entry.spec_id.value_or(IcebergPartitionSpec::NO_SPEC_ID),
	                                sequence,
	                                first_row_id,
	                                IcebergRowLineageMode::COMMITTED,
	                                true};
	if (entry.deletion_vector) {
		auto &ref = *entry.deletion_vector;
		if (ref.key_metadata) {
			throw NotImplementedException("Scanning encrypted V4 deletion vector '%s' is not supported", ref.location);
		}
		auto dv = make_shared_ptr<IcebergDeleteFile>();
		dv->file_path = IcebergUtils::ResolveTableRelativeLocation(context.path, ref.location);
		dv->file_format = "puffin";
		dv->referenced_data_file = result.file.file_path;
		dv->content_offset = ref.offset;
		dv->content_size_in_bytes = ref.size_in_bytes;
		dv->record_count = ref.cardinality;
		result.deletion_vector = std::move(dv);
	}
	return result;
}

template <class MANIFEST>
shared_ptr<MANIFEST> FindCachedManifest(const IcebergScanPlanContext &context, const string &key) {
	auto cached = ObjectCache::GetObjectCache(context.context).GetWithTypePrefix<MANIFEST>(key);
	DUCKDB_LOG(context.context, IcebergLogType,
	           "Iceberg metadata phase=manifest_cache scope=%s parsed_manifest_hits=%d parsed_manifest_misses=%d",
	           MANIFEST::ObjectType(), cached ? 1 : 0, cached ? 0 : 1);
	return cached;
}

template <class MANIFEST>
void CacheManifest(const IcebergScanPlanContext &context, const string &key, const shared_ptr<MANIFEST> &parsed) {
	parsed->EstimateMemory(key.size(), context.path.size());
	context.context.InterruptCheck();
	ObjectCache::GetObjectCache(context.context).PutWithTypePrefix<MANIFEST>(key, parsed);
}

struct SelectedLeaves {
	explicit SelectedLeaves(vector<idx_t> indexes) : indexes(std::move(indexes)) {
	}
	const vector<idx_t> indexes;
	atomic<idx_t> next {0};
};

class LeafManifestReadTask : public ManifestReadTask {
public:
	LeafManifestReadTask(TaskExecutor &executor, ManifestEntryReadState &batches, const IcebergScanPlanContext &context,
	                     vector<IcebergLeafManifestScan> &leaves, shared_ptr<SelectedLeaves> selected,
	                     const optional<string> &binding_key)
	    : ManifestReadTask(executor, batches), context(context), leaves(leaves), selected(std::move(selected)),
	      binding_key(binding_key) {
	}

	TaskExecutionResult ExecuteTaskStep() override {
		if (executor.IsCancelled() || executor.HasError()) {
			return TaskExecutionResult::TASK_FINISHED;
		}
		context.context.InterruptCheck();
		if (!leaf) {
			auto next = selected->next++;
			if (next >= selected->indexes.size()) {
				return TaskExecutionResult::TASK_FINISHED;
			}
			index = selected->indexes[next];
			OpenLeaf(leaves[index]);
		}
		if (!reader) {
			const auto &entries = leaf->parsed->manifest.entries;
			auto end = MinValue<idx_t>(position + STANDARD_VECTOR_SIZE, entries.size());
			PublishEntries(entries, position, end);
			if (position == entries.size()) {
				leaf = nullptr;
			}
		} else {
			// Keep physical entries only for a cacheable miss. DataFile() owns the stable scan projection either way.
			vector<IcebergTrackedDataFile> transient;
			auto &entries = binding_key ? loading->manifest.entries : transient;
			auto start = entries.size();
			auto more = reader->ReadEntries(entries);
			ValidateCount(reader->RowsRead(), !more);
			if (more) {
				PublishEntries(entries, start, entries.size());
			} else {
				if (binding_key) {
					CacheManifest(context, key, loading);
				}
				reader.reset();
				loading.reset();
				leaf = nullptr;
			}
		}
		return TaskExecutionResult::TASK_NOT_FINISHED;
	}

	string TaskType() const override {
		return "IcebergLeafManifestReadTask";
	}

private:
	void OpenLeaf(IcebergLeafManifestScan &slot) {
		leaf = &slot;
		auto &ref = leaf->ref.get();
		auto file = ManifestFileInfo(context, ref.location, ref.file_size_in_bytes);
		if (binding_key) {
			key = ParquetManifestCacheKey(context, *binding_key, file.path, ref.file_size_in_bytes);
			leaf->parsed = FindCachedManifest<IcebergParsedLeafManifest>(context, key);
		}
		if (leaf->parsed) {
			ValidateCount(leaf->parsed->manifest.entries.size(), true);
		} else {
			reader = make_uniq<ParquetManifestReader>(context.context, file);
			loading = make_shared_ptr<IcebergParsedLeafManifest>();
			static_cast<IcebergTrackedManifestHeader &>(loading->manifest) = reader->header;
			leaf->parsed = loading;
		}
		(void)context.metadata.GetSchemaFromId(leaf->parsed->manifest.schema_id);
		next_row_id = *ref.tracking.first_row_id;
		position = 0;
	}

	void ValidateCount(idx_t count, bool complete) const {
		auto &ref = leaf->ref.get();
		auto expected = NumericCast<idx_t>(ref.record_count);
		if (count > expected || (complete && count != expected)) {
			throw InvalidInputException("Leaf manifest '%s' contains %llu entries, expected %llu", ref.location, count,
			                            expected);
		}
	}

	void PublishEntries(const vector<IcebergTrackedDataFile> &entries, idx_t start, idx_t end) {
		vector<IcebergResolvedDataFile> files;
		auto &ref = leaf->ref.get();
		for (idx_t i = start; i < end; i++, position++) {
			auto &entry = entries[i];
			if (!IsLive(entry.tracking.status)) {
				continue;
			}
			// A masked file still consumes its inherited row IDs in this root.
			auto first_row_id = entry.tracking.first_row_id.value_or(next_row_id);
			if (!entry.tracking.first_row_id &&
			    !TryAddOperator::Operation(next_row_id, entry.record_count, next_row_id)) {
				throw InvalidInputException("Inherited row ID overflows in leaf manifest '%s'", ref.location);
			}
			if (!ref.manifest_info.IsMasked(position)) {
				files.push_back(ResolveDataFile(context, *leaf->parsed, position, entry, first_row_id,
				                                ref.tracking.sequence_number));
			}
		}
		batches->PushParquetFiles(index + 1, std::move(files));
	}

	const IcebergScanPlanContext &context;
	vector<IcebergLeafManifestScan> &leaves;
	shared_ptr<SelectedLeaves> selected;
	const optional<string> &binding_key;
	optional_ptr<IcebergLeafManifestScan> leaf;
	idx_t index = 0;
	string key;
	shared_ptr<IcebergParsedLeafManifest> loading;
	unique_ptr<ParquetManifestReader> reader;
	idx_t position = 0;
	int64_t next_row_id = 0;
};

IcebergManifestFile BindAvroManifest(const IcebergScanPlanContext &context, shared_ptr<const IcebergManifestRef> owner,
                                     IcebergManifestContentType content) {
	auto &ref = *owner;
	if (ref.key_metadata) {
		throw NotImplementedException("Scanning encrypted Avro %s manifest '%s' is not supported",
		                              content == IcebergManifestContentType::DATA ? "data" : "delete", ref.location);
	}
	if (ref.spec_id && !context.metadata.FindPartitionSpecById(*ref.spec_id)) {
		throw InvalidConfigurationException("Avro manifest '%s' references unknown spec_id %d", ref.location,
		                                    *ref.spec_id);
	}
	IcebergManifest descriptor(ref.spec_id.value_or(IcebergPartitionSpec::NO_SPEC_ID), content,
	                           *ref.tracking.sequence_number);
	descriptor.first_row_id = ref.tracking.first_row_id;
	descriptor.min_sequence_number = ref.manifest_info.min_sequence_number;
	IcebergManifestFile child(IcebergUtils::ResolveTableRelativeLocation(context.path, ref.location),
	                          ref.file_size_in_bytes, *ref.tracking.snapshot_id, std::move(descriptor));
	child.root_reference = std::move(owner);
	return child;
}

} // namespace

void IcebergManifestStore::LoadRootManifest(const IcebergRootManifestRef &ref) {
	if (ref.key_id) {
		throw NotImplementedException("Encrypted Iceberg root manifests are not supported");
	}
	auto file = ManifestFileInfo(context, ref.location, ref.size_in_bytes);
	string key;
	shared_ptr<IcebergParsedRootManifest> parsed;
	parquet_binding_key.reset();
	if (ManifestCacheEnabled(context.context)) {
		parquet_binding_key = ParquetManifestBindingKey(context);
		key = ParquetManifestCacheKey(context, *parquet_binding_key, file.path, ref.size_in_bytes);
		parsed = FindCachedManifest<IcebergParsedRootManifest>(context, key);
	}
	bool cache_miss = parquet_binding_key && !parsed;
	if (!parsed) {
		parsed = make_shared_ptr<IcebergParsedRootManifest>();
		parsed->manifest = ParquetManifestReader::ReadRoot(context.context, file);
	}
	const auto &root = parsed->manifest;
	(void)context.metadata.GetSchemaFromId(root.schema_id);
	vector<IcebergResolvedDataFile> files;
	vector<IcebergLeafManifestScan> leaves;
	vector<IcebergManifestListEntry> data_manifests, delete_manifests;
	for (idx_t i = 0; i < root.entries.size(); i++) {
		auto &tracked = root.entries[i];
		auto &tracking =
		    std::visit([](const auto &entry) -> const IcebergTracking & { return entry.tracking; }, tracked);
		if (!IsLive(tracking.status)) {
			continue;
		}
		if (auto entry = std::get_if<IcebergTrackedDataFile>(&tracked)) {
			files.push_back(ResolveDataFile(context, *parsed, i, *entry, *tracking.first_row_id));
			continue;
		}
		if (auto manifest = std::get_if<IcebergDeleteManifestRef>(&tracked)) {
			delete_manifests.emplace_back(BindAvroManifest(
			    context, shared_ptr<const IcebergManifestRef>(parsed, manifest), IcebergManifestContentType::DELETE));
			continue;
		}
		auto &manifest = std::get<IcebergDataManifestRef>(tracked);
		auto leaf = std::get_if<IcebergLeafManifestRef>(&manifest.target);
		if (!leaf) {
			data_manifests.emplace_back(BindAvroManifest(
			    context, shared_ptr<const IcebergManifestRef>(parsed, &manifest), IcebergManifestContentType::DATA));
			continue;
		}
		if (manifest.key_metadata) {
			throw NotImplementedException("Scanning encrypted V4 leaf manifest '%s' is not supported",
			                              manifest.location);
		}
		if (leaf->column_files && !leaf->column_files->empty()) {
			throw NotImplementedException("Scanning V4 leaf manifest '%s' with column files is not supported",
			                              manifest.location);
		}
		leaves.push_back({manifest, nullptr});
	}
	// Validate the entire root before publishing: a later entry can carry deletes for an earlier file.
	if (cache_miss) {
		CacheManifest(context, key, parsed);
	}
	root_manifest = std::move(parsed);
	committed_data_manifests = std::move(data_manifests);
	committed_delete_manifests = std::move(delete_manifests);
	leaf_manifests = std::move(leaves);
	root_data_files = std::move(files);
}

void IcebergManifestStore::AppendParquetManifestMatches(const IcebergFilePruner &pruner, vector<bool> &matches) const {
	if (!root_manifest) {
		return;
	}
	matches.push_back(true); // Direct root entries are filtered individually.
	for (auto &leaf : leaf_manifests) {
		matches.push_back(pruner.ManifestMatchesFilter(leaf.ref.get()));
	}
}

optional<idx_t> IcebergManifestStore::EstimateParquetRows(const IcebergTableFilters &filters,
                                                          const vector<bool> &matches) const {
	if (!root_manifest) {
		return 0;
	}
	int64_t rows = 0;
	IcebergFilePruner pruner(context.context, context.metadata, context.schema, filters);
	auto &entries = root_manifest->manifest.entries;
	for (idx_t i = 0; i < entries.size(); i++) {
		context.context.InterruptCheck();
		auto data = std::get_if<IcebergTrackedDataFile>(&entries[i]);
		if (!data || !IsLive(data->tracking.status)) {
			continue;
		}
		if (filters.HasFilters()) {
			auto spec_id = data->spec_id.value_or(IcebergPartitionSpec::NO_SPEC_ID);
			auto &file = root_manifest->DataFile(context, i, *data);
			if (pruner.FileMatchesFilter(spec_id, file) == IcebergMetricsMatch::ROWS_CANNOT_MATCH) {
				continue;
			}
		}
		auto file_rows = data->record_count;
		if (data->deletion_vector) {
			file_rows -= MinValue(file_rows, data->deletion_vector->cardinality);
		}
		if (!TryAddOperator::Operation(rows, file_rows, rows)) {
			return nullopt;
		}
	}
	auto first_leaf = matches.size() - leaf_manifests.size();
	for (idx_t i = 0; i < leaf_manifests.size(); i++) {
		if (!matches[first_leaf + i]) {
			continue;
		}
		auto live_rows = leaf_manifests[i].ref.get().manifest_info.LiveRowCount();
		if (!live_rows || !TryAddOperator::Operation(rows, *live_rows, rows)) {
			return nullopt;
		}
	}
	return NumericCast<idx_t>(rows);
}

void IcebergManifestStore::ScheduleLeafManifests(TaskExecutor &executor, vector<idx_t> indexes) {
	auto &scheduler = TaskScheduler::GetScheduler(context.context);
	auto threads = MinValue<idx_t>(scheduler.NumberOfThreads(), indexes.size());
	auto selected = make_shared_ptr<SelectedLeaves>(std::move(indexes));
	vector<unique_ptr<BaseExecutorTask>> tasks;
	for (idx_t i = 0; i < threads; i++) {
		tasks.push_back(make_uniq<LeafManifestReadTask>(executor, read_state, context, leaf_manifests, selected,
		                                                parquet_binding_key));
	}
	executor.ScheduleTasks(std::move(tasks));
}

} // namespace duckdb
