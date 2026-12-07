#include "planning/scan_plan/iceberg_manifest_store.hpp"

#include "common/iceberg_utils.hpp"
#include "core/expression/iceberg_value.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "planning/iceberg_multi_file_reader.hpp"
#include "planning/metadata_io/parquet/parquet_manifest_reader.hpp"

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

void BindFileMetrics(const IcebergTrackedDataFile &entry, const IcebergTableSchema &schema, IcebergDataFile &file) {
	if (!entry.content_stats) {
		return;
	}
	for (auto &item : *entry.content_stats) {
		auto id = item.first;
		auto &stats = item.second;
		// The existing planner consumes exact counts. A V4 writer may omit tight_stats or mark counts as loose.
		if (entry.tight_stats.value_or(false)) {
			if (stats.value_count) {
				file.value_counts.emplace(id, *stats.value_count);
			}
			if (stats.null_value_count) {
				file.null_value_counts.emplace(id, *stats.null_value_count);
			}
			if (stats.nan_value_count) {
				file.nan_value_counts.emplace(id, *stats.nan_value_count);
			}
		}
		auto column = schema.TryGetColumnByFieldId(id);
		if (!column) {
			continue;
		}
		// Encode scalar bounds for the common file pruner. Unrepresented bounds (e.g. geo and variant)
		// stay unknown, as do bounds whose physical type differs from the selected table schema.
		auto bind_bound = [&](const Value &value, SerializeBound bound, unordered_map<int32_t, Value> &bounds) {
			if (value.IsNull() || value.type() != column->type) {
				return;
			}
			auto encoded = IcebergValue::SerializeValue(value, column->type, bound,
			                                            {IcebergMetricsMode::FULL, DConstants::INVALID_INDEX});
			if (encoded.HasValue()) {
				bounds.emplace(id, encoded.GetValue());
			}
		};
		bind_bound(stats.lower_bound, SerializeBound::LOWER_BOUND, file.lower_bounds);
		bind_bound(stats.upper_bound, SerializeBound::UPPER_BOUND, file.upper_bounds);
	}
}

IcebergManifestDataFile BindDataFile(const IcebergScanPlanContext &context, IcebergTrackedDataFile &entry) {
	if (entry.deletion_vector) {
		throw NotImplementedException("Scanning V4 data file '%s' with a deletion vector is not supported",
		                              entry.location);
	}
	if (entry.column_files && !entry.column_files->empty()) {
		throw NotImplementedException("Scanning V4 data file '%s' with column files is not supported", entry.location);
	}
	if (entry.key_metadata) {
		throw NotImplementedException("Scanning encrypted V4 data file '%s' is not supported", entry.location);
	}
	if (!IcebergMultiFileReader::SupportsDataFileFormat(entry.file_format)) {
		throw NotImplementedException("Scanning V4 data file '%s' in format '%s' is not supported", entry.location,
		                              entry.file_format);
	}
	if (!entry.tracking.sequence_number || !entry.tracking.file_sequence_number) {
		throw InvalidInputException("Missing sequence number for V4 data file '%s'", entry.location);
	}
	IcebergDataFile file;
	file.content = IcebergManifestEntryContentType::DATA;
	file.file_path = IcebergUtils::ResolveTableRelativeLocation(context.path, entry.location);
	file.file_format = std::move(entry.file_format);
	file.file_size_in_bytes = entry.file_size_in_bytes;
	file.record_count = entry.record_count;
	file.SetFirstRowId(entry.tracking.first_row_id);
	file.sort_order_id = entry.sort_order_id;
	if (entry.split_offsets) {
		file.split_offsets = std::move(*entry.split_offsets);
	}
	if (entry.spec_id) {
		auto spec = context.metadata.FindPartitionSpecById(*entry.spec_id);
		if (*entry.spec_id < 0 || !spec) {
			throw InvalidConfigurationException("V4 data file '%s' references unknown spec_id %d", file.file_path,
			                                    *entry.spec_id);
		}
		// The Parquet partition struct is the union of fields used across multiple specs.
		if (entry.partition) {
			for (auto &field : spec->fields) {
				for (auto &value : *entry.partition) {
					if (value.field_id == field.partition_field_id) {
						file.partition_info.push_back(std::move(value));
						break;
					}
				}
			}
		}
	}
	BindFileMetrics(entry, context.schema, file);
	return {std::move(file), entry.spec_id.value_or(IcebergPartitionSpec::NO_SPEC_ID), *entry.tracking.sequence_number};
}

class LeafManifestReadTask : public ManifestReadTask {
public:
	LeafManifestReadTask(TaskExecutor &executor, ManifestEntryReadState &batches, const IcebergScanPlanContext &context,
	                     const vector<IcebergDataManifestRef> &manifests, atomic<idx_t> &next_leaf)
	    : ManifestReadTask(executor, batches), context(context), manifests(manifests), next_leaf(next_leaf) {
	}

	TaskExecutionResult ExecuteTaskStep() override {
		if (executor.IsCancelled() || executor.HasError()) {
			return TaskExecutionResult::TASK_FINISHED;
		}
		context.context.InterruptCheck();
		if (!reader) {
			auto index = next_leaf++;
			if (index >= manifests.size()) {
				return TaskExecutionResult::TASK_FINISHED;
			}
			manifest = &manifests[index];
			auto file = ManifestFileInfo(context, manifest->location, manifest->file_size_in_bytes);
			reader = make_uniq<ParquetManifestReader>(context.context, file);
			(void)context.metadata.GetSchemaFromId(reader->header.schema_id);
			next_row_id = *manifest->tracking.first_row_id;
		}
		vector<IcebergTrackedDataFile> entries;
		auto first_position = reader->RowsRead();
		auto has_entries = reader->ReadEntries(entries);
		auto end = reader->RowsRead();
		auto expected = NumericCast<idx_t>(manifest->record_count);
		if (end > expected || (!has_entries && end != expected)) {
			throw InvalidInputException("Leaf manifest '%s' contains %llu entries, expected %llu", manifest->location,
			                            end, expected);
		}
		if (has_entries) {
			PublishEntries(first_position, entries);
		} else {
			reader.reset();
		}
		return TaskExecutionResult::TASK_NOT_FINISHED;
	}

	string TaskType() const override {
		return "IcebergLeafManifestReadTask";
	}

private:
	void PublishEntries(idx_t position, vector<IcebergTrackedDataFile> &entries) {
		vector<IcebergManifestDataFile> files;
		for (auto &entry : entries) {
			auto pos = position++;
			auto &tracking = entry.tracking;
			if (!IsLive(tracking.status)) {
				continue;
			}
			// A file masked by a later snapshot still consumes its inherited row IDs.
			if (!tracking.first_row_id) {
				tracking.first_row_id = next_row_id;
				if (!TryAddOperator::Operation(next_row_id, entry.record_count, next_row_id)) {
					throw InvalidInputException("Inherited row ID overflows in leaf manifest '%s'", manifest->location);
				}
			}
			if (manifest->manifest_info.IsMasked(pos)) {
				continue;
			}
			if (tracking.status == IcebergTrackingStatus::ADDED) {
				tracking.sequence_number = tracking.sequence_number.value_or(*manifest->tracking.sequence_number);
				tracking.file_sequence_number =
				    tracking.file_sequence_number.value_or(*manifest->tracking.sequence_number);
			}
			files.push_back(BindDataFile(context, entry));
		}
		if (!files.empty()) {
			batches->PushBatch(ManifestReadBatch(std::move(files)));
		}
	}

	const IcebergScanPlanContext &context;
	const vector<IcebergDataManifestRef> &manifests;
	atomic<idx_t> &next_leaf;
	optional_ptr<const IcebergDataManifestRef> manifest;
	unique_ptr<ParquetManifestReader> reader;
	int64_t next_row_id = 0;
};

IcebergManifestFile BindAvroManifest(const IcebergScanPlanContext &context, IcebergManifestRef &&ref,
                                     IcebergManifestContentType content) {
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
	child.root_reference = make_shared_ptr<IcebergManifestRef>(std::move(ref));
	return child;
}

} // namespace

void IcebergManifestStore::LoadRootManifest(const IcebergRootManifestRef &ref) {
	if (ref.key_id) {
		throw NotImplementedException("Encrypted Iceberg root manifests are not supported");
	}
	auto file = ManifestFileInfo(context, ref.location, ref.size_in_bytes);
	auto root = ParquetManifestReader::ReadRoot(context.context, file);
	(void)context.metadata.GetSchemaFromId(root.schema_id);
	vector<IcebergManifestDataFile> files;
	vector<IcebergDataManifestRef> leaves;
	vector<IcebergManifestListEntry> data_manifests, delete_manifests;
	for (auto &tracked : root.entries) {
		auto &tracking =
		    std::visit([](const auto &entry) -> const IcebergTracking & { return entry.tracking; }, tracked);
		if (!IsLive(tracking.status)) {
			continue;
		}
		if (auto entry = std::get_if<IcebergTrackedDataFile>(&tracked)) {
			files.push_back(BindDataFile(context, *entry));
			continue;
		}
		if (auto manifest = std::get_if<IcebergDeleteManifestRef>(&tracked)) {
			delete_manifests.emplace_back(
			    BindAvroManifest(context, std::move(*manifest), IcebergManifestContentType::DELETE));
			continue;
		}
		auto &manifest = std::get<IcebergDataManifestRef>(tracked);
		auto leaf = std::get_if<IcebergLeafManifestRef>(&manifest.target);
		if (!leaf) {
			data_manifests.emplace_back(
			    BindAvroManifest(context, std::move(manifest), IcebergManifestContentType::DATA));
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
		leaves.push_back(std::move(manifest));
	}
	// Validate the entire root before publishing: a later entry can carry deletes for an earlier file.
	committed_data_manifests = std::move(data_manifests);
	committed_delete_manifests = std::move(delete_manifests);
	leaf_manifests = std::move(leaves);
	root_data_files = std::move(files);
}

void IcebergManifestStore::ScheduleLeafManifests(TaskExecutor &executor) {
	auto &scheduler = TaskScheduler::GetScheduler(context.context);
	auto threads = MinValue<idx_t>(scheduler.NumberOfThreads(), leaf_manifests.size());
	vector<unique_ptr<BaseExecutorTask>> tasks;
	for (idx_t i = 0; i < threads; i++) {
		tasks.push_back(make_uniq<LeafManifestReadTask>(executor, read_state, context, leaf_manifests, next_leaf));
	}
	executor.ScheduleTasks(std::move(tasks));
}

} // namespace duckdb
