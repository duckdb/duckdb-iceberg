#include "planning/scan_plan/iceberg_manifest_store.hpp"

#include "common/iceberg_utils.hpp"
#include "core/expression/iceberg_value.hpp"
#include "planning/iceberg_multi_file_reader.hpp"
#include "planning/metadata_io/parquet/parquet_manifest_reader.hpp"
#include "planning/scan_plan/iceberg_scan_plan_provider.hpp"

namespace duckdb {
namespace {

bool IsLive(IcebergTrackingStatus status) {
	return status != IcebergTrackingStatus::DELETED && status != IcebergTrackingStatus::REPLACED;
}

void BindRootFileMetrics(const IcebergTrackedDataFile &entry, const IcebergTableSchema &schema, IcebergDataFile &file) {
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

IcebergDataFile BindRootFile(IcebergTrackedDataFile &entry, const IcebergScanPlanContext &context) {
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
	IcebergDataFile file;
	file.content = IcebergManifestEntryContentType::DATA;
	file.file_path = IcebergUtils::ResolveV4Path(context.path, entry.location);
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
	BindRootFileMetrics(entry, context.schema, file);
	return file;
}

} // namespace

void IcebergManifestStore::LoadRootManifest(const IcebergRootManifestRef &ref) {
	if (ref.key_id) {
		throw NotImplementedException("Encrypted Iceberg root manifests are not supported");
	}
	OpenFileInfo file(IcebergUtils::ResolveV4Path(context.path, ref.location));
	file.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	context.file_secret.Apply(file);
	if (ref.size_in_bytes) {
		file.extended_info->options["file_size"] = Value::UBIGINT(NumericCast<idx_t>(*ref.size_in_bytes));
	}
	file.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);
	auto root = ParquetManifestReader::ReadRoot(context.context, file);
	(void)context.metadata.GetSchemaFromId(root.schema_id);
	vector<RootDataFile> files;
	for (auto &tracked : root.entries) {
		auto &tracking =
		    std::visit([](const auto &entry) -> const IcebergTracking & { return entry.tracking; }, tracked);
		if (!IsLive(tracking.status)) {
			continue;
		}
		auto entry = std::get_if<IcebergTrackedDataFile>(&tracked);
		if (!entry) {
			throw NotImplementedException("Scanning live child manifests in Iceberg V4 root '%s' is not supported",
			                              file.path);
		}
		files.push_back({BindRootFile(*entry, context), entry->spec_id.value_or(IcebergPartitionSpec::NO_SPEC_ID),
		                 *tracking.sequence_number});
	}
	// Validate the entire root before publishing: a later entry can carry deletes for an earlier file.
	root_data_files = std::move(files);
}

bool IcebergManifestStore::TryGetRootDataFileBatch(IcebergDataFileScan &scan) const {
	if (scan.next_root_file == root_data_files.size()) {
		return false;
	}
	scan.files.clear();
	scan.next_file = 0;
	auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, root_data_files.size() - scan.next_root_file);
	scan.files.reserve(count);
	for (idx_t i = 0; i < count; i++) {
		auto &entry = root_data_files[scan.next_root_file++];
		scan.files.push_back({entry.file, entry.spec_id, entry.sequence_number, entry.file.GetFirstRowId(),
		                      IcebergRowLineageMode::COMMITTED, true});
	}
	return true;
}

} // namespace duckdb
