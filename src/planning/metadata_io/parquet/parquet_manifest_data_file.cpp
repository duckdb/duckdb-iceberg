#include "planning/metadata_io/iceberg_manifest_cache.hpp"

#include "common/iceberg_utils.hpp"
#include "core/expression/iceberg_value.hpp"
#include "planning/iceberg_multi_file_reader.hpp"
#include "planning/scan_plan/iceberg_scan_plan_context.hpp"

namespace duckdb {
namespace {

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

IcebergDataFile BindDataFile(const IcebergScanPlanContext &context, const IcebergTrackedDataFile &entry) {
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
	file.file_path = IcebergUtils::ResolveTableRelativeLocation(context.path, entry.location);
	file.file_format = entry.file_format;
	file.file_size_in_bytes = entry.file_size_in_bytes;
	file.record_count = entry.record_count;
	file.SetFirstRowId(entry.tracking.first_row_id);
	file.sort_order_id = entry.sort_order_id;
	if (entry.split_offsets) {
		file.split_offsets = *entry.split_offsets;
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
				for (auto &partition : *entry.partition) {
					if (partition.field_id != field.partition_field_id) {
						continue;
					}
					auto value = partition.value;
					// Day partitions can be stored as DATE or as integer days since the epoch.
					if (field.transform.Type() == IcebergTransformType::DAY &&
					    value.type().id() == LogicalTypeId::DATE) {
						value = field.transform.ApplyTransform(value);
					}
					file.partition_info.push_back({partition.field_id, std::move(value)});
					break;
				}
			}
		}
	}
	BindFileMetrics(entry, context.schema, file);
	return file;
}

} // namespace

const IcebergDataFile &IcebergParsedParquetManifest::DataFile(const IcebergScanPlanContext &context, idx_t position,
                                                              const IcebergTrackedDataFile &entry) const {
	lock_guard<mutex> guard(lock);
	if (position >= data_files.size()) {
		data_files.resize(position + 1);
	}
	auto &file = data_files[position];
	if (!file) {
		file = make_uniq<const IcebergDataFile>(BindDataFile(context, entry));
	}
	return *file;
}

} // namespace duckdb
