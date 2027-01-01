#include "storage/statistics/iceberg_bounds.hpp"
#include "common/iceberg_location.hpp"
#include "planning/metadata_io/iceberg_manifest_cache.hpp"

#include "common/iceberg_utils.hpp"
#include "common/iceberg_value.hpp"
#include "execution/scan/iceberg_multi_file_reader.hpp"
#include "planning/scan_plan/iceberg_scan_plan_context.hpp"

namespace duckdb {

void IcebergTrackedFileFields::BindContentStats(const IcebergTableSchema &schema, IcebergFileMetrics &metrics) const {
	if (!content_stats) {
		return;
	}
	for (auto &item : *content_stats) {
		auto id = item.first;
		auto &stats = item.second;
		// The existing planner consumes exact counts. A V4 writer may omit tight_stats or mark counts as loose.
		if (tight_stats.value_or(false)) {
			if (stats.value_count) {
				metrics.value_counts.emplace(id, *stats.value_count);
			}
			if (stats.null_value_count) {
				metrics.null_value_counts.emplace(id, *stats.null_value_count);
			}
			if (stats.nan_value_count) {
				metrics.nan_value_counts.emplace(id, *stats.nan_value_count);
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
			auto encoded = IcebergBounds::SerializeValue(value, column->type, bound,
			                                             {IcebergMetricsMode::FULL, DConstants::INVALID_INDEX});
			if (encoded.HasValue()) {
				bounds.emplace(id, encoded.GetValue());
			}
		};
		bind_bound(stats.lower_bound, SerializeBound::LOWER_BOUND, metrics.lower_bounds);
		bind_bound(stats.upper_bound, SerializeBound::UPPER_BOUND, metrics.upper_bounds);
	}
}

namespace {

IcebergDataFile BindDataFile(const IcebergScanPlanContext &context, const IcebergTrackedDataFile &entry) {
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
	file.file_path = IcebergLocation::ResolveTableRelativeLocation(context.path, entry.location);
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
	entry.BindContentStats(context.schema, file);
	return file;
}

//! Upper bound for the paths, containers and re-encoded metrics BindDataFile can materialize.
idx_t ProjectionBudget(const IcebergScanPlanContext &context, const IcebergTrackedDataFile &entry) {
	idx_t bytes =
	    sizeof(IcebergDataFile) + 2 * (context.path.size() + entry.location.size() + entry.file_format.size() + 3);
	if (entry.split_offsets) {
		bytes += entry.split_offsets->size() * sizeof(int64_t);
	}
	if (entry.partition) {
		bytes += 2 * entry.partition->size() * sizeof(IcebergPartitionInfo);
	}
	if (entry.content_stats) {
		auto count = entry.content_stats->size();
		bytes += 3 * manifest_cache::MapMemory<int64_t>(2 * count + 16, count) +
		         2 * manifest_cache::MapMemory<Value>(2 * count + 16, count);
		for (auto &field : *entry.content_stats) {
			bytes += 2 * (manifest_cache::ValueMemory(field.second.lower_bound) +
			              manifest_cache::ValueMemory(field.second.upper_bound));
		}
	}
	return bytes;
}

idx_t ProjectedMemory(const IcebergDataFile &file) {
	auto retained = sizeof(file) + file.file_path.capacity() + file.file_format.capacity() + 2 +
	                file.split_offsets.capacity() * sizeof(int64_t) +
	                file.partition_info.capacity() * sizeof(IcebergPartitionInfo) +
	                manifest_cache::MapMemory(file.value_counts) + manifest_cache::MapMemory(file.null_value_counts) +
	                manifest_cache::MapMemory(file.nan_value_counts) + manifest_cache::MapMemory(file.lower_bounds) +
	                manifest_cache::MapMemory(file.upper_bounds);
	for (const auto *bounds : {&file.lower_bounds, &file.upper_bounds}) {
		for (auto &field : *bounds) {
			retained += manifest_cache::ValueMemory(field.second);
		}
	}
	return retained;
}

} // namespace

const IcebergDataFile &IcebergParsedParquetManifest::DataFile(const IcebergScanPlanContext &context, idx_t position,
                                                              const IcebergTrackedDataFile &entry,
                                                              IcebergMetadataReservation *transient) const {
	lock_guard<mutex> guard(lock);
	if (position >= data_files.size()) {
		data_files.resize(position + 1);
	}
	auto &file = data_files[position];
	if (!file) {
		auto allocation = projection_memory.EmptyLike();
		allocation.Resize(ProjectionBudget(context, entry));
		auto result = make_uniq<IcebergDataFile>(BindDataFile(context, entry));
		// A loose metric or mismatched bound may have no projection. Keep only what was bound.
		auto retained = ProjectedMemory(*result);
		// Partition Values share their backing storage with the physical row. Transfer the charge for
		// variable-length values only when the cache-off reader is about to discard that row.
		idx_t shared = 0;
		if (transient) {
			for (auto &field : result->partition_info) {
				if (field.value.type().InternalType() == PhysicalType::VARCHAR) {
					shared += manifest_cache::ValueMemory(field.value);
				}
			}
		}
		allocation.Resize(retained);
		if (shared) {
			allocation.Merge(transient->Split(shared));
		}
		file = std::move(result);
		projection_memory.Merge(std::move(allocation));
	}

	return *file;
}

} // namespace duckdb
