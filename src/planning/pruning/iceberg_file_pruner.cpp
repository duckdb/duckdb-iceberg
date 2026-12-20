#include "duckdb/storage/statistics/base_statistics.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "planning/pruning/iceberg_file_pruner.hpp"
#include "planning/scan_plan/iceberg_resolved_data_file.hpp"

#include "planning/pruning/iceberg_predicate_stats.hpp"
#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/storage/statistics/geometry_stats.hpp"
#include "common/iceberg_type.hpp"
#include "iceberg_logging.hpp"
#include "planning/pruning/iceberg_predicate.hpp"
#include "storage/statistics/iceberg_variant_statistics.hpp"

#include <cmath>

namespace duckdb {

namespace {

//! How many of a column's values in a data file are NULL, from the counts its manifest entry carries. An absent
//! null count tells us nothing, so assume both kinds of row are present.
void ApplyNullCounts(const IcebergFileMetrics &metrics, int32_t column_id, IcebergPredicateStats &stats,
                     const vector<reference<const IcebergColumnDefinition>> &parents = {}) {
	optional<int64_t> value_count;
	optional<int64_t> null_count;
	auto value_counts_it = metrics.value_counts.find(column_id);
	if (value_counts_it != metrics.value_counts.end()) {
		value_count = value_counts_it->second;
	}
	auto null_counts_it = metrics.null_value_counts.find(column_id);
	if (null_counts_it != metrics.null_value_counts.end()) {
		null_count = null_counts_it->second;
	}

	if (null_count) {
		stats.has_null = *null_count > 0;
		stats.has_not_null = value_count ? *value_count - *null_count > 0 : true;
	} else {
		stats.has_null = true;
		stats.has_not_null = value_count ? *value_count > 0 : true;
	}
	for (auto &parent : parents) {
		IcebergPredicateStats parent_stats;
		ApplyNullCounts(metrics, parent.get().id, parent_stats);
		// Container metrics can exclude NULL ancestors. A field is NULL if any ancestor is NULL, and
		// cannot have a non-NULL value when an ancestor is entirely NULL. Do not add the counts:
		// primitive metrics can already include these same NULLs.
		stats.has_null |= parent_stats.has_null;
		stats.has_not_null &= parent_stats.has_not_null;
	}
	if (stats.geometry_stats) {
		stats.geometry_stats->Set(stats.has_null ? StatsInfo::CAN_HAVE_NULL_VALUES
		                                         : StatsInfo::CANNOT_HAVE_NULL_VALUES);
		stats.geometry_stats->Set(stats.has_not_null ? StatsInfo::CAN_HAVE_VALID_VALUES
		                                             : StatsInfo::CANNOT_HAVE_VALID_VALUES);
	}
}

optional_ptr<const IcebergColumnDefinition>
ResolveStructField(const IcebergColumnDefinition &root, const ColumnIndex &column_index,
                   vector<reference<const IcebergColumnDefinition>> &parents) {
	optional_ptr<const IcebergColumnDefinition> column = root;
	optional_ptr<const ColumnIndex> index = column_index;
	while (index->HasChildren()) {
		if (column->type.id() != LogicalTypeId::STRUCT || index->ChildIndexCount() != 1) {
			return nullptr;
		}
		index = index->GetChildIndex(0);
		if (!index->HasPrimaryIndex()) {
			return nullptr;
		}
		parents.emplace_back(*column);
		column = column->GetChild(index->GetPrimaryIndex());
		if (!column) {
			return nullptr;
		}
	}
	// An extracted cast can change ordering or nullability. These metrics describe the stored field.
	if (column->type != column_index.GetScanType()) {
		return nullptr;
	}
	return column;
}

bool IsNaN(const Value &value) {
	switch (value.type().id()) {
	case LogicalTypeId::FLOAT:
		return Value::IsNan(value.GetValue<float>());
	case LogicalTypeId::DOUBLE:
		return Value::IsNan(value.GetValue<double>());
	default:
		return false;
	}
}

} // namespace

bool IcebergFilePruner::PartitionValuesMatch(const Value &left, const Value &right) {
	if (!Value::NotDistinctFrom(left, right)) {
		return false;
	}
	if (left.IsNull() || !left.type().IsFloating() || !right.type().IsFloating()) {
		return true;
	}
	auto left_number = left.GetValue<double>();
	return left_number != 0.0 || std::signbit(left_number) == std::signbit(right.GetValue<double>());
}

bool IcebergFilePruner::PartitionValuesMatchFilter(int32_t spec_id, const vector<IcebergPartitionInfo> &partition_info,
                                                   const unordered_map<int32_t, int64_t> &nan_value_counts,
                                                   const string &file_path, bool evaluate_strict,
                                                   vector<ColumnIndex> &covered_columns) const {
	if (partition_info.empty()) {
		return true;
	}

	auto partition_spec_it = metadata.partition_specs.find(spec_id);
	if (partition_spec_it == metadata.partition_specs.end()) {
		throw InvalidConfigurationException(
		    "Data file %s has partition spec %d while the metadata does not have this partition spec", file_path,
		    spec_id);
	}
	auto &partition_spec = partition_spec_it->second;
	auto &source_to_column_id = schema.GetSourceIdMap();

	unordered_map<uint64_t, idx_t> partition_info_map;
	for (idx_t i = 0; i < partition_info.size(); i++) {
		partition_info_map.emplace(partition_info[i].field_id, i);
	}

	for (auto &field : partition_spec.fields) {
		//! A void field is always NULL, regardless of the source column's value.
		if (field.transform.Type() == IcebergTransformType::VOID_TRANSFORM) {
			continue;
		}
		auto source_it = source_to_column_id.find(field.source_id);
		if (source_it == source_to_column_id.end()) {
			// Historical partition sources can be absent from the selected schema.
			continue;
		}
		const auto &column_id = source_it->second;
		auto table_filter = table_filters.GetFilterForColumnIndex(column_id);
		if (!table_filter) {
			continue;
		}

		auto it = partition_info_map.find(field.partition_field_id);
		if (it == partition_info_map.end()) {
			continue;
		}
		auto &partition_value = partition_info[it->second].value;
		auto &source_column = IcebergTableSchema::GetFromColumnIndex(schema.columns, column_id, 0);
		if (partition_value.type().id() == LogicalTypeId::VARCHAR && !partition_value.IsNull() &&
		    field.transform.GetBoundsType(source_column.type).id() != LogicalTypeId::VARCHAR) {
			// COPY's text could not be decoded in the write schema. Other fields and file metrics can still prune.
			continue;
		}
		IcebergPredicateStats stats;
		stats.lower_bound = partition_value;
		stats.upper_bound = partition_value;
		//! Every transform maps NULL to NULL, so a file under a non-NULL partition value has no NULL rows here.
		stats.has_null = partition_value.IsNull();
		stats.has_not_null = !stats.has_null;

		auto nan_counts_it = nan_value_counts.find(field.source_id);
		if (field.transform.Type() == IcebergTransformType::IDENTITY && !stats.has_null) {
			//! An identity partition is exact, even when the file has no NaN counts.
			stats.has_nan = IsNaN(partition_value);
		} else if (nan_counts_it != nan_value_counts.end()) {
			stats.has_nan = nan_counts_it->second != 0;
		}

		auto match = IcebergPredicate::MatchBounds(context, *table_filter, stats, field.transform, evaluate_strict);
		if (match == IcebergMetricsMatch::ROWS_CANNOT_MATCH) {
			auto partition_value_raw_str = stats.lower_bound ? stats.lower_bound->ToString() : "NULL";
			auto partition_value_transformed_str =
			    stats.lower_bound ? field.transform.PartitionValueToString(*stats.lower_bound) : "NULL";
			DUCKDB_LOG(context, IcebergLogType,
			           "Iceberg Filter Pushdown, skipped 'data_file': '%s', partition column '%s' has raw value %s "
			           "with transform '%s'. '%s(%s)=%s' does not match filter: %s",
			           file_path, source_column.name, partition_value_raw_str, field.transform.RawType(),
			           field.transform.RawType(), partition_value_raw_str, partition_value_transformed_str,
			           table_filter->ToString(source_column.name));
			return false;
		}
		//! A nested source is evaluated against a filter extracted from its parent's, which can drop conjuncts on
		//! other fields; only a top-level column whose own filter was evaluated whole can be covered.
		if (match == IcebergMetricsMatch::ROWS_MUST_MATCH && !column_id.HasChildren() &&
		    table_filters.TryGetFilterByColumnIndex(column_id)) {
			covered_columns.push_back(column_id);
		}
	}
	return true;
}

bool IcebergFilePruner::PartitionMatchesFilter(int32_t spec_id, const vector<IcebergPartitionInfo> &partition_info,
                                               const string &file_path) const {
	vector<ColumnIndex> covered_columns;
	return PartitionValuesMatchFilter(spec_id, partition_info, {}, file_path, false, covered_columns);
}

IcebergMetricsMatch IcebergFilePruner::FileMatchesFilter(int32_t spec_id, const IcebergDataFile &data_file,
                                                         bool evaluate_strict) const {
	D_ASSERT(table_filters.HasFilters());
	vector<ColumnIndex> covered_columns;
	if (!PartitionValuesMatchFilter(spec_id, data_file.partition_info, data_file.nan_value_counts, data_file.file_path,
	                                evaluate_strict, covered_columns)) {
		return IcebergMetricsMatch::ROWS_CANNOT_MATCH;
	}
	if (data_file.content == IcebergManifestEntryContentType::POSITION_DELETES) {
		return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
	}
	return MatchColumnMetrics(data_file, data_file.file_path, "data_file",
	                          evaluate_strict && data_file.content == IcebergManifestEntryContentType::DATA,
	                          covered_columns);
}

IcebergMetricsMatch IcebergFilePruner::MatchColumnMetrics(const IcebergFileMetrics &metrics, const string &path,
                                                          const char *file_kind, bool evaluate_strict,
                                                          const vector<ColumnIndex> &covered_columns) const {
	unordered_set<int32_t> mapping_field_ids;
	for (auto &mapping : metadata.mappings) {
		if (mapping.field_id != NumericLimits<int32_t>::Maximum()) {
			mapping_field_ids.insert(mapping.field_id);
		}
	}
	//! A filter counts once, whether a partition value or the file's own bounds proves it; a filter skipped below
	//! for lack of usable stats is never counted, so the file cannot be reported as fully matching.
	idx_t covered_filters = 0;
	for (auto &entry : table_filters) {
		auto &column_index = entry.first;
		bool covered_by_partition = false;
		for (auto &covered_column : covered_columns) {
			if (covered_column == column_index) {
				covered_by_partition = true;
				break;
			}
		}
		if (covered_by_partition) {
			covered_filters++;
		}
		auto primary_index = column_index.GetPrimaryIndex();
		auto &root = *schema.columns[primary_index];
		optional_ptr<const IcebergColumnDefinition> column_p = root;
		vector<reference<const IcebergColumnDefinition>> parents;

		if (column_index.IsPushdownExtract() && root.type.id() == LogicalTypeId::STRUCT) {
			column_p = ResolveStructField(root, column_index, parents);
			if (!column_p) {
				continue;
			}
		}
		auto &column = *column_p;
		auto column_name = column_index.GetName(root.name);

		auto &column_id = column.id;
		if (!metadata.mappings.empty() && mapping_field_ids.find(column_id) == mapping_field_ids.end()) {
			continue;
		}

		auto lower_bound_it = metrics.lower_bounds.find(column_id);
		auto upper_bound_it = metrics.upper_bounds.find(column_id);
		Value lower_bound;
		Value upper_bound;
		if (lower_bound_it != metrics.lower_bounds.end()) {
			lower_bound = lower_bound_it->second;
		}
		if (upper_bound_it != metrics.upper_bounds.end()) {
			upper_bound = upper_bound_it->second;
		}
		IcebergPredicateStats stats;

		if (column.type.id() == LogicalTypeId::VARIANT) {
			if (lower_bound.IsNull() || upper_bound.IsNull()) {
				//! No evidence for this filter; the remaining filters can still rule the file out.
				continue;
			}
			//! An extracted cast can change ordering, and an array has the bounds of its elements.
			//! These bounds describe the stored field.
			if (column_index.IsPushdownExtract() && column_index.GetScanType().id() != LogicalTypeId::VARIANT) {
				continue;
			}
			//! A filter on an extracted field refers to that field, so compare against the field's bounds
			vector<string> path;
			bool path_supported = true;
			reference<const ColumnIndex> path_index(column_index);
			while (path_index.get().HasChildren()) {
				if (path_index.get().ChildIndexCount() != 1 || path_index.get().GetChildIndex(0).HasPrimaryIndex()) {
					path_supported = false;
					break;
				}
				path_index = path_index.get().GetChildIndex(0);
				path.push_back(path_index.get().GetFieldName());
			}
			if (!path_supported) {
				continue;
			}
			Value lower_decoded;
			Value upper_decoded;
			Value lower_variant;
			Value upper_variant;
			auto lower_blob = lower_bound.GetValueUnsafe<string_t>();
			auto upper_blob = upper_bound.GetValueUnsafe<string_t>();
			if (IcebergVariantBoundsReader::Deserialize(context, lower_blob, lower_decoded) &&
			    IcebergVariantBoundsReader::RekeyBoundsVariant(lower_decoded, path, lower_variant)) {
				stats.SetLowerBound(lower_variant);
			}
			if (IcebergVariantBoundsReader::Deserialize(context, upper_blob, upper_decoded) &&
			    IcebergVariantBoundsReader::RekeyBoundsVariant(upper_decoded, path, upper_variant)) {
				stats.SetUpperBound(upper_variant);
			}
		} else {
			stats = IcebergPredicateStats::DeserializeBoundsForPruning(context, lower_bound, upper_bound, column_name,
			                                                           column.type);
		}

		if (IcebergTypeHelper::IsSpatial(column.type) && !stats.geometry_stats) {
			// A missing bbox is unknown, but the null counts can still prove that no geometry matches.
			stats.geometry_stats = make_shared_ptr<BaseStatistics>(GeometryStats::CreateUnknown(column.type));
		}
		ApplyNullCounts(metrics, column_id, stats, parents);
		if (column.type.id() == LogicalTypeId::VARIANT) {
			//! The null count leaves out variant nulls, which are read as NULL. A field is also NULL where a row
			//! lacks it or holds a null.
			stats.has_null = true;
		}

		auto nan_counts_it = metrics.nan_value_counts.find(column_id);
		if (nan_counts_it != metrics.nan_value_counts.end()) {
			stats.has_nan = nan_counts_it->second > 0;
		}

		auto &filter = *entry.second;
		auto match =
		    IcebergPredicate::MatchBounds(context, filter, stats, IcebergTransform::Identity(), evaluate_strict);
		if (match == IcebergMetricsMatch::ROWS_CANNOT_MATCH) {
			DUCKDB_LOG(context, IcebergLogType,
			           "Iceberg Filter Pushdown, skipped '%s': '%s', column '%s' with "
			           "bounds [%s, %s] did not match filter: %s",
			           file_kind, path, column_name, stats.lower_bound ? stats.lower_bound->ToString() : "N/A",
			           stats.upper_bound ? stats.upper_bound->ToString() : "N/A", filter.ToString(column_name));
			return IcebergMetricsMatch::ROWS_CANNOT_MATCH;
		}
		if (match == IcebergMetricsMatch::ROWS_MUST_MATCH && !covered_by_partition) {
			covered_filters++;
		}
	}
	//! Never claim coverage from an empty filter set, nor for a delete file (only its delete entries would match).
	if (evaluate_strict && covered_filters > 0 && covered_filters == table_filters.FilterCount()) {
		DUCKDB_LOG(context, IcebergLogType,
		           "Iceberg Strict Metrics, every row of file '%s' must match the pushed-down filters", path);
		return IcebergMetricsMatch::ROWS_MUST_MATCH;
	}
	return IcebergMetricsMatch::ROWS_MIGHT_MATCH;
}

bool IcebergFilePruner::DeleteManifestMatchesDataFile(const IcebergManifestListEntry &entry,
                                                      const IcebergResolvedDataFile &data) const {
	auto &delete_manifest = entry.GetManifest();
	if (delete_manifest.sequence_number < RequireDataSequenceNumber(data.sequence_number)) {
		return false;
	}
	// A root may omit the spec ID. Defer partition matching until the Avro header supplies it.
	if (entry.GetRootReference() && delete_manifest.partition_spec_id == IcebergPartitionSpec::NO_SPEC_ID) {
		return true;
	}

	auto partition_spec_it = metadata.partition_specs.find(delete_manifest.partition_spec_id);
	if (partition_spec_it == metadata.partition_specs.end()) {
		throw InvalidInputException("Delete manifest references partition_spec_id %d which doesn't exist",
		                            delete_manifest.partition_spec_id);
	}
	auto &delete_partition_spec = partition_spec_it->second;
	if (delete_partition_spec.IsUnpartitioned()) {
		return true;
	}
	if (delete_manifest.partition_spec_id != data.partition_spec_id) {
		return false;
	}
	if (!delete_manifest.partitions.has_partitions) {
		//! NOTE: This is conservative: the manifest doesn't have partition stats, but the partition spec matches
		//! So the manifest entries in the delete manifest might still apply
		return true;
	}

	auto &field_summaries = delete_manifest.partitions.field_summary;
	if (delete_partition_spec.fields.size() != field_summaries.size()) {
		throw InvalidInputException("Delete manifest has %d partition summaries but partition spec %d has %d fields",
		                            field_summaries.size(), delete_manifest.partition_spec_id,
		                            delete_partition_spec.fields.size());
	}

	unordered_map<uint64_t, reference<const Value>> partition_values;
	for (auto &partition : data.file.partition_info) {
		partition_values.emplace(partition.field_id, partition.value);
	}

	for (idx_t field_idx = 0; field_idx < delete_partition_spec.fields.size(); field_idx++) {
		auto &field = delete_partition_spec.fields[field_idx];
		auto partition_value_it = partition_values.find(field.partition_field_id);
		if (partition_value_it == partition_values.end()) {
			return true;
		}
		auto &partition_value = partition_value_it->second.get();
		auto &field_summary = field_summaries[field_idx];
		if (partition_value.IsNull()) {
			if (!field_summary.contains_null) {
				return false;
			}
			continue;
		}

		auto source_column = metadata.FindColumnByFieldId(NumericCast<int32_t>(field.source_id));
		if (!source_column) {
			return true;
		}
		auto partition_type = field.transform.GetSerializedType(source_column->type);
		auto typed_partition_value = partition_value.DefaultCastAs(partition_type);
		// The summary bounds leave NaN out, so a NaN partition is matched by contains_nan instead
		if (IsNaN(typed_partition_value)) {
			if (field_summary.contains_nan && !*field_summary.contains_nan) {
				return false;
			}
			continue;
		}
		auto stats = IcebergPredicateStats::DeserializeBoundsForPruning(
		    context, field_summary.lower_bound, field_summary.upper_bound, source_column->name, partition_type);
		if (stats.lower_bound && typed_partition_value < *stats.lower_bound) {
			return false;
		}
		if (stats.upper_bound && typed_partition_value > *stats.upper_bound) {
			return false;
		}
	}
	return true;
}

static optional<int64_t> FindCount(const unordered_map<int32_t, int64_t> &counts, int32_t field_id) {
	auto it = counts.find(field_id);
	if (it == counts.end()) {
		return nullopt;
	}
	return it->second;
}

void IcebergFilePruner::InitializeEqualityDeleteBounds(const IcebergDataFile &delete_file,
                                                       IcebergEqualityDeleteBounds &bounds) const {
	auto &equality_ids = delete_file.equality_ids;

	for (auto field_id : equality_ids) {
		auto delete_lower = delete_file.lower_bounds.find(field_id);
		auto delete_upper = delete_file.upper_bounds.find(field_id);
		if (delete_lower == delete_file.lower_bounds.end() || delete_upper == delete_file.upper_bounds.end()) {
			continue;
		}

		auto column_p = metadata.FindColumnByFieldId(field_id);
		if (!column_p) {
			//! Could not locate the column in the current or any historical schema
			continue;
		}
		auto &column = *column_p;
		try {
			auto delete_stats = IcebergPredicateStats::DeserializeBoundsForPruning(
			    context, delete_lower->second, delete_upper->second, column.name, column.type);
			if (!delete_stats.lower_bound || !delete_stats.upper_bound || delete_stats.lower_bound->IsNull() ||
			    delete_stats.upper_bound->IsNull()) {
				continue;
			}
			// Bounds exclude NULL and NaN. An absent count leaves that value possible.
			bool may_contain_null = FindCount(delete_file.null_value_counts, field_id) != 0;
			bool may_contain_nan = column.type.IsFloating() && FindCount(delete_file.nan_value_counts, field_id) != 0;
			bounds.columns.push_back(
			    {column, *delete_stats.lower_bound, *delete_stats.upper_bound, may_contain_null, may_contain_nan});
		} catch (std::exception &e) {
			ErrorData error(e);
			DUCKDB_LOG_DEBUG(context,
			                 "Bounds for equality delete file failed to deserialize in "
			                 "InitializeEqualityDeleteBounds, ignoring error: %s",
			                 error.Message());
		}
	}
	bounds.initialized = true;
}

//! DeleteFileIndex.canContainEqDeletesForFile: the null and value counts can rule out a match even when bounds are
//! missing. A key column that is all NULL in one file and known to have no NULL in the other cannot match.
static bool NullCountsRuleOutEqualityDelete(const IcebergTableMetadata &metadata, const IcebergDataFile &delete_file,
                                            const IcebergDataFile &data_file) {
	for (auto field_id : delete_file.equality_ids) {
		auto column = metadata.FindColumnByFieldId(field_id);
		if (!column || column->type.IsNested()) {
			//! No statistics are kept for nested types
			continue;
		}
		auto data_nulls = FindCount(data_file.null_value_counts, field_id);
		auto data_values = FindCount(data_file.value_counts, field_id);
		auto delete_nulls = FindCount(delete_file.null_value_counts, field_id);
		auto delete_values = FindCount(delete_file.value_counts, field_id);
		//! A required column holds no NULL
		const bool required = column->required;
		auto contains_null = [&](const optional<int64_t> &nulls) {
			//! An unknown count may contain NULL
			return !required && (!nulls || *nulls > 0);
		};
		auto all_null = [&](const optional<int64_t> &nulls, const optional<int64_t> &values) {
			return !required && nulls && values && *nulls == *values;
		};
		auto all_non_null = [&](const optional<int64_t> &nulls) {
			return required || (nulls && *nulls == 0);
		};
		if (contains_null(data_nulls) && contains_null(delete_nulls)) {
			continue;
		}
		if (all_null(data_nulls, data_values) && all_non_null(delete_nulls)) {
			return true;
		}
		if (all_null(delete_nulls, delete_values) && all_non_null(data_nulls)) {
			return true;
		}
	}
	return false;
}

bool IcebergFilePruner::EqualityDeleteMatchesDataFile(const IcebergDataFile &delete_file,
                                                      const IcebergDataFile &data_file,
                                                      const IcebergEqualityDeleteBounds &bounds) const {
	if (NullCountsRuleOutEqualityDelete(metadata, delete_file, data_file)) {
		DUCKDB_LOG(context, IcebergLogType,
		           "Iceberg Equality Delete Pruning, skipped 'equality_delete_file': '%s' for 'data_file': '%s', "
		           "null counts rule out a match",
		           delete_file.file_path, data_file.file_path);
		return false;
	}
	for (auto &delete_stats : bounds.columns) {
		auto &column = delete_stats.column.get();
		auto field_id = column.id;
		// Disjoint bounds rule out a match only if NULL and NaN cannot match across the two files.
		if ((delete_stats.may_contain_null && FindCount(data_file.null_value_counts, field_id) != 0) ||
		    (delete_stats.may_contain_nan && FindCount(data_file.nan_value_counts, field_id) != 0)) {
			continue;
		}
		auto data_lower = data_file.lower_bounds.find(field_id);
		auto data_upper = data_file.upper_bounds.find(field_id);
		if (data_lower == data_file.lower_bounds.end() || data_upper == data_file.upper_bounds.end()) {
			continue;
		}
		try {
			auto data_stats = IcebergPredicateStats::DeserializeBoundsForPruning(
			    context, data_lower->second, data_upper->second, column.name, column.type);
			if (!data_stats.lower_bound || !data_stats.upper_bound || data_stats.lower_bound->IsNull() ||
			    data_stats.upper_bound->IsNull()) {
				continue;
			}
			//! Test for either of these conditions:
			//! data:                   L --------- U
			//! delete:                               L --------- U
			//! delete:   L --------- U
			if (delete_stats.upper_bound < *data_stats.lower_bound ||
			    delete_stats.lower_bound > *data_stats.upper_bound) {
				DUCKDB_LOG(context, IcebergLogType,
				           "Iceberg Equality Delete Pruning, skipped 'equality_delete_file': '%s' for 'data_file': "
				           "'%s', equality field '%s' (field id %d) has bounds [%s, %s] outside data bounds [%s, %s]",
				           delete_file.file_path, data_file.file_path, column.name, field_id,
				           delete_stats.lower_bound.ToString(), delete_stats.upper_bound.ToString(),
				           data_stats.lower_bound->ToString(), data_stats.upper_bound->ToString());
				return false;
			}
		} catch (std::exception &e) {
			ErrorData error(e);
			DUCKDB_LOG_DEBUG(context,
			                 "Bounds for data file / equality delete file failed to deserialize in "
			                 "EqualityDeleteMatchesDataFile, ignoring error: %s",
			                 error.Message());
			continue;
		}
	}
	return true;
}

partition_value_map_t IcebergFilePruner::PartitionValueMap(const IcebergDataFile &data_file) {
	partition_value_map_t result;
	for (auto &partition : data_file.partition_info) {
		result.emplace(partition.field_id, partition.value);
	}
	return result;
}

bool IcebergFilePruner::DeleteFileMatchesDataFile(const IcebergDataFile &delete_file, int32_t delete_spec_id,
                                                  optional<sequence_number_t> delete_sequence,
                                                  const IcebergDataFile &data_file, int32_t data_spec_id,
                                                  optional<sequence_number_t> sequence_number,
                                                  const partition_value_map_t &data_partition_values,
                                                  optional_ptr<IcebergEqualityDeleteBounds> delete_bounds,
                                                  bool reference_checked) const {
	auto referenced_data_file = reference_checked ? nullptr : delete_file.SingleReferencedDataFile();
	if (referenced_data_file && *referenced_data_file != data_file.file_path) {
		return false;
	}

	auto delete_sequence_number = RequireDataSequenceNumber(delete_sequence);
	auto data_sequence_number = RequireDataSequenceNumber(sequence_number);

	switch (delete_file.content) {
	case IcebergManifestEntryContentType::EQUALITY_DELETES: {
		if (delete_sequence_number <= data_sequence_number) {
			return false;
		}
		break;
	}
	case IcebergManifestEntryContentType::POSITION_DELETES: {
		if (delete_sequence_number < data_sequence_number) {
			return false;
		}
		break;
	}
	default:
		throw InvalidConfigurationException("Unexpected manifest entry content type: %d",
		                                    static_cast<uint8_t>(delete_file.content));
	}

	auto partition_spec_it = metadata.partition_specs.find(delete_spec_id);
	if (partition_spec_it == metadata.partition_specs.end()) {
		throw InvalidInputException("Delete manifest references partition_spec_id %d which doesn't exist",
		                            delete_spec_id);
	}
	const bool unpartitioned_delete = partition_spec_it->second.IsUnpartitioned();
	//! Equality deletes of an unpartitioned spec apply to every partition
	const bool global_delete =
	    unpartitioned_delete && delete_file.content == IcebergManifestEntryContentType::EQUALITY_DELETES;
	//! A V4 entry has no spec ID when its file is unpartitioned, so it has the partition of an unpartitioned delete
	const bool both_unpartitioned = unpartitioned_delete && data_spec_id == IcebergPartitionSpec::NO_SPEC_ID;
	if (!global_delete && !both_unpartitioned) {
		if (delete_spec_id != data_spec_id) {
			return false;
		}

		//! Both files are under this spec, so its fields are the partition.
		for (auto &field : partition_spec_it->second.fields) {
			const Value *delete_value = nullptr;
			for (auto &delete_partition : delete_file.partition_info) {
				if (delete_partition.field_id == field.partition_field_id) {
					delete_value = &delete_partition.value;
					break;
				}
			}
			const Value *data_value = nullptr;
			auto data_it = data_partition_values.find(field.partition_field_id);
			if (data_it != data_partition_values.end()) {
				data_value = &data_it->second.get();
			}
			if (!delete_value || !data_value) {
				return false;
			}
			if (!PartitionValuesMatch(*delete_value, *data_value)) {
				return false;
			}
		}
	}
	if (delete_file.content == IcebergManifestEntryContentType::EQUALITY_DELETES) {
		D_ASSERT(delete_bounds);
		{
			lock_guard<mutex> guard(delete_bounds->lock);
			if (!delete_bounds->initialized) {
				// Publish only a fully initialized result, including an empty one.
				IcebergEqualityDeleteBounds prepared;
				InitializeEqualityDeleteBounds(delete_file, prepared);
				delete_bounds->columns = std::move(prepared.columns);
				delete_bounds->initialized = true;
			}
		}
		return EqualityDeleteMatchesDataFile(delete_file, data_file, *delete_bounds);
	}
	return true;
}

bool IcebergFilePruner::ManifestMatchesFilter(const IcebergManifestRef &ref) const {
	const auto &info = ref.manifest_info;
	// Keep validating a declared empty child against its physical entry count.
	const bool only_tombstones = !info.added_files_count && !info.existing_files_count && !info.modified_files_count;
	if (ref.record_count > 0 &&
	    (only_tombstones || (info.dv && info.dv->cardinality() == uint64_t(ref.record_count)))) {
		return false;
	}
	if (!table_filters.HasFilters() || !ref.content_stats) {
		return true;
	}
	// Manifest bounds describe the rows in the child even when its files span multiple partitions or specs.
	IcebergFileMetrics metrics;
	ref.BindContentStats(schema, metrics);
	return MatchColumnMetrics(metrics, ref.location, "manifest_file", false, {}) !=
	       IcebergMetricsMatch::ROWS_CANNOT_MATCH;
}

bool IcebergFilePruner::ManifestMatchesFilter(const IcebergManifestListEntry &entry) const {
	if (auto ref = entry.GetRootReference()) {
		return ManifestMatchesFilter(*ref);
	}
	auto &manifest = entry.GetManifest();
	// Legacy counts can be unknown. Skip tombstone-only manifests when both live-file counts are known zero.
	if (manifest.counts && manifest.counts->HasNoLiveFiles()) {
		return false;
	}
	auto path = entry.HasFile() ? entry.GetFile().manifest_path : "<in-memory>";
	auto spec_id = manifest.partition_spec_id;
	auto partition_spec_it = metadata.partition_specs.find(spec_id);
	if (partition_spec_it == metadata.partition_specs.end()) {
		throw InvalidInputException("Manifest %s references 'partition_spec_id' %d which doesn't exist", path, spec_id);
	}
	auto &partition_spec = partition_spec_it->second;
	if (!manifest.partitions.has_partitions) {
		return true;
	}

	auto &field_summaries = manifest.partitions.field_summary;
	if (partition_spec.fields.size() != field_summaries.size()) {
		throw InvalidInputException(
		    "Manifest has %d 'field_summary' entries but the referenced partition spec has %d fields",
		    field_summaries.size(), partition_spec.fields.size());
	}
	if (!table_filters.HasFilters()) {
		return true;
	}

	auto &source_to_column_id = schema.GetSourceIdMap();
	for (idx_t i = 0; i < field_summaries.size(); i++) {
		auto &field_summary = field_summaries[i];
		auto &field = partition_spec.fields[i];
		auto source_it = source_to_column_id.find(field.source_id);
		if (source_it == source_to_column_id.end()) {
			// Historical partition sources can be absent from the selected schema.
			continue;
		}
		const auto &column_id = source_it->second;
		auto table_filter = table_filters.GetFilterForColumnIndex(column_id);
		if (!table_filter) {
			continue;
		}

		auto &column = IcebergTableSchema::GetFromColumnIndex(schema.columns, column_id, 0);
		auto result_type = field.transform.GetSerializedType(column.type);
		auto stats = IcebergPredicateStats::DeserializeBoundsForPruning(
		    context, field_summary.lower_bound, field_summary.upper_bound, column.name, result_type);
		stats.has_nan = field_summary.contains_nan;
		stats.has_null = field_summary.contains_null;
		stats.has_not_null = true;

		if (IcebergPredicate::MatchBounds(context, *table_filter, stats, field.transform) ==
		    IcebergMetricsMatch::ROWS_CANNOT_MATCH) {
			DUCKDB_LOG(context, IcebergLogType,
			           "Iceberg Filter Pushdown, skipped 'manifest_file': '%s', column '%s' with "
			           "transform '%s', bounds [%s, %s] did not match filter: %s",
			           path, column.name, field.transform.RawType(),
			           stats.lower_bound ? stats.lower_bound->ToString() : "N/A",
			           stats.upper_bound ? stats.upper_bound->ToString() : "N/A", table_filter->ToString(column.name));
			return false;
		}
	}
	return true;
}

} // namespace duckdb
