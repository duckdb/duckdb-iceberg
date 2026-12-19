#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "storage/statistics/iceberg_bounds.hpp"
#include "duckdb/common/types/uuid.hpp"

#include <cmath>

namespace duckdb {

// Iceberg Java compares UUIDs as two signed longs; DuckDB compares unsigned bytes.
// See https://github.com/apache/iceberg/issues/14216.
static bool UUIDLessThanSigned(const Value &left, const Value &right) {
	// Undo DuckDB's internal sign-bit flip before interpreting the UUID halves as signed.
	auto left_bits = BaseUUID::ToUHugeint(left.GetValueUnsafe<hugeint_t>());
	auto right_bits = BaseUUID::ToUHugeint(right.GetValueUnsafe<hugeint_t>());
	auto left_upper = static_cast<int64_t>(left_bits.upper);
	auto right_upper = static_cast<int64_t>(right_bits.upper);
	if (left_upper != right_upper) {
		return left_upper < right_upper;
	}
	return static_cast<int64_t>(left_bits.lower) < static_cast<int64_t>(right_bits.lower);
}

//! A UUID bound is its 16 bytes in big-endian order
static Value SerializeUUIDBound(const Value &uuid) {
	data_t bytes[16];
	BaseUUID::ToBlob(uuid.GetValueUnsafe<hugeint_t>(), bytes);
	return Value::BLOB(bytes, sizeof(bytes));
}

static bool PartitionBoundLessThan(const Value &left, const Value &right) {
	if (left.type().IsFloating()) {
		auto l = left.GetValue<double>();
		auto r = right.GetValue<double>();
		if (l == 0 && r == 0) {
			return std::signbit(l) && !std::signbit(r);
		}
	}
	return left < right;
}

void ManifestPartitions::Create(ClientContext &context, const IcebergTableMetadata &metadata,
                                const IcebergTableSchema &target_schema, const IcebergPartitionSpec &partition_spec,
                                const vector<IcebergManifestEntry> &manifest_entries) {
	if (manifest_entries.empty() || partition_spec.fields.empty()) {
		return;
	}

	// Check if any entry has partition info
	for (auto &entry : manifest_entries) {
		if (entry.data_file.partition_info.empty()) {
			throw InvalidInputException(
			    "Manifest file contains entries without partition info even though there is a partition spec");
		}
	}

	has_partitions = true;

	auto num_fields = partition_spec.fields.size();
	field_summary.resize(num_fields);
	vector<Value> min_values(num_fields);
	vector<Value> max_values(num_fields);
	// Track both UUID orders: matching extrema make the bounds safe for either reader.
	vector<Value> signed_min_values(num_fields);
	vector<Value> signed_max_values(num_fields);
	vector<bool> initialized(num_fields, false);

	for (auto &entry : manifest_entries) {
		auto &data_file = entry.data_file;
		auto data_extended_partition_info =
		    data_file.GetExtendedPartitionInfo(context, metadata, target_schema, partition_spec);
		for (idx_t i = 0; i < num_fields; i++) {
			auto &extended_partition_info = data_extended_partition_info[i];
			if (extended_partition_info.value.IsNull()) {
				field_summary[i].contains_null = true;
				continue;
			}

			// Get them serialized type from the DataFilePartitionInfo's transform and source_type
			auto serialized_type =
			    extended_partition_info.transform.GetSerializedType(extended_partition_info.source_type);

			// Compare partition values in the manifest schema's type.
			auto typed_value = extended_partition_info.value.DefaultCastAs(serialized_type);

			if ((serialized_type.id() == LogicalTypeId::FLOAT && Value::IsNan(typed_value.GetValue<float>())) ||
			    (serialized_type.id() == LogicalTypeId::DOUBLE && Value::IsNan(typed_value.GetValue<double>()))) {
				field_summary[i].contains_nan = true;
				continue;
			}

			if (!initialized[i]) {
				min_values[i] = typed_value;
				max_values[i] = typed_value;
				signed_min_values[i] = typed_value;
				signed_max_values[i] = typed_value;
				initialized[i] = true;
			} else {
				if (PartitionBoundLessThan(typed_value, min_values[i])) {
					min_values[i] = typed_value;
				}
				if (PartitionBoundLessThan(max_values[i], typed_value)) {
					max_values[i] = typed_value;
				}
				if (typed_value.type().id() == LogicalTypeId::UUID) {
					if (UUIDLessThanSigned(typed_value, signed_min_values[i])) {
						signed_min_values[i] = typed_value;
					}
					if (UUIDLessThanSigned(signed_max_values[i], typed_value)) {
						signed_max_values[i] = typed_value;
					}
				}
			}
		}
	}

	for (idx_t i = 0; i < num_fields; i++) {
		if (!initialized[i] || min_values[i].type().id() != LogicalTypeId::UUID) {
			continue;
		}
		if (min_values[i] != signed_min_values[i] || max_values[i] != signed_max_values[i]) {
			// Either differing extremum can cause false pruning. Omit the entire optional list:
			// null field bounds mean all-null/NaN, and a partial list would lose field positions.
			has_partitions = false;
			field_summary.clear();
			return;
		}
	}

	// Serialize the min/max values as bounds
	for (idx_t i = 0; i < num_fields; i++) {
		if (!initialized[i]) {
			// Bounds exclude nulls and NaNs. A field containing only those values has null bounds.
			field_summary[i].lower_bound = Value(LogicalType::BLOB);
			field_summary[i].upper_bound = Value(LogicalType::BLOB);
			continue;
		}
		// min/max_values already in their partition result value types. We cast those to varchar to serialize them
		// again unless they are blob (binary or fixed[L]), which already hold the serialized bytes.
		auto &value_type = min_values[i].type();
		SerializeResult lower_result = SerializeResult(value_type, min_values[i]);
		SerializeResult upper_result = SerializeResult(value_type, max_values[i]);
		if (value_type.id() == LogicalTypeId::UUID) {
			// File metrics only provide unsigned extrema, so they cannot perform this compatibility check.
			// Keep UUID serialization here, after checking both orders over all partition values.
			lower_result = SerializeResult(value_type, SerializeUUIDBound(min_values[i]));
			upper_result = SerializeResult(value_type, SerializeUUIDBound(max_values[i]));
		} else {
			auto blob_bounds = value_type.id() == LogicalTypeId::BLOB;
			auto lower_input = blob_bounds ? min_values[i] : min_values[i].DefaultCastAs(LogicalType::VARCHAR);
			auto upper_input = blob_bounds ? max_values[i] : max_values[i].DefaultCastAs(LogicalType::VARCHAR);
			lower_result = IcebergBounds::SerializeValue(lower_input, value_type, SerializeBound::LOWER_BOUND);
			upper_result = IcebergBounds::SerializeValue(upper_input, value_type, SerializeBound::UPPER_BOUND);
		}

		if (!lower_result.HasValue() || !upper_result.HasValue()) {
			// Unlike data-file metrics, null partition bounds mean all values are null or NaN.
			// If either bound is unavailable, omit the entire optional summary list so readers
			// cannot prune a manifest containing ordinary values. Partial lists are not valid.
			has_partitions = false;
			field_summary.clear();
			return;
		}
		field_summary[i].lower_bound = lower_result.GetValue();
		field_summary[i].upper_bound = upper_result.GetValue();
	}
}

} // namespace duckdb
