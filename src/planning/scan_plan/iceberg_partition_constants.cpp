#include "planning/scan_plan/iceberg_partition_constants.hpp"
#include "common/iceberg_value.hpp"

namespace duckdb {

unordered_map<int32_t, Value> IcebergPartitionConstants::Resolve(ClientContext &context, int32_t spec_id,
                                                                 const vector<IcebergPartitionInfo> &partition_values,
                                                                 const IcebergTableMetadata &metadata,
                                                                 const IcebergTableSchema &schema) {
	auto spec = metadata.FindDataFilePartitionSpec(spec_id);
	if (!spec) {
		throw InvalidConfigurationException("'partition_spec_id' %d doesn't exist in the metadata", spec_id);
	}
	unordered_map<int32_t, Value> constants;
	//! A source column can have several partition fields (e.g. identity and bucket); only identity ones carry its value
	for (auto &field : spec->fields) {
		if (field.transform != IcebergTransformType::IDENTITY || constants.count(field.source_id)) {
			continue;
		}
		auto type = metadata.GetSchemas().GetPartitionSourceType(context, field.source_id, schema);
		if (!type) {
			continue;
		}
		for (auto &partition : partition_values) {
			if (partition.field_id == field.partition_field_id) {
				auto value = partition.value.IsNull()
				                 ? Value(*type)
				                 : IcebergValue::TransformPartitionValue(context, partition.value, *type);
				constants.emplace(field.source_id, std::move(value));
				break;
			}
		}
	}
	return constants;
}

} // namespace duckdb
