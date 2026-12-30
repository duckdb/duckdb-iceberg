#include "core/metadata/partition/iceberg_partition_spec.hpp"
#include "core/metadata/partition/iceberg_partition.hpp"
#include "core/metadata/schema/iceberg_table_schema.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/string_util.hpp"

#include <algorithm>

namespace duckdb {

string IcebergPartition::ValuesKey(const vector<IcebergPartitionInfo> &fields) {
	vector<IcebergPartitionInfo> sorted = fields;
	std::sort(sorted.begin(), sorted.end(),
	          [](const IcebergPartitionInfo &a, const IcebergPartitionInfo &b) { return a.field_id < b.field_id; });
	//! Length-prefix values so partition keys cannot collide on delimiters.
	string out;
	for (auto &p : sorted) {
		out += std::to_string(p.field_id);
		out += ":";
		if (p.value.IsNull()) {
			out += "NULL";
		} else {
			auto val_str = p.value.ToString();
			out += std::to_string(val_str.size());
			out += ":";
			out += val_str;
		}
		out += ";";
	}
	return out;
}

bool IcebergPartitionSpecField::Equals(const IcebergPartitionSpecField &other) const {
	return source_id == other.source_id && transform.RawType() == other.transform.RawType();
}

bool IcebergPartitionSpec::Equals(const IcebergPartitionSpec &other, bool compare_field_ids) const {
	if (fields.size() != other.fields.size()) {
		return false;
	}
	for (idx_t i = 0; i < fields.size(); i++) {
		if (!fields[i].Equals(other.fields[i]) ||
		    fields[i].GetPartitionSpecFieldName() != other.fields[i].GetPartitionSpecFieldName()) {
			return false;
		}
		if (compare_field_ids && fields[i].partition_field_id != other.fields[i].partition_field_id) {
			return false;
		}
	}
	return true;
}

bool IcebergPartitionSpec::IsPartitioned() const {
	//! A partition spec is considered partitioned if it has at least one field that doesn't have a 'void' transform
	for (const auto &field : fields) {
		if (field.transform != IcebergTransformType::VOID_TRANSFORM) {
			return true;
		}
	}

	return false;
}

bool IcebergPartitionSpec::IsUnpartitioned() const {
	return !IsPartitioned();
}

const vector<IcebergPartitionSpecField> &IcebergPartitionSpec::GetFields() const {
	return fields;
}

void IcebergPartitionSpecField::SetPartitionSpecFieldName(const string &column_name, const string &suffix) {
	switch (transform.Type()) {
	case IcebergTransformType::IDENTITY:
	case IcebergTransformType::VOID_TRANSFORM:
		name = column_name;
		break;
	case IcebergTransformType::BUCKET:
		name = StringUtil::Format("%s_bucket_%d", column_name, transform.GetBucketModulo());
		break;
	case IcebergTransformType::TRUNCATE:
		name = StringUtil::Format("%s_trunc_%d", column_name, transform.GetTruncateWidth());
		break;
	case IcebergTransformType::YEAR:
		name = column_name + "_year";
		break;
	case IcebergTransformType::MONTH:
		name = column_name + "_month";
		break;
	case IcebergTransformType::DAY:
		name = column_name + "_day";
		break;
	case IcebergTransformType::HOUR:
		name = column_name + "_hour";
		break;
	default:
		throw NotImplementedException("No default partition field name for transform '%s'", transform.RawType());
	}
	name += suffix;
}

void IcebergPartitionSpec::FinalizeFieldNames(const IcebergTableSchema &schema, idx_t first_new_field_id) {
	case_insensitive_map_t<int32_t> schema_field_ids;
	case_insensitive_set_t reserved_names;
	for (auto &field : schema.GetFullNames()) {
		schema_field_ids.emplace(field.second, field.first);
		reserved_names.insert(field.second);
	}

	case_insensitive_set_t assigned_names;
	unordered_map<uint64_t, unordered_set<string>> source_transforms;
	for (auto &field : fields) {
		auto &name = field.GetPartitionSpecFieldName();
		// Generating another label must not turn a repeated expression into a second partition field.
		if (!source_transforms[field.source_id].insert(field.transform.RawType()).second) {
			throw InvalidInputException("Cannot use partition name more than once: %s", name);
		}
		reserved_names.insert(name);
		if (field.partition_field_id < first_new_field_id && !assigned_names.insert(name).second) {
			throw InvalidInputException("Cannot use partition name more than once: %s", name);
		}
	}

	for (auto &field : fields) {
		if (field.partition_field_id < first_new_field_id) {
			continue;
		}
		auto &name = field.GetPartitionSpecFieldName();
		auto column = schema_field_ids.find(name);
		bool schema_conflict =
		    column != schema_field_ids.end() && (field.transform.Type() != IcebergTransformType::IDENTITY ||
		                                         static_cast<uint64_t>(column->second) != field.source_id);
		if (schema_conflict || assigned_names.count(name)) {
			auto source_name = schema.GetFullColumnName(field.source_id);
			auto base_suffix = "_" + to_string(field.partition_field_id);
			auto suffix = base_suffix;
			idx_t attempt = 0;
			do {
				field.SetPartitionSpecFieldName(source_name, suffix);
				suffix = base_suffix + "_" + to_string(++attempt);
			} while (reserved_names.count(name));
		}
		assigned_names.insert(name);
		reserved_names.insert(name);
	}
}

const string &IcebergPartitionSpecField::GetPartitionSpecFieldName() const {
	return name;
}

optional_ptr<const IcebergPartitionSpecField> IcebergPartitionSpec::TryGetFieldBySourceId(idx_t source_id) const {
	for (auto &field : fields) {
		if (field.source_id == source_id) {
			return field;
		}
	}
	return nullptr;
}

const IcebergPartitionSpecField &IcebergPartitionSpec::GetFieldBySourceId(idx_t source_id) const {
	auto res = TryGetFieldBySourceId(source_id);
	if (!res) {
		throw InvalidConfigurationException("Field with source_id %d doesn't exist in this partition spec (id %d)",
		                                    source_id, spec_id);
	}
	return *res;
}

} // namespace duckdb
