#pragma once

#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/types/vector.hpp"

#include "core/expression/iceberg_transform.hpp"
#include "rest_catalog/objects/partition_spec.hpp"
#include "rest_catalog/objects/partition_field.hpp"
#include "rest_catalog/objects/sort_order.hpp"
#include "rest_catalog/objects/sort_field.hpp"

namespace duckdb {

struct IcebergPartitionSpecField {
public:
	//! 'assigned_field_id' replaces the field-id that V1 partition fields don't have to store (see
	//! IcebergPartitionSpec::ParseFromJson)
	static IcebergPartitionSpecField ParseFromJson(const rest_api_objects::PartitionField &field,
	                                               optional_idx assigned_field_id);

public:
	//! "Applied to the source column(s) to produce a partition value"
	IcebergTransform transform;
	//! NOTE: v3 replaces ‘source-id’ with ‘source-ids’
	//! "A source column id or a list of source column ids from the table’s schema"
	uint64_t source_id;
	//! "Used to identify a partition field and is unique within a partition spec"
	uint64_t partition_field_id;

	//! Field equivalence for unnamed partition expressions: source ID and full transform, including parameters.
	//! Partition field IDs and names are deliberately ignored so historical fields can be reused.
	bool Equals(const IcebergPartitionSpecField &other) const;

	//! Generate a preferred name using Java's partition-update convention, with an optional collision suffix.
	//! The format does not mandate this convention. Must be called after transform is set.
	void SetPartitionSpecFieldName(const string &column_name, const string &suffix = string());
	const string &GetPartitionSpecFieldName() const;

private:
	//! Stored label, independent of the source column name. Recycled fields retain it verbatim.
	string name;
};

struct IcebergPartitionSpec {
public:
	//! A V4 data file can explicitly have no partition spec.
	static constexpr int32_t NO_SPEC_ID = -1;
	IcebergPartitionSpec(int32_t spec_id) : spec_id(spec_id) {
	}

public:
	static IcebergPartitionSpec ParseFromJson(const rest_api_objects::PartitionSpec &spec, int32_t iceberg_version);
	//! A spec from a bare array of partition fields, the form of a v1 table's deprecated 'partition-spec' and of a
	//! manifest's 'partition-spec' key, which store no spec id. v1 fields without a 'field-id' get 1000 + position.
	static IcebergPartitionSpec FromFields(const vector<rest_api_objects::PartitionField> &fields, int32_t spec_id,
	                                       int32_t iceberg_version);

public:
	bool IsUnpartitioned() const;
	bool IsPartitioned() const;
	const IcebergPartitionSpecField &GetFieldBySourceId(idx_t source_id) const;
	optional_ptr<const IcebergPartitionSpecField> TryGetFieldBySourceId(idx_t source_id) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;
	//! The spec's 'fields' array, which is also the legacy 'partition-spec' of v1 table metadata
	JSONMutableValue FieldsToJSON(JSONWriter &writer) const;
	string FieldsToJSONString() const;
	const vector<IcebergPartitionSpecField> &GetFields() const;
	//! Spec compatibility: ordered source IDs, full transforms, and field names must match.
	//! Spec IDs and partition field IDs are ignored, like Java's PartitionSpec.compatibleWith, unless
	//! 'compare_field_ids' is set: a manifest's partition values are keyed by the partition field IDs.
	bool Equals(const IcebergPartitionSpec &other, bool compare_field_ids = false) const;
	//! Assign non-conflicting names to new fields (IDs >= first_new_field_id), preserving reused labels.
	//! Generated names also avoid schema collisions for Java catalog compatibility.
	void FinalizeFieldNames(const IcebergTableSchema &schema, idx_t first_new_field_id);

public:
	int32_t spec_id;
	vector<IcebergPartitionSpecField> fields;
};

} // namespace duckdb
