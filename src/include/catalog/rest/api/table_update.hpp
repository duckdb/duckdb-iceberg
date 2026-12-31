#pragma once

#include "duckdb/common/vector.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/value.hpp"

#include "catalog/rest/api/iceberg_table_update.hpp"
#include "common/iceberg_constants.hpp"
#include "rest_catalog/objects/snapshot_reference.hpp"
#include "catalog/rest/api/iceberg_table_requirement.hpp"
#include "core/metadata/manifest/iceberg_manifest.hpp"
#include "core/metadata/partition/iceberg_partition_spec.hpp"
#include "core/metadata/schema/iceberg_table_schema.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/snapshot/iceberg_snapshot.hpp"
#include "core/metadata/sort/iceberg_sort_order.hpp"

namespace duckdb {

struct IcebergTable;

struct AddSchemaUpdate : public IcebergTableUpdate {
public:
	AddSchemaUpdate(shared_ptr<IcebergTableSchema> schema, optional_idx last_column_id);

public:
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::ADD_SCHEMA;

	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;

public:
	optional_idx last_column_id;
	shared_ptr<IcebergTableSchema> schema;
};

struct AssertCreateRequirement : public IcebergTableRequirement {
	static constexpr const IcebergTableRequirementType TYPE = IcebergTableRequirementType::ASSERT_CREATE;

	AssertCreateRequirement();
	void CreateRequirement(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state);
};

struct AssertTableUUIDRequirement : public IcebergTableRequirement {
	static constexpr const IcebergTableRequirementType TYPE = IcebergTableRequirementType::ASSERT_TABLE_UUID;

	explicit AssertTableUUIDRequirement(string uuid);
	void CreateRequirement(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state);

	string uuid;
};

struct AssertCurrentSchemaIdRequirement : public IcebergTableRequirement {
	static constexpr const IcebergTableRequirementType TYPE = IcebergTableRequirementType::ASSERT_CURRENT_SCHEMA_ID;

	explicit AssertCurrentSchemaIdRequirement(int32_t current_schema_id);
	void CreateRequirement(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state);

	int32_t current_schema_id;
};

struct AssertRefSnapshotId : public IcebergTableRequirement {
	static constexpr const IcebergTableRequirementType TYPE = IcebergTableRequirementType::ASSERT_REF_SNAPSHOT_ID;

	//! 'snapshot_id' is empty when the ref must not exist
	explicit AssertRefSnapshotId(optional<int64_t> snapshot_id, string ref_name = IcebergConstants::MainBranch);
	void CreateRequirement(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state);

	optional<int64_t> snapshot_id;
	string ref_name;
};

//! The table's last assigned column id (a.k.a last_column_id) must match the requirement's `last-assigned-field-id`
struct AssertLastAssignedFieldIdRequirement : public IcebergTableRequirement {
	static constexpr const IcebergTableRequirementType TYPE =
	    IcebergTableRequirementType::ASSERT_LAST_ASSIGNED_FIELD_ID;

	explicit AssertLastAssignedFieldIdRequirement(int32_t last_assigned_field_id);
	void CreateRequirement(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state);

	int32_t last_assigned_field_id;
};

struct AssertLastAssignedPartitionIdRequirement : public IcebergTableRequirement {
	static constexpr const IcebergTableRequirementType TYPE =
	    IcebergTableRequirementType::ASSERT_LAST_ASSIGNED_PARTITION_ID;

	explicit AssertLastAssignedPartitionIdRequirement(int32_t last_assigned_partition_id);
	void CreateRequirement(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state);

	int32_t last_assigned_partition_id;
};

struct AssertDefaultSpecIdRequirement : public IcebergTableRequirement {
	static constexpr const IcebergTableRequirementType TYPE = IcebergTableRequirementType::ASSERT_DEFAULT_SPEC_ID;

	explicit AssertDefaultSpecIdRequirement(int32_t default_spec_id);
	void CreateRequirement(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state);

	int32_t default_spec_id;
};

struct AssertDefaultSortOrderIdRequirement : public IcebergTableRequirement {
	static constexpr const IcebergTableRequirementType TYPE = IcebergTableRequirementType::ASSERT_DEFAULT_SORT_ORDER_ID;

	explicit AssertDefaultSortOrderIdRequirement(int32_t default_sort_order_id);
	void CreateRequirement(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) override;

	int32_t default_sort_order_id;
};

struct AssignUUIDUpdate : public IcebergTableUpdate {
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::ASSIGN_UUID;

	explicit AssignUUIDUpdate(string uuid);
	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;

	string uuid;
};

struct UpgradeFormatVersion : public IcebergTableUpdate {
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::UPGRADE_FORMAT_VERSION;

	explicit UpgradeFormatVersion(int32_t format_version);
	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;

	int32_t format_version;
};

struct SetCurrentSchema : public IcebergTableUpdate {
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::SET_CURRENT_SCHEMA;

	explicit SetCurrentSchema(int32_t schema_id);
	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;

	int32_t schema_id;
};

struct AddPartitionSpec : public IcebergTableUpdate {
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::ADD_PARTITION_SPEC;
	explicit AddPartitionSpec(const IcebergPartitionSpec &partition_spec);
	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;

	IcebergPartitionSpec partition_spec;
};

struct AddSortOrder : public IcebergTableUpdate {
	static constexpr const int64_t DEFAULT_SORT_ORDER_ID = 0;
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::ADD_SORT_ORDER;

	explicit AddSortOrder(const IcebergSortOrder &sort_order);
	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;

	IcebergSortOrder sort_order;
};

struct SetDefaultSortOrder : public IcebergTableUpdate {
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::SET_DEFAULT_SORT_ORDER;

	explicit SetDefaultSortOrder(int32_t sort_order_id);
	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;

	int32_t sort_order_id;
};

struct SetDefaultSpec : public IcebergTableUpdate {
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::SET_DEFAULT_SPEC;

	explicit SetDefaultSpec(int32_t spec_id);
	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;

	int32_t spec_id;
};

struct SetProperties : public IcebergTableUpdate {
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::SET_PROPERTIES;

	explicit SetProperties(const case_insensitive_map_t<string> &properties);
	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;

	case_insensitive_map_t<string> properties;
};

struct RemoveProperties : public IcebergTableUpdate {
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::REMOVE_PROPERTIES;

	explicit RemoveProperties(const vector<string> &properties);
	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;

	vector<string> properties;
};

//! Remove snapshots from metadata through REST "remove-snapshots".
//! This update does not delete data or metadata files.
struct RemoveSnapshots : public IcebergTableUpdate {
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::REMOVE_SNAPSHOTS;

	explicit RemoveSnapshots(vector<int64_t> snapshot_ids);
	void AddSnapshotIds(const vector<int64_t> &snapshot_ids);
	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;

	vector<int64_t> snapshot_ids;
};

struct SetLocation : public IcebergTableUpdate {
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::SET_LOCATION;

	explicit SetLocation(string location);
	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;

	string location;
};

struct SetSnapshotRef : public IcebergTableUpdate {
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::SET_SNAPSHOT_REF;

	//! Points the branch 'ref_name' at 'snapshot_id', keeping its retention settings
	explicit SetSnapshotRef(int64_t snapshot_id, string ref_name = IcebergConstants::MainBranch);
	//! Sets the ref 'ref_name' to 'ref', which includes its type and retention settings
	SetSnapshotRef(string ref_name, rest_api_objects::SnapshotReference ref);
	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;

	int64_t snapshot_id;
	string ref_name;
	//! The complete ref, when the update replaces the ref rather than moving a branch
	optional<rest_api_objects::SnapshotReference> ref;
};

struct RemoveSnapshotRef : public IcebergTableUpdate {
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::REMOVE_SNAPSHOT_REF;

	explicit RemoveSnapshotRef(string ref_name);
	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;

	string ref_name;
};

} // namespace duckdb
