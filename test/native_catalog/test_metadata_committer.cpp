#define CATCH_CONFIG_MAIN
#include "catch.hpp"

#include "catalog/iceberg_metadata_committer.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/types/uuid.hpp"

using namespace duckdb;

namespace {

ParsedTableMetadata MakeBaseTable(int32_t format_version = 2, const string &location = "/tmp/test_table") {
	string json = StringUtil::Format(R"({
		"format-version": %d,
		"table-uuid": "11111111-1111-1111-1111-111111111111",
		"location": "%s",
		"last-sequence-number": 1,
		"last-updated-ms": 1700000000000,
		"last-column-id": 2,
		"current-schema-id": 0,
		"schemas": [
			{
				"type": "struct",
				"schema-id": 0,
				"fields": [
					{"id": 1, "name": "id", "required": true, "type": "long"},
					{"id": 2, "name": "name", "required": false, "type": "string"}
				]
			}
		],
		"default-spec-id": 0,
		"partition-specs": [{"spec-id": 0, "fields": []}],
		"last-partition-id": 999,
		"default-sort-order-id": 0,
		"sort-orders": [{"order-id": 0, "fields": []}],
		"properties": {"owner": "duckdb"},
		"current-snapshot-id": 100,
		"refs": {
			"main": {"snapshot-id": 100, "type": "branch"}
		},
		"snapshots": [
			{
				"snapshot-id": 100,
				"sequence-number": 1,
				"timestamp-ms": 1700000000000,
				"manifest-list": "/tmp/test_table/metadata/snap-100.avro",
				"summary": {"operation": "append"},
				"schema-id": 0
			}
		],
		"snapshot-log": [
			{"timestamp-ms": 1700000000000, "snapshot-id": 100}
		],
		"metadata-log": []
	})",
	                                 format_version, location);
	return IcebergMetadataCommitter::ParseTableMetadata(
	    json, location + "/metadata/00000-00000000-0000-0000-0000-000000000000.metadata.json");
}

} // namespace

TEST_CASE("IcebergMetadataCommitter checks all TableRequirements", "[committer]") {
	auto parsed = MakeBaseTable();
	optional<rest_api_objects::TableMetadata> existing = parsed.metadata.Copy();
	optional<rest_api_objects::TableMetadata> absent;

	SECTION("assert-create") {
		vector<rest_api_objects::TableRequirement> reqs;
		rest_api_objects::TableRequirement req;
		req.assert_create.emplace();
		req.assert_create->type = "assert-create";
		reqs.push_back(std::move(req));

		REQUIRE(IcebergMetadataCommitter::CheckTableRequirements(absent, reqs).ok);
		REQUIRE_FALSE(IcebergMetadataCommitter::CheckTableRequirements(existing, reqs).ok);
	}

	SECTION("assert-table-uuid") {
		vector<rest_api_objects::TableRequirement> reqs;
		rest_api_objects::TableRequirement req;
		req.assert_table_uuid.emplace();
		req.assert_table_uuid->type = "assert-table-uuid";
		req.assert_table_uuid->uuid = "11111111-1111-1111-1111-111111111111";
		reqs.push_back(std::move(req));

		REQUIRE(IcebergMetadataCommitter::CheckTableRequirements(existing, reqs).ok);
		reqs[0].assert_table_uuid->uuid = "22222222-2222-2222-2222-222222222222";
		REQUIRE_FALSE(IcebergMetadataCommitter::CheckTableRequirements(existing, reqs).ok);
		REQUIRE_FALSE(IcebergMetadataCommitter::CheckTableRequirements(absent, reqs).ok);
	}

	SECTION("assert-ref-snapshot-id") {
		vector<rest_api_objects::TableRequirement> reqs;
		rest_api_objects::TableRequirement req;
		req.assert_ref_snapshot_id.emplace();
		req.assert_ref_snapshot_id->type = "assert-ref-snapshot-id";
		req.assert_ref_snapshot_id->ref = "main";
		req.assert_ref_snapshot_id->snapshot_id = 100;
		reqs.push_back(std::move(req));

		REQUIRE(IcebergMetadataCommitter::CheckTableRequirements(existing, reqs).ok);
		reqs[0].assert_ref_snapshot_id->snapshot_id = 999;
		REQUIRE_FALSE(IcebergMetadataCommitter::CheckTableRequirements(existing, reqs).ok);
		reqs[0].assert_ref_snapshot_id->ref = "nonexistent";
		reqs[0].assert_ref_snapshot_id->snapshot_id.reset();
		REQUIRE(IcebergMetadataCommitter::CheckTableRequirements(existing, reqs).ok);
	}

	SECTION("assert-current-schema-id, field-id, spec-id, partition-id, sort-order-id") {
		vector<rest_api_objects::TableRequirement> reqs;
		{
			rest_api_objects::TableRequirement r;
			r.assert_current_schema_id.emplace();
			r.assert_current_schema_id->current_schema_id = 0;
			reqs.push_back(std::move(r));
		}
		{
			rest_api_objects::TableRequirement r;
			r.assert_last_assigned_field_id.emplace();
			r.assert_last_assigned_field_id->last_assigned_field_id = 2;
			reqs.push_back(std::move(r));
		}
		{
			rest_api_objects::TableRequirement r;
			r.assert_default_spec_id.emplace();
			r.assert_default_spec_id->default_spec_id = 0;
			reqs.push_back(std::move(r));
		}
		{
			rest_api_objects::TableRequirement r;
			r.assert_last_assigned_partition_id.emplace();
			r.assert_last_assigned_partition_id->last_assigned_partition_id = 999;
			reqs.push_back(std::move(r));
		}
		{
			rest_api_objects::TableRequirement r;
			r.assert_default_sort_order_id.emplace();
			r.assert_default_sort_order_id->default_sort_order_id = 0;
			reqs.push_back(std::move(r));
		}
		REQUIRE(IcebergMetadataCommitter::CheckTableRequirements(existing, reqs).ok);

		reqs[1].assert_last_assigned_field_id->last_assigned_field_id = 5;
		REQUIRE_FALSE(IcebergMetadataCommitter::CheckTableRequirements(existing, reqs).ok);
	}
}

TEST_CASE("IcebergMetadataCommitter applies all supported TableUpdates and rejects encryption", "[committer]") {
	auto base = MakeBaseTable(2);

	SECTION("add-schema with nested struct/list/map advances last-column-id and -1 placeholder resolves") {
		string schema_json = R"({
			"type": "struct",
			"schema-id": 1,
			"fields": [
				{"id": 1, "name": "id", "required": true, "type": "long"},
				{"id": 3, "name": "items", "required": false, "type": {"type": "list", "element-id": 4, "element": "string", "element-required": false}},
				{"id": 5, "name": "attrs", "required": false, "type": {"type": "map", "key-id": 6, "key": "string", "value-id": 7, "value": {"type": "struct", "fields": [{"id": 8, "name": "nested", "required": false, "type": "int"}]}, "value-required": false}}
			]
		})";
		auto doc = JSONDocument::Parse(schema_json.c_str(), schema_json.size());
		vector<rest_api_objects::TableUpdate> updates;
		{
			rest_api_objects::TableUpdate u;
			u.add_schema_update.emplace();
			u.add_schema_update->schema = rest_api_objects::Schema::FromJSON(doc->GetRoot());
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.set_current_schema_update.emplace();
			u.set_current_schema_update->schema_id = -1;
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.remove_schemas_update.emplace();
			u.remove_schemas_update->schema_ids = {0};
			updates.push_back(std::move(u));
		}

		auto plan = IcebergMetadataCommitter::ApplyTableUpdates(std::move(base), updates, 1700000001000);
		REQUIRE(*plan.new_metadata.current_schema_id == 1);
		REQUIRE(*plan.new_metadata.last_column_id == 8);
		REQUIRE(plan.new_metadata.schemas->size() == 1);
		REQUIRE(plan.new_metadata.metadata_log->value.size() == 1);
		REQUIRE(IcebergMetadataCommitter::ExtractMetadataVersion(plan.new_metadata_location) == 1);
	}

	SECTION("placeholder -1 without preceding add-* throws") {
		vector<rest_api_objects::TableUpdate> updates;
		rest_api_objects::TableUpdate u;
		u.set_current_schema_update.emplace();
		u.set_current_schema_update->schema_id = -1;
		updates.push_back(std::move(u));
		REQUIRE_THROWS_AS(IcebergMetadataCommitter::ApplyTableUpdates(std::move(base), updates, 1700000001000),
		                  InvalidInputException);
	}

	SECTION("partition spec, sort order, snapshot, ref, properties, statistics, location, uuid, format upgrade") {
		vector<rest_api_objects::TableUpdate> updates;
		{
			rest_api_objects::TableUpdate u;
			u.assign_uuidupdate.emplace();
			u.assign_uuidupdate->uuid = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.upgrade_format_version_update.emplace();
			u.upgrade_format_version_update->format_version = 3;
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.add_partition_spec_update.emplace();
			u.add_partition_spec_update->spec.spec_id = 1;
			rest_api_objects::PartitionField pf;
			pf.source_id = 1;
			pf.name = "id_part";
			pf.transform.value = "identity";
			pf.field_id = 1000;
			u.add_partition_spec_update->spec.fields.push_back(std::move(pf));
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.set_default_spec_update.emplace();
			u.set_default_spec_update->spec_id = -1;
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.remove_partition_specs_update.emplace();
			u.remove_partition_specs_update->spec_ids = {0};
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.add_sort_order_update.emplace();
			u.add_sort_order_update->sort_order.order_id = 1;
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.set_default_sort_order_update.emplace();
			u.set_default_sort_order_update->sort_order_id = -1;
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.add_snapshot_update.emplace();
			u.add_snapshot_update->snapshot.snapshot_id = 200;
			u.add_snapshot_update->snapshot.sequence_number = 2;
			u.add_snapshot_update->snapshot.timestamp_ms = 1700000002000;
			u.add_snapshot_update->snapshot.summary.operation = "append";
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.set_snapshot_ref_update.emplace();
			u.set_snapshot_ref_update->ref_name = "main";
			u.set_snapshot_ref_update->snapshot_reference.snapshot_id = 200;
			u.set_snapshot_ref_update->snapshot_reference.type = "branch";
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.remove_snapshots_update.emplace();
			u.remove_snapshots_update->snapshot_ids = {100};
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.set_location_update.emplace();
			u.set_location_update->location = "/tmp/relocated";
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.set_properties_update.emplace();
			u.set_properties_update->updates["foo"] = "bar";
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.remove_properties_update.emplace();
			u.remove_properties_update->removals = {"owner"};
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.set_statistics_update.emplace();
			u.set_statistics_update->statistics.snapshot_id = 200;
			u.set_statistics_update->statistics.statistics_path = "/tmp/stats.puffin";
			u.set_statistics_update->statistics.file_size_in_bytes = 123;
			u.set_statistics_update->statistics.file_footer_size_in_bytes = 45;
			updates.push_back(std::move(u));
		}
		{
			rest_api_objects::TableUpdate u;
			u.set_partition_statistics_update.emplace();
			u.set_partition_statistics_update->partition_statistics.snapshot_id = 200;
			u.set_partition_statistics_update->partition_statistics.statistics_path = "/tmp/pstats.parquet";
			u.set_partition_statistics_update->partition_statistics.file_size_in_bytes = 67;
			updates.push_back(std::move(u));
		}

		auto plan = IcebergMetadataCommitter::ApplyTableUpdates(std::move(base), updates, 1700000002000);
		REQUIRE(plan.new_metadata.table_uuid == "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
		REQUIRE(plan.new_metadata.format_version == 3);
		REQUIRE(*plan.new_metadata.next_row_id == 0);
		REQUIRE(*plan.new_metadata.default_spec_id == 1);
		REQUIRE(*plan.new_metadata.last_partition_id == 1000);
		REQUIRE(*plan.new_metadata.default_sort_order_id == 1);
		REQUIRE(*plan.new_metadata.last_sequence_number == 2);
		REQUIRE(*plan.new_metadata.current_snapshot_id == 200);
		REQUIRE(plan.new_metadata.snapshots->size() == 1);
		REQUIRE(plan.new_metadata.snapshot_log->value.size() == 1);
		REQUIRE(plan.new_metadata.snapshot_log->value[0].snapshot_id == 200);
		REQUIRE(*plan.new_metadata.location == "/tmp/relocated");
		REQUIRE(plan.new_metadata.properties->count("owner") == 0);
		REQUIRE(plan.new_metadata.properties->at("foo") == "bar");
		REQUIRE(plan.new_metadata.statistics->size() == 1);
		REQUIRE(plan.new_metadata.partition_statistics->size() == 1);
	}

	SECTION("encryption updates throw NotImplementedException") {
		vector<rest_api_objects::TableUpdate> add_key_updates;
		rest_api_objects::TableUpdate u1;
		u1.add_encryption_key_update.emplace();
		add_key_updates.push_back(std::move(u1));
		REQUIRE_THROWS_AS(IcebergMetadataCommitter::ApplyTableUpdates(MakeBaseTable(), add_key_updates, 1700000001000),
		                  NotImplementedException);

		vector<rest_api_objects::TableUpdate> rem_key_updates;
		rest_api_objects::TableUpdate u2;
		u2.remove_encryption_key_update.emplace();
		u2.remove_encryption_key_update->key_id = "k1";
		rem_key_updates.push_back(std::move(u2));
		REQUIRE_THROWS_AS(IcebergMetadataCommitter::ApplyTableUpdates(MakeBaseTable(), rem_key_updates, 1700000001000),
		                  NotImplementedException);
	}
}

TEST_CASE("IcebergMetadataCommitter preserves Spark/PyIceberg unknown keys and v3 fields on round-trip", "[committer]") {
	string spark_v3_json = R"({
		"format-version": 3,
		"table-uuid": "33333333-3333-3333-3333-333333333333",
		"location": "/tmp/spark_v3",
		"last-sequence-number": 5,
		"last-updated-ms": 1700000005000,
		"next-row-id": 4200,
		"last-column-id": 2,
		"current-schema-id": 0,
		"schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]}],
		"default-spec-id": 0,
		"partition-specs": [{"spec-id": 0, "fields": []}],
		"last-partition-id": 999,
		"default-sort-order-id": 0,
		"sort-orders": [{"order-id": 0, "fields": []}],
		"properties": {"write.metadata.previous-versions-max": "1", "write.metadata.delete-after-commit.enabled": "true"},
		"snapshots": [],
		"snapshot-log": [],
		"metadata-log": [
			{"timestamp-ms": 1699999990000, "metadata-file": "/tmp/spark_v3/metadata/00000-old.metadata.json"}
		],
		"statistics": [
			{"snapshot-id": 10, "statistics-path": "/tmp/spark_v3/metadata/s.puffin", "file-size-in-bytes": 100, "file-footer-size-in-bytes": 20, "blob-metadata": []}
		],
		"partition-statistics": [
			{"snapshot-id": 10, "statistics-path": "/tmp/spark_v3/metadata/ps.parquet", "file-size-in-bytes": 50}
		],
		"custom-spark-extension-field": {"version": 7, "tags": ["a", "b"]}
	})";

	auto parsed = IcebergMetadataCommitter::ParseTableMetadata(
	    spark_v3_json, "/tmp/spark_v3/metadata/00001-curr.metadata.json");
	vector<rest_api_objects::TableUpdate> updates;
	rest_api_objects::TableUpdate u;
	u.set_properties_update.emplace();
	u.set_properties_update->updates["updated-by"] = "duckdb";
	updates.push_back(std::move(u));

	auto plan = IcebergMetadataCommitter::ApplyTableUpdates(std::move(parsed), updates, 1700000006000);
	// Metadata-log pruned to max 1, old file recorded for delete-after-commit
	REQUIRE(plan.new_metadata.metadata_log->value.size() == 1);
	REQUIRE(plan.new_metadata.metadata_log->value[0].metadata_file == "/tmp/spark_v3/metadata/00001-curr.metadata.json");
	REQUIRE(plan.pruned_metadata_files.size() == 1);
	REQUIRE(plan.pruned_metadata_files[0] == "/tmp/spark_v3/metadata/00000-old.metadata.json");

	// Reparse serialized JSON and verify unknown top-level key + v3 next-row-id + statistics survived
	auto reparsed_doc = JSONDocument::Parse(plan.new_metadata_json.c_str(), plan.new_metadata_json.size());
	auto root = reparsed_doc->GetRoot();
	REQUIRE(root.GetMember("next-row-id").GetSignedInteger() == 4200);
	REQUIRE(root.GetMember("custom-spark-extension-field").IsObject());
	REQUIRE(root.GetMember("custom-spark-extension-field").GetMember("version").GetSignedInteger() == 7);
	REQUIRE(root.GetMember("statistics").IsArray());
	REQUIRE(root.GetMember("partition-statistics").IsArray());
}

TEST_CASE("IcebergMetadataCommitter gzip metadata write and read round-trip", "[committer]") {
	LocalFileSystem fs;
	string tmp_dir = "/tmp/duckdb_iceberg_committer_test_" + UUID::ToString(UUID::GenerateRandomUUID());
	auto base = MakeBaseTable(2, tmp_dir);

	vector<rest_api_objects::TableUpdate> updates;
	rest_api_objects::TableUpdate u;
	u.set_properties_update.emplace();
	u.set_properties_update->updates["write.metadata.compression-codec"] = "gzip";
	updates.push_back(std::move(u));

	auto plan = IcebergMetadataCommitter::ApplyTableUpdates(std::move(base), updates, 1700000009000);
	REQUIRE(plan.compression_codec == "gzip");
	REQUIRE(StringUtil::EndsWith(plan.new_metadata_location, ".gz.metadata.json"));

	IcebergMetadataCommitter::WriteMetadataFile(fs, plan.new_metadata_location, plan.new_metadata_json,
	                                            plan.compression_codec);
	auto reread = IcebergMetadataCommitter::ReadTableMetadata(fs, plan.new_metadata_location);
	REQUIRE(reread.metadata.table_uuid == "11111111-1111-1111-1111-111111111111");
	REQUIRE(reread.metadata.properties->at("write.metadata.compression-codec") == "gzip");

	fs.RemoveDirectory(tmp_dir);
}

TEST_CASE("IcebergMetadataCommitter handles ViewRequirements and all ViewUpdates", "[committer]") {
	vector<rest_api_objects::ViewUpdate> updates;
	{
		rest_api_objects::ViewUpdate u;
		u.assign_uuidupdate.emplace();
		u.assign_uuidupdate->uuid = "44444444-4444-4444-4444-444444444444";
		updates.push_back(std::move(u));
	}
	{
		rest_api_objects::ViewUpdate u;
		u.upgrade_format_version_update.emplace();
		u.upgrade_format_version_update->format_version = 1;
		updates.push_back(std::move(u));
	}
	{
		rest_api_objects::ViewUpdate u;
		u.set_location_update.emplace();
		u.set_location_update->location = "/tmp/my_view";
		updates.push_back(std::move(u));
	}
	{
		string view_schema_json =
		    R"({"type":"struct","schema-id":0,"fields":[{"id":1,"name":"x","required":false,"type":"int"}]})";
		auto sdoc = JSONDocument::Parse(view_schema_json.c_str(), view_schema_json.size());
		rest_api_objects::ViewUpdate u;
		u.add_schema_update.emplace();
		u.add_schema_update->schema = rest_api_objects::Schema::FromJSON(sdoc->GetRoot());
		updates.push_back(std::move(u));
	}
	{
		rest_api_objects::ViewUpdate u;
		u.add_view_version_update.emplace();
		u.add_view_version_update->view_version.version_id = 1;
		u.add_view_version_update->view_version.schema_id = -1;
		u.add_view_version_update->view_version.timestamp_ms = 1700000010000;
		u.add_view_version_update->view_version.summary["engine-name"] = "DuckDB";
		u.add_view_version_update->view_version.default_namespace.value = {"ns"};
		rest_api_objects::ViewRepresentation repr;
		repr.sqlview_representation.emplace();
		repr.sqlview_representation->type = "sql";
		repr.sqlview_representation->sql = "SELECT 1 AS x";
		repr.sqlview_representation->dialect = "duckdb";
		u.add_view_version_update->view_version.representations.push_back(std::move(repr));
		updates.push_back(std::move(u));
	}
	{
		rest_api_objects::ViewUpdate u;
		u.set_current_view_version_update.emplace();
		u.set_current_view_version_update->view_version_id = -1;
		updates.push_back(std::move(u));
	}
	{
		rest_api_objects::ViewUpdate u;
		u.set_properties_update.emplace();
		u.set_properties_update->updates["k1"] = "v1";
		u.set_properties_update->updates["k2"] = "v2";
		updates.push_back(std::move(u));
	}
	{
		rest_api_objects::ViewUpdate u;
		u.remove_properties_update.emplace();
		u.remove_properties_update->removals = {"k2"};
		updates.push_back(std::move(u));
	}

	auto plan = IcebergMetadataCommitter::ApplyViewUpdates(nullopt, updates, 1700000010000);
	REQUIRE(plan.new_metadata.view_uuid == "44444444-4444-4444-4444-444444444444");
	REQUIRE(plan.new_metadata.current_version_id == 1);
	REQUIRE(plan.new_metadata.versions.size() == 1);
	REQUIRE(plan.new_metadata.versions[0].schema_id == 0);
	REQUIRE(plan.new_metadata.version_log.size() == 1);
	REQUIRE(plan.new_metadata.properties->at("k1") == "v1");
	REQUIRE(plan.new_metadata.properties->count("k2") == 0);

	// View requirement check
	optional<rest_api_objects::ViewMetadata> cur = plan.new_metadata.Copy();
	vector<rest_api_objects::ViewRequirement> vreqs;
	rest_api_objects::ViewRequirement vr;
	vr.assert_view_uuid.emplace();
	vr.assert_view_uuid->uuid = "44444444-4444-4444-4444-444444444444";
	vreqs.push_back(std::move(vr));
	REQUIRE(IcebergMetadataCommitter::CheckViewRequirements(cur, vreqs).ok);
	vreqs[0].assert_view_uuid->uuid = "wrong";
	REQUIRE_FALSE(IcebergMetadataCommitter::CheckViewRequirements(cur, vreqs).ok);
}
