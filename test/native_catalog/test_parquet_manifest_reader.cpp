#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "planning/metadata_io/parquet/parquet_manifest_reader.hpp"

using namespace duckdb;

namespace {

const string HEADER = R"('format-version': '4', 'schema-id': '17')";
// Deliberately reorder and rename fields, including tracking.status (field ID zero).
const string LEAF_COLUMNS = R"(i::VARCHAR AS path, 'parquet' AS fmt, 83::BIGINT AS bytes,
    {'s': (i % 5)::INTEGER} AS track, 0 AS kind, (i + 1)::BIGINT AS rows)";
const string LEAF_IDS = "path:100, fmt:101, bytes:104, track:{__duckdb_field_id:147, s:0}, kind:134, rows:103";

struct ManifestTest {
	ManifestTest() : database(nullptr), connection(database) {
		path = FileSystem::CreateLocal()->JoinPath(FileSystem::GetWorkingDirectory(),
		                                           "manifest-" + UUID::ToString(UUID::GenerateRandomUUID()) +
		                                               "[1].parquet");
	}
	~ManifestTest() {
		FileSystem::CreateLocal()->TryRemoveFile(path);
	}

	void Write(const string &select, const string &ids, const string &header = HEADER) {
		auto sql = "COPY (" + select + ") TO '" + path + "' (FORMAT PARQUET, ROW_GROUP_SIZE 2048, FIELD_IDS {" + ids +
		           "}, KV_METADATA {" + header + "})";
		auto result = connection.Query(sql);
		if (result->HasError()) {
			FAIL(result->GetError());
		}
		connection.BeginTransaction();
	}
	IcebergRootManifest Root() {
		return ParquetManifestReader::ReadRoot(*connection.context, OpenFileInfo(path));
	}
	IcebergLeafManifest Leaf() {
		return ParquetManifestReader::ReadLeaf(*connection.context, OpenFileInfo(path));
	}

	DuckDB database;
	Connection connection;
	string path;
};

} // namespace

TEST_CASE("Parquet leaf entries retain their physical positions and inheritable fields", "[iceberg_parquet_manifest]") {
	ManifestTest test;
	test.Write("SELECT 0 AS file_row_number, " + LEAF_COLUMNS + " FROM range(9000) r(i) ORDER BY i",
	           "file_row_number:810, " + LEAF_IDS);
	auto file = Value::STRUCT({{"filename", Value(test.path)}});
	auto groups =
	    test.connection.Query("SELECT num_row_groups FROM parquet_file_metadata(?)", Value::LIST(file.type(), {file}));
	REQUIRE_FALSE(groups->HasError());
	auto group_counts = groups->Fetch();
	REQUIRE(group_counts);
	REQUIRE(group_counts->GetValue(0, 0).GetValue<int64_t>() > 1);
	auto leaf = test.Leaf();
	CHECK(leaf.schema_id == 17);
	CHECK(leaf.format_version == 4);
	REQUIRE(leaf.entries.size() == 9000);
	for (idx_t i : {0, 1, 2, 3, 4, 2047, 2048, 4096, 8191, 8999}) {
		auto &entry = leaf.entries[i];
		CHECK(entry.location == to_string(i));
		CHECK(entry.record_count == int64_t(i + 1));
		CHECK(entry.tracking.status == static_cast<IcebergTrackingStatus>(i % 5));
		CHECK_FALSE(entry.tracking.snapshot_id);
		CHECK_FALSE(entry.tracking.first_row_id);
		CHECK_FALSE(entry.spec_id);
		CHECK_FALSE(entry.content_stats);
	}
	CHECK_THROWS_WITH(test.Root(), Catch::Contains("tracking identity"));
}

TEST_CASE("Parquet root entries distinguish direct data and Parquet and carried-forward Avro manifests",
          "[iceberg_parquet_manifest]") {
	ManifestTest test;
	// Java Mumbling fixtures encode deleted {0, 34, 255} and replaced {5, 522}.
	// Position 77 was already non-live before this snapshot.
	string select =
	    R"(SELECT kind, path, fmt, 50::BIGINT AS bytes, (CASE WHEN kind = 0 THEN 1 ELSE 523 END)::BIGINT AS rows,
	    {'status': 4, 'snap': 77::BIGINT, 'seq': 8::BIGINT, 'file_seq': 7::BIGINT,
	     'first_id': CASE WHEN kind <> 4 THEN 0::BIGINT END,
	     'modified': 99::BIGINT, 'deleted': CASE WHEN kind = 3 THEN '\x01\x03\x00\x00\x01\x00\x00\x00\x03\x00\x22\xff'::BLOB END,
	     'replaced': CASE WHEN kind = 3 THEN '\x01\x02\x00\x00\x03\x00\x01\x00\x00\xa0\x05\x0a'::BLOB
	                      WHEN kind = 4 THEN '\x01\x00\x00\x00\x00\x00'::BLOB END} AS track,
	    CASE WHEN kind <> 0 THEN {'version': version, 'dv': '\x01\x06\x00\x00\x03\x00\x08\x00\x00\x05\x00\x01\x00\x05\x22\x4d\xff\x0a'::BLOB,
	        'added': 1, 'existing': 516, 'modified': 0, 'deleted': 4, 'replaced': 2,
	        'added_rows': 91::BIGINT, 'existing_rows': 0::BIGINT, 'modified_rows': 0::BIGINT,
	        'deleted_rows': 0::BIGINT, 'replaced_rows': 0::BIGINT, 'min_seq': 3::BIGINT} END AS info,
	    CASE WHEN fmt = 'parquet' THEN
	        '[{"p":"columns.parquet","ids":[2,7],"fmt":"parquet","bytes":19,"key":"K"}]'
	        ::STRUCT(p VARCHAR, ids INTEGER[], fmt VARCHAR, bytes BIGINT, key BLOB)[] END AS cols,
	    CASE WHEN kind = 0 THEN {'p':'vectors.puffin', 'off':10::BIGINT, 'len':22::BIGINT,
	        'card':1::BIGINT, 'key':'\x00\x20'::BLOB} END AS dv
	    FROM (VALUES (0,'data.parquet','parquet',NULL), (3,'leaf.parquet','parquet',4),
	                 (3,'data.avro','avro',0), (4,'deletes.avro','avro',0)) t(kind,path,fmt,version))";
	string ids = R"(kind:134, path:100, fmt:101, bytes:104, rows:103,
	    track:{__duckdb_field_id:147, status:0, snap:1, seq:3, file_seq:4, first_id:142, modified:5, deleted:6, replaced:7},
	    info:{__duckdb_field_id:150, version:521, dv:522, added:504, existing:505, modified:525, deleted:506,
	          replaced:523, added_rows:512, existing_rows:513, modified_rows:526, deleted_rows:514, replaced_rows:524, min_seq:516},
	    cols:{__duckdb_field_id:158, element:{__duckdb_field_id:159, p:160, ids:{__duckdb_field_id:161, element:162},
	          fmt:163, bytes:164, key:165}},
	    dv:{__duckdb_field_id:148, p:155, off:144, len:145, card:156, key:149})";
	string expected_error;
	SECTION("A Parquet leaf cannot be a delete manifest") {
		select = StringUtil::Replace(select, "(4,'deletes.avro','avro',0)", "(4,'deletes.parquet','parquet',4)");
		expected_error = "Invalid manifest reference";
	}
	SECTION("The manifest entry counts must add up") {
		select = StringUtil::Replace(select, "'added': 1", "'added': 2");
		expected_error = "file counts do not sum to record_count";
	}
	SECTION("An encoded position must be below record_count") {
		select = StringUtil::Replace(select, R"(\xa0\x05\x0a)", R"(\xa0\x05\x0b)");
		expected_error = "record_count 523";
	}
	SECTION("Deleted and replaced entries are disjoint") {
		select = StringUtil::Replace(select, R"(\xa0\x05\x0a)", R"(\xa0\x22\x0a)");
		expected_error = "deleted_positions and replaced_positions overlap";
	}
	SECTION("Snapshot changes are included in the cumulative manifest DV") {
		select = StringUtil::Replace(select, R"(\xa0\x05\x0a)", R"(\xa0\x05\x09)");
		expected_error = "must be present in manifest_info.dv";
	}
	SECTION("An empty blob is not a serialized empty bitmap") {
		select = StringUtil::Replace(select, R"('\x01\x00\x00\x00\x00\x00'::BLOB)", "''::BLOB");
		expected_error = "Truncated Mumbling bitmap";
	}
	SECTION("All supported reference types decode") {
	}
	test.Write(select, ids);
	if (!expected_error.empty()) {
		CHECK_THROWS_WITH(test.Root(), Catch::Contains(expected_error));
		return;
	}
	auto root = test.Root();
	REQUIRE(root.entries.size() == 4);
	CHECK(root.schema_id == 17);
	auto &data = std::get<IcebergTrackedDataFile>(root.entries[0]);
	CHECK(data.tracking.first_row_id == 0);
	CHECK(data.tracking.modified_snapshot_id == 99);
	REQUIRE(data.deletion_vector);
	CHECK(data.deletion_vector->location == "vectors.puffin");
	CHECK(data.deletion_vector->offset == 10);
	CHECK(data.deletion_vector->size_in_bytes == 22);
	CHECK(data.deletion_vector->cardinality == 1);
	CHECK(data.deletion_vector->key_metadata == vector<data_t> {0, 32});
	REQUIRE(data.column_files);
	REQUIRE(data.column_files->size() == 1);
	CHECK(data.column_files->front().field_ids == vector<int32_t> {2, 7});
	CHECK(data.column_files->front().key_metadata == vector<data_t> {'K'});
	auto &leaf = std::get<IcebergDataManifestRef>(root.entries[1]);
	REQUIRE(leaf.GetManifestFormatVersion() == 4);
	auto &target = std::get<IcebergLeafManifestRef>(leaf.target);
	CHECK_FALSE(target.manifest);
	REQUIRE(target.column_files);
	CHECK(target.column_files->front().location == "columns.parquet");
	REQUIRE(leaf.tracking.deleted_positions);
	CHECK(*leaf.tracking.deleted_positions == roaring::Roaring {0, 34, 255});
	REQUIRE(leaf.tracking.replaced_positions);
	CHECK(*leaf.tracking.replaced_positions == roaring::Roaring {5, 522});
	REQUIRE(leaf.manifest_info.dv);
	CHECK(*leaf.manifest_info.dv == roaring::Roaring {0, 5, 34, 77, 255, 522});
	CHECK(leaf.manifest_info.added_rows_count == 91);
	CHECK(leaf.manifest_info.min_sequence_number == 3);
	auto &avro = std::get<IcebergDataManifestRef>(root.entries[2]);
	CHECK(avro.GetManifestFormatVersion() == 0);
	CHECK_FALSE(std::get<shared_ptr<const IcebergAvroDataManifest>>(avro.target));
	auto &deletes = std::get<IcebergDeleteManifestRef>(root.entries[3]);
	CHECK(deletes.location == "deletes.avro");
	CHECK_FALSE(deletes.tracking.deleted_positions);
	REQUIRE(deletes.tracking.replaced_positions);
	CHECK(deletes.tracking.replaced_positions->isEmpty());
	CHECK_FALSE(deletes.tracking.first_row_id);
	CHECK_FALSE(deletes.target);
	CHECK_THROWS_WITH(test.Leaf(), Catch::Contains("leaf manifest requires DATA"));
}

TEST_CASE("Parquet tracked files decode partition and metric field IDs and preserve typed bounds",
          "[iceberg_parquet_manifest]") {
	ManifestTest test;
	REQUIRE_FALSE(test.connection.Query("SET binary_as_string = true")->HasError());
	test.Write("SELECT " + LEAF_COLUMNS + R"(,
	    i::INTEGER AS spec, {'p_b': CASE WHEN i = 1 THEN DATE '2020-01-02' END, 'p_a': 42} AS p,
	    {'renamed': {'hi': 12.34::DECIMAL(8,2), 'lo': 1.23::DECIMAL(8,2), 'n': 8::BIGINT},
	     'row_ids': {'minimum': 19::BIGINT}, 'seqs': {'maximum': 77::BIGINT},
	     'g': {'west': {'north': 2.0::DOUBLE, 'east': 1.0::DOUBLE}}} AS stats,
	    false AS tight, '\x00\xff'::BLOB AS key, '[0,40]'::BIGINT[] AS offsets, 9 AS sort_id
	    FROM range(2) r(i) ORDER BY i)",
	           LEAF_IDS + R"(, spec:141, p:{__duckdb_field_id:102, p_a:1000, p_b:1001},
	    stats:{__duckdb_field_id:146, renamed:{__duckdb_field_id:10400, hi:10402, lo:10401, n:10403},
	           row_ids:{__duckdb_field_id:9200, minimum:9201}, seqs:{__duckdb_field_id:9000, maximum:9002},
	           g:{__duckdb_field_id:10600, west:{__duckdb_field_id:10601, north:10611, east:10610}}},
	    tight:151, key:131, offsets:{__duckdb_field_id:132, element:133}, sort_id:140)");
	auto leaf = test.Leaf();
	REQUIRE(leaf.entries.size() == 2);
	auto &entry = leaf.entries[0];
	CHECK(entry.spec_id == 0);
	CHECK(leaf.entries[1].spec_id == 1);
	REQUIRE(entry.partition);
	REQUIRE(entry.partition->size() == 2);
	CHECK(entry.partition->front().field_id == 1001);
	CHECK(entry.partition->front().value.IsNull());
	CHECK(leaf.entries[1].partition->front().value.ToString() == "2020-01-02");
	CHECK(entry.partition->back().field_id == 1000);
	CHECK(entry.partition->back().value == Value::INTEGER(42));
	REQUIRE(entry.content_stats);
	auto &stats = *entry.content_stats;
	CHECK(stats.at(2).lower_bound.type() == LogicalType::DECIMAL(8, 2));
	CHECK(stats.at(2).lower_bound.ToString() == "1.23");
	CHECK(stats.at(2).upper_bound.ToString() == "12.34");
	CHECK(stats.at(2).value_count == 8);
	CHECK_FALSE(stats.at(2).null_value_count);
	CHECK(stats.at(2147483540).lower_bound == Value::BIGINT(19));
	CHECK(stats.at(2147483539).upper_bound == Value::BIGINT(77));
	CHECK(stats.at(3).lower_bound == Value::STRUCT({{"x", Value::DOUBLE(1)}, {"y", Value::DOUBLE(2)}}));
	CHECK(entry.tight_stats == false);
	CHECK(entry.key_metadata == vector<data_t> {0, 255});
	CHECK(entry.split_offsets == vector<int64_t> {0, 40});
	CHECK(entry.sort_order_id == 9);
}

TEST_CASE("Parquet manifests validate their headers and required field IDs even with zero rows",
          "[iceberg_parquet_manifest]") {
	ManifestTest test;
	string select = "SELECT " + LEAF_COLUMNS + " FROM range(0) r(i)";
	SECTION("An empty root has a schema and format version") {
		test.Write(select, LEAF_IDS);
		auto root = test.Root();
		CHECK(root.schema_id == 17);
		CHECK(root.format_version == 4);
		CHECK(root.entries.empty());
	}
	SECTION("Missing schema-id") {
		test.Write(select, LEAF_IDS, "'format-version':'4'");
		CHECK_THROWS_WITH(test.Leaf(), Catch::Contains("requires schema-id and format-version"));
	}
	SECTION("Non-integral schema-id") {
		test.Write(select, LEAF_IDS, "'format-version':'4', 'schema-id':'7.1'");
		CHECK_THROWS_WITH(test.Leaf(), Catch::Contains("Invalid 'schema-id'"));
	}
	SECTION("Unsupported format-version") {
		test.Write(select, LEAF_IDS, "'format-version':'5', 'schema-id':'0'");
		CHECK_THROWS_WITH(test.Leaf(), Catch::Contains("Unsupported Parquet manifest format-version 5"));
	}
	SECTION("Wrong tracking.status field ID") {
		test.Write(select, StringUtil::Replace(LEAF_IDS, "s:0", "s:44"));
		CHECK_THROWS_WITH(test.Leaf(), Catch::Contains("field ID 0"));
	}
	SECTION("Wrong record_count type") {
		test.Write(StringUtil::Replace(select, "(i + 1)::BIGINT", "i::VARCHAR"), LEAF_IDS);
		CHECK_THROWS_WITH(test.Leaf(), Catch::Contains("field 103 requires BIGINT"));
	}
}
