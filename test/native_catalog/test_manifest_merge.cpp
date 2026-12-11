#include "catch.hpp"
#include "duckdb.hpp"
// Catch includes Windows headers, whose DELETE macro conflicts with Iceberg's enums.
#include "duckdb/common/windows_undefs.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "catalog/rest/api/iceberg_manifest_merge.hpp"
#include "catalog/rest/api/iceberg_table_update.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/snapshot/iceberg_snapshot_writer.hpp"

using namespace duckdb;

namespace {

unique_ptr<QueryResult> Query(Connection &connection, const string &sql) {
	auto result = connection.Query(sql);
	if (result->HasError()) {
		FAIL(result->GetError());
	}
	result->Collection();
	return result;
}

struct AvroScanStats {
	int64_t calls = 0;
	int64_t parses = 0;
};

struct ManifestMergeTest {
	ManifestMergeTest()
	    : root(FileSystem::CreateLocal()->JoinPath(FileSystem::GetWorkingDirectory(), "duckdb_unittest_tempdir",
	                                               "manifest-merge-api-" + UUID::ToString(UUID::GenerateRandomUUID()))),
	      database(nullptr), connection(database) {
		Query(connection, "CALL iceberg_test_catalog_init('" + root + "')");
		Query(connection, "ATTACH '' AS lake (TYPE ICEBERG, URI 'http://iceberg-mock.invalid', "
		                  "AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none', STAGE_CREATE_TABLES true)");
		Query(connection, "CREATE SCHEMA lake.default");
		Query(connection, "SET iceberg_enable_manifest_cache=false");
		Query(connection, "CALL enable_logging('Iceberg', storage='memory')");
	}

	~ManifestMergeTest() {
		connection.Query("ROLLBACK");
		FileSystem::CreateLocal()->RemoveDirectory(root);
	}

	IcebergTable &LookupTable(const string &name) {
		EntryLookupInfo lookup(CatalogType::TABLE_ENTRY,
		                       QualifiedName(Identifier("lake"), Identifier("default"), Identifier(name)));
		return duckdb::Catalog::GetEntry(*connection.context, lookup).Cast<IcebergTableSchemaVersion>().table_info;
	}

	vector<IcebergManifestListEntry> LoadManifestList(const IcebergTable &table) {
		auto &metadata = table.GetMetadata();
		auto snapshot = metadata.GetLatestSnapshot();
		REQUIRE(snapshot);
		IcebergSnapshotScanInfo snapshot_info;
		snapshot_info.snapshot = snapshot;
		snapshot_info.schema_id = metadata.GetCurrentSchemaId();
		IcebergOptions options;
		auto list =
		    IcebergManifestList::Load(metadata.GetLocation(), metadata, snapshot_info, *connection.context, options);
		return list->TakeManifestListEntries();
	}

	AvroScanStats ReadAvroScanStats() {
		auto result = Query(connection, "SELECT message FROM duckdb_logs() WHERE type='Iceberg' "
		                                "AND message LIKE 'Iceberg metadata phase=manifest_parse scope=avro_scan%'");
		AvroScanStats stats;
		auto &collection = result->Collection();
		for (idx_t row = 0; row < collection.Count(); row++) {
			stats.calls++;
			auto message = collection.GetValue(0, row).GetValue<string>();
			const string prefix = "manifest_parses=";
			auto pos = message.find(prefix);
			REQUIRE(pos != string::npos);
			pos += prefix.size();
			auto end = message.find(' ', pos);
			stats.parses += std::stoll(message.substr(pos, end == string::npos ? string::npos : end - pos));
		}
		return stats;
	}

	std::pair<vector<IcebergManifestListEntry>, AvroScanStats>
	RunMergeResult(IcebergTable &table, vector<IcebergManifestListEntry> input,
	               const IcebergManifestMergeConfig &config) {
		IcebergCommitState commit_state(table, *connection.context);
		auto schema_id = table.GetMetadata().GetCurrentSchemaId();
		auto writer = commit_state.CreateSnapshotWriter(schema_id, IcebergSnapshotOperationType::APPEND);
		Query(connection, "CALL truncate_duckdb_logs()");
		auto merged = IcebergManifestMerge::MergeManifests(std::move(input), IcebergManifestContentType::DATA, config,
		                                                   writer, commit_state, schema_id);
		return {std::move(merged), ReadAvroScanStats()};
	}

	static IcebergManifestListEntry WithLength(const IcebergManifestListEntry &entry, int64_t length) {
		auto file = entry.GetFile();
		file.manifest_length = length;
		return IcebergManifestListEntry(std::move(file));
	}

	string root;
	DuckDB database;
	Connection connection;
};

} // namespace

TEST_CASE("Manifest bin packing resists int64 overflow", "[iceberg_manifest_merge]") {
	const int64_t max_i64 = NumericLimits<int64_t>::Maximum();
	auto bins = IcebergManifestMerge::BinPackManifests({max_i64, max_i64}, max_i64);
	REQUIRE(bins.size() == 2);
	REQUIRE(bins[0] == vector<idx_t> {0});
	REQUIRE(bins[1] == vector<idx_t> {1});

	auto half_plus_bins = IcebergManifestMerge::BinPackManifests({max_i64 / 2 + 100, max_i64 / 2 + 100}, max_i64);
	REQUIRE(half_plus_bins.size() == 2);
}

TEST_CASE("Single-schema fast path falls back when a manifest header carries a mismatched schema_id",
          "[iceberg_manifest_merge]") {
	ManifestMergeTest test;
	Query(test.connection, "CREATE TABLE lake.default.t_evolved (id INTEGER) "
	                       "WITH ('commit.manifest-merge.enabled' = false)");
	Query(test.connection, "INSERT INTO lake.default.t_evolved VALUES (1)");
	Query(test.connection, "ALTER TABLE lake.default.t_evolved ADD COLUMN extra INTEGER");
	Query(test.connection, "INSERT INTO lake.default.t_evolved VALUES (2, 20)");

	Query(test.connection, "CREATE TABLE lake.default.t_single (id INTEGER) "
	                       "WITH ('commit.manifest-merge.enabled' = false)");
	Query(test.connection, "INSERT INTO lake.default.t_single VALUES (10)");

	Query(test.connection, "BEGIN");
	auto &evolved = test.LookupTable("t_evolved");
	auto evolved_manifests = test.LoadManifestList(evolved);
	REQUIRE(evolved_manifests.size() == 2);
	auto &single = test.LookupTable("t_single");
	auto single_manifests = test.LoadManifestList(single);
	REQUIRE(single_manifests.size() == 1);

	// Pick the schema_id=1 manifest (higher sequence_number) and schema_id=0 manifest (lower sequence_number).
	const bool idx0_is_newer =
	    evolved_manifests[0].GetFile().sequence_number > evolved_manifests[1].GetFile().sequence_number;
	const auto &schema1_manifest = evolved_manifests[idx0_is_newer ? 0 : 1];
	const auto &schema0_manifest = evolved_manifests[idx0_is_newer ? 1 : 0];

	// Feed schema_id=1 manifest at the tail alongside two schema_id=0 manifests into a table whose metadata
	// only registers schema_id=0 (simulating historical schema removal via remove-schemas).
	// pack_end with target=2500 pairs the tail {schema0_a, schema1} while leaving {schema0_b} alone;
	// after reading {schema0_a, schema1}, the schema_id mismatch must trigger fallback to the multi-schema path,
	// reusing already-loaded entries (3 parses total across 2 scans, no re-reads), keeping schema1 untouched,
	// and merging the two compatible schema_id=0 manifests.
	const string mismatched_path = schema1_manifest.GetFile().manifest_path;
	vector<IcebergManifestListEntry> input;
	input.push_back(ManifestMergeTest::WithLength(single_manifests[0], 1000));
	input.push_back(ManifestMergeTest::WithLength(schema0_manifest, 1000));
	input.push_back(ManifestMergeTest::WithLength(schema1_manifest, 1000));

	auto [merged, stats] = test.RunMergeResult(single, std::move(input), IcebergManifestMergeConfig {true, 2, 2500});
	REQUIRE(merged.size() == 2);
	REQUIRE(stats.calls == 2);
	REQUIRE(stats.parses == 3);

	bool preserved_mismatched = false;
	for (const auto &entry : merged) {
		if (entry.GetFile().manifest_path == mismatched_path) {
			preserved_mismatched = true;
		}
	}
	REQUIRE(preserved_mismatched);
	Query(test.connection, "ROLLBACK");
}
