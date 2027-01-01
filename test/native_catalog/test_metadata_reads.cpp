#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "storage/metadata/iceberg_table_metadata_io.hpp"
#include "storage/iceberg_file_utils.hpp"
#include "catch.hpp"
#include "duckdb.hpp"
#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "duckdb/common/exception/http_exception.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "http/httpfs_client.hpp"
#include "storage/metadata/parquet/parquet_manifest_reader.hpp"

#include <type_traits>

using namespace duckdb;

namespace {

using RootEntry = decltype(IcebergRootManifest::entries)::value_type;
static_assert(std::is_constructible_v<RootEntry, IcebergTrackedDataFile> &&
                  std::is_constructible_v<RootEntry, IcebergDataManifestRef> &&
                  std::is_constructible_v<RootEntry, IcebergDeleteManifestRef>,
              "A root manifest can mix data files, data manifests and delete manifests");
static_assert(std::is_same_v<decltype(IcebergLeafManifest::entries)::value_type, IcebergTrackedDataFile>,
              "A leaf manifest can only contain data files");
static_assert(!std::is_assignable_v<decltype(IcebergDeleteManifestRef::target) &, IcebergLeafManifestRef>,
              "A Parquet leaf cannot be the target of a delete manifest reference");

static constexpr const char *ORIGIN = "http://iceberg-metadata.invalid";

struct MetadataRequest {
	RequestType type;
	string path;
	HTTPHeaders headers;
	string bearer_token;
};

struct MetadataHTTPState {
	unordered_map<string, string> files;
	vector<MetadataRequest> requests;

	idx_t Count(RequestType type) const {
		idx_t count = 0;
		for (auto &request : requests) {
			count += request.type == type;
		}
		return count;
	}
};

// Only replace the transport: HTTPFS still opens, downloads and caches the files.
class MetadataHTTPClient : public HTTPClient {
public:
	MetadataHTTPClient(const string &origin, shared_ptr<MetadataHTTPState> state_p)
	    : HTTPClient(origin), state(std::move(state_p)) {
	}

	void Initialize(HTTPParams &) override {
	}

	unique_ptr<HTTPResponse> Get(GetRequestInfo &info) override {
		auto response = Respond(info);
		// Deliver the body in chunks through core, which buffers it when no content callback consumes it.
		auto body = std::move(response->body);
		response->body.clear();
		if (info.OnResponseHeaders(std::move(response))) {
			for (idx_t offset = 0; offset < body.size(); offset += 1023) {
				auto length = MinValue<idx_t>(1023, body.size() - offset);
				if (!info.OnResponseContent(const_data_ptr_cast(body.data() + offset), length)) {
					break;
				}
			}
		}
		return info.FinalizeResponse();
	}

	unique_ptr<HTTPResponse> Head(HeadRequestInfo &info) override {
		return Respond(info);
	}

	unique_ptr<HTTPResponse> Post(PostRequestInfo &) override {
		throw InternalException("Unexpected metadata POST");
	}
	unique_ptr<HTTPResponse> Put(PutRequestInfo &) override {
		throw InternalException("Unexpected metadata PUT");
	}
	unique_ptr<HTTPResponse> Delete(DeleteRequestInfo &) override {
		throw InternalException("Unexpected metadata DELETE");
	}
	unique_ptr<HTTPResponse> Options(OptionsRequestInfo &) override {
		throw InternalException("Unexpected metadata OPTIONS");
	}

private:
	unique_ptr<HTTPResponse> Respond(BaseRequest &info) {
		REQUIRE(info.proto_host_port == ORIGIN);
		state->requests.push_back({info.type, info.path, info.headers, info.params.Cast<HTTPFSParams>().bearer_token});
		auto entry = state->files.find(info.path);
		auto status = entry == state->files.end() ? HTTPStatusCode::NotFound_404 : HTTPStatusCode::OK_200;
		auto response = make_uniq<HTTPResponse>(status);
		response->url = info.url;
		response->body = entry == state->files.end() ? "missing metadata" : entry->second;
		response->headers.InsertIfAbsent("ETag", "\"metadata\"");
		response->headers.InsertIfAbsent("Last-Modified", "Sun, 15 Nov 2026 00:00:00 GMT");
		if (status == HTTPStatusCode::OK_200 && info.headers.HasHeader("Range")) {
			auto range = info.headers.GetHeaderValue("Range");
			REQUIRE(StringUtil::StartsWith(range, "bytes="));
			auto separator = range.find('-');
			REQUIRE(separator != string::npos);
			auto start = std::stoull(range.substr(6, separator - 6));
			auto end = std::stoull(range.substr(separator + 1));
			REQUIRE(start <= end);
			REQUIRE(end < response->body.size());
			response->status = HTTPStatusCode::PartialContent_206;
			response->headers.InsertIfAbsent(
			    "Content-Range", StringUtil::Format("bytes %llu-%llu/%llu", start, end, response->body.size()));
			response->body = response->body.substr(start, end - start + 1);
		}
		response->headers.InsertIfAbsent("Content-Length", to_string(response->body.size()));
		response->reason = HTTPUtil::GetStatusMessage(response->status);
		return response;
	}

	shared_ptr<MetadataHTTPState> state;
};

class MetadataHTTPUtil : public HTTPFSUtil {
public:
	explicit MetadataHTTPUtil(shared_ptr<MetadataHTTPState> state_p) : state(std::move(state_p)) {
	}

	unique_ptr<HTTPClient> InitializeClient(HTTPParams &params, const string &origin) override {
		auto client = make_uniq<MetadataHTTPClient>(origin, state);
		client->Initialize(params);
		return client;
	}

private:
	shared_ptr<MetadataHTTPState> state;
};

struct MetadataReadTest {
	MetadataReadTest() : state(make_shared_ptr<MetadataHTTPState>()), database(nullptr) {
		REQUIRE(database.ExtensionIsLoaded("httpfs"));
		DBConfig::GetConfig(*database.instance).SetHTTPUtil(make_shared_ptr<MetadataHTTPUtil>(state));
		Query("SET GLOBAL threads = 1");
		Query("SET GLOBAL http_retries = 0");
		Query("SET GLOBAL enable_http_metadata_cache = false");
	}

	void Query(const string &sql) {
		Connection connection(database);
		auto result = connection.Query(sql);
		if (result->HasError()) {
			FAIL(result->GetError());
		}
	}

	string ReadText(const OpenFileInfo &file) {
		Connection connection(database);
		connection.BeginTransaction();
		auto result = IcebergFileUtils::FileToString(file, FileSystem::GetFileSystem(*connection.context));
		connection.Commit();
		return result;
	}

	rest_api_objects::TableMetadata ReadMetadata(const OpenFileInfo &file, const string &codec = "") {
		// Each read gets a new connection and HTTPFS query state. Only the database's external cache survives.
		Connection connection(database);
		connection.BeginTransaction();
		auto result = IcebergTableMetadataIO::Parse(file, FileSystem::GetFileSystem(*connection.context), codec,
		                                            connection.context->GetContext());
		connection.Commit();
		return result;
	}

	string Fixture(const string &path) {
		auto &fs = FileSystem::GetLocal(*database.instance);
		return IcebergFileUtils::FileToString(
		    fs.JoinPath(FileSystem::GetWorkingDirectory(), "data/persistent/iceberg", path), fs);
	}

	shared_ptr<MetadataHTTPState> state;
	DuckDB database;
};

} // namespace

TEST_CASE("A root can carry forward an Avro delete manifest in its original entry order", "[iceberg_metadata]") {
	const auto content = IcebergManifestContentType::DELETE;
	IcebergManifestEntry position_delete {};
	position_delete.status = IcebergManifestEntryStatusType::DELETED;
	position_delete.data_file.content = IcebergManifestEntryContentType::POSITION_DELETES;
	IcebergManifestEntry equality_delete {};
	equality_delete.status = IcebergManifestEntryStatusType::EXISTING;
	equality_delete.data_file.content = IcebergManifestEntryContentType::EQUALITY_DELETES;
	equality_delete.data_file.equality_ids = {7};
	IcebergManifestListEntry source {IcebergManifestFile("deletes.avro", 128, 42, IcebergManifest(1, content, 5)),
	                                 IcebergManifestMetadata(2, 1, 3, content),
	                                 {position_delete, equality_delete}};

	IcebergRootManifest root;
	root.entries.emplace_back(IcebergDeleteManifestRef {});
	auto &ref = std::get<IcebergDeleteManifestRef>(root.entries.back());
	ref.location = source.GetFile().manifest_path;
	CHECK(ref.GetManifestFormatVersion() == 0);
	CHECK_FALSE(ref.target);
	auto entries_owner = source.ShareManifestEntries();
	REQUIRE_THROWS_AS(IcebergAvroDataManifest(*source.manifest_metadata, entries_owner), InternalException);
	ref.target = make_shared_ptr<const IcebergAvroDeleteManifest>(*source.manifest_metadata, std::move(entries_owner));
	CHECK(ref.target->metadata.format_version == 3);
	REQUIRE(ref.target->entries.get() == &source.GetManifestEntries());

	source.ResetManifestEntries();
	const auto &entries = *ref.target->entries;
	REQUIRE(entries.size() == 2);
	CHECK(entries[0].status == IcebergManifestEntryStatusType::DELETED);
	CHECK(entries[1].data_file.content == IcebergManifestEntryContentType::EQUALITY_DELETES);
	REQUIRE(entries[1].data_file.equality_ids.size() == 1);
	CHECK(entries[1].data_file.equality_ids[0] == 7);
}

TEST_CASE("A data manifest reference identifies its encoding before loading the child", "[iceberg_metadata]") {
	IcebergDataManifestRef ref;
	SECTION("Carried-forward Avro data manifest") {
		using AvroTarget = shared_ptr<const IcebergAvroDataManifest>;
		CHECK(ref.GetManifestFormatVersion() == 0);
		CHECK_FALSE(std::get<AvroTarget>(ref.target));
		IcebergManifestEntry entry {};
		entry.data_file.content = IcebergManifestEntryContentType::DATA;
		auto entries = make_shared_ptr<vector<IcebergManifestEntry>>();
		entries->push_back(std::move(entry));
		ref.target = make_shared_ptr<const IcebergAvroDataManifest>(
		    IcebergManifestMetadata(2, 1, 1, IcebergManifestContentType::DATA), std::move(entries));
		CHECK(std::get<AvroTarget>(ref.target)->entries->front().data_file.content ==
		      IcebergManifestEntryContentType::DATA);
	}
	SECTION("Parquet leaf with column files") {
		auto &leaf = ref.target.emplace<IcebergLeafManifestRef>();
		leaf.column_files.emplace().emplace_back().location = "columns.parquet";
		CHECK(ref.GetManifestFormatVersion() == 4);
		CHECK_FALSE(leaf.manifest);
		leaf.manifest = make_shared_ptr<const IcebergLeafManifest>();
		CHECK(leaf.manifest->entries.empty());
		CHECK(leaf.column_files->front().location == "columns.parquet");
	}
}

TEST_CASE("Metadata downloads preserve shared open options and named credentials", "[iceberg_metadata]") {
	MetadataReadTest test;
	test.Query("CREATE SECRET metadata_token (TYPE HTTP, BEARER_TOKEN 'metadata-test-token', "
	           "SCOPE 'http://iceberg-metadata.invalid')");
	auto contents = test.Fixture("lineitem_iceberg/metadata/v2.metadata.json");
	test.state->files["/metadata.json"] = contents;
	OpenFileInfo file(string(ORIGIN) + "/metadata.json");
	file.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	file.extended_info->options["secret"] = Value("metadata_token");
	auto original = file.ToValue();
	auto shared_file = file;

	SECTION("The whole-file reader") {
		REQUIRE(test.ReadText(file) == contents);
	}
	SECTION("The metadata parser") {
		auto metadata = test.ReadMetadata(file);
		REQUIRE(metadata.current_snapshot_id);
		CHECK(*metadata.current_snapshot_id == 2354745328521181395);
	}
	CHECK(file.ToValue() == original);
	CHECK(shared_file.ToValue() == original);
	REQUIRE(test.state->requests.size() == 1);
	CHECK(test.state->requests[0].type == RequestType::GET_REQUEST);
	CHECK_FALSE(test.state->requests[0].headers.HasHeader("Range"));
	CHECK(test.state->requests[0].bearer_token == "metadata-test-token");
}

TEST_CASE("Parquet manifest footer and data reads use the supplied file options", "[iceberg_parquet_manifest]") {
	MetadataReadTest test;
	auto &fs = FileSystem::GetLocal(*test.database.instance);
	auto path = fs.JoinPath(FileSystem::GetWorkingDirectory(), UUID::ToString(UUID::GenerateRandomUUID()) + ".parquet");
	test.Query("COPY (SELECT 0 AS kind, {'s':1} AS tracking, 'data.parquet' AS path, 'parquet' AS fmt, "
	           "12::BIGINT AS bytes, 3::BIGINT AS rows) TO '" +
	           path +
	           "' (FORMAT PARQUET, FIELD_IDS {kind:134, tracking:{__duckdb_field_id:147,s:0}, "
	           "path:100, fmt:101, bytes:104, rows:103}, KV_METADATA {'schema-id':'0','format-version':'4'})");
	auto &bytes = test.state->files["/metadata/leaf.parquet"];
	bytes = IcebergFileUtils::FileToString(path, fs);
	fs.RemoveFile(path);
	test.Query("CREATE SECRET manifest_token (TYPE HTTP, BEARER_TOKEN 'table-token', "
	           "SCOPE 'http://iceberg-metadata.invalid')");
	test.Query("CREATE SECRET path_token (TYPE HTTP, BEARER_TOKEN 'path-token', "
	           "SCOPE 'http://iceberg-metadata.invalid/metadata/')");
	test.Query("SET GLOBAL enable_external_file_cache = false");

	Connection connection(test.database);
	connection.BeginTransaction();
	OpenFileInfo file(string(ORIGIN) + "/metadata/leaf.parquet");
	IcebergFileSecret("manifest_token").Apply(file);
	file.extended_info->options["file_size"] = Value::UBIGINT(bytes.size());
	file.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);
	auto original = file.ToValue();
	auto result = ParquetManifestReader::ReadLeaf(*connection.context, file);
	connection.Commit();
	REQUIRE(result.entries.size() == 1);
	CHECK(result.entries[0].location == "data.parquet");
	CHECK(file.ToValue() == original);
	REQUIRE(test.state->Count(RequestType::GET_REQUEST) > 0);
	for (auto &request : test.state->requests) {
		CHECK(request.bearer_token == "table-token");
	}
}

TEST_CASE("Metadata downloads respect explicit download choices and known file metadata", "[iceberg_metadata]") {
	MetadataReadTest test;
	test.state->files["/metadata.json"] = "metadata bytes";
	OpenFileInfo file(string(ORIGIN) + "/metadata.json");
	file.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	idx_t expected_heads = 0;
	bool expected_range = false;

	SECTION("The caller requests a full download") {
		file.extended_info->options["force_full_download"] = Value::BOOLEAN(true);
	}
	SECTION("The caller disables a full download") {
		file.extended_info->options["force_full_download"] = Value::BOOLEAN(false);
		expected_heads = 1;
		expected_range = true;
	}
	SECTION("The caller supplies the file size and validators") {
		file.extended_info->options["file_size"] = Value::UBIGINT(14);
		file.extended_info->options["etag"] = Value("\"metadata\"");
		file.extended_info->options["last_modified"] = Value::TIMESTAMP(timestamp_t(0));
		expected_range = true;
	}
	SECTION("The caller supplies only the file size") {
		file.extended_info->options["file_size"] = Value::UBIGINT(14);
		expected_heads = 1;
		expected_range = true;
	}
	auto original = file.ToValue();
	REQUIRE(test.ReadText(file) == "metadata bytes");
	CHECK(file.ToValue() == original);
	CHECK(test.state->Count(RequestType::HEAD_REQUEST) == expected_heads);
	CHECK(test.state->Count(RequestType::GET_REQUEST) == 1);
	CHECK(test.state->requests.back().headers.HasHeader("Range") == expected_range);
}

TEST_CASE("A single metadata GET preserves empty and multi-buffer binary contents", "[iceberg_metadata]") {
	MetadataReadTest test;
	for (idx_t size : {0, 1, 32767, 32768, 32769, 131079}) {
		INFO(size);
		string contents(size, '\0');
		for (idx_t i = 0; i < size; i++) {
			contents[i] = static_cast<char>(i % 251);
		}
		auto path = "/body-" + to_string(size);
		test.state->files[path] = contents;
		auto request_count = test.state->requests.size();
		REQUIRE(test.ReadText(string(ORIGIN) + path) == contents);
		REQUIRE(test.state->requests.size() == request_count + 1);
		CHECK(test.state->requests.back().type == RequestType::GET_REQUEST);
		CHECK_FALSE(test.state->requests.back().headers.HasHeader("Range"));
	}
}

TEST_CASE("Versioned metadata reuses the external file cache across connections", "[iceberg_metadata]") {
	MetadataReadTest test;
	string path = "/v2.metadata.json";
	string codec;
	string fixture = "lineitem_iceberg/metadata/v2.metadata.json";
	int64_t snapshot_id = 2354745328521181395;
	SECTION("Uncompressed metadata") {
	}
	SECTION("Gzip recognized by the metadata filename") {
		path = "/v2.gz.metadata.json";
		fixture = "lineitem_iceberg_gz/metadata/v2.gz.metadata.json";
		snapshot_id = 4468019210336628573;
	}
	SECTION("Gzip requested explicitly") {
		codec = "gzip";
		fixture = "lineitem_iceberg_gz/metadata/v2.gz.metadata.json";
		snapshot_id = 4468019210336628573;
	}
	test.state->files[path] = test.Fixture(fixture);
	OpenFileInfo file(string(ORIGIN) + path);
	for (idx_t i = 0; i < 2; i++) {
		auto metadata = test.ReadMetadata(file, codec);
		REQUIRE(metadata.current_snapshot_id);
		CHECK(*metadata.current_snapshot_id == snapshot_id);
		CHECK(test.state->Count(RequestType::GET_REQUEST) == 1);
		CHECK(test.state->Count(RequestType::HEAD_REQUEST) == 0);
	}
	CHECK_FALSE(file.extended_info);

	// A new metadata location must not reuse the previous version's bytes.
	test.state->files["/v1.metadata.json"] = test.Fixture("lineitem_iceberg/metadata/v1.metadata.json");
	auto previous = test.ReadMetadata(string(ORIGIN) + "/v1.metadata.json");
	REQUIRE(previous.current_snapshot_id);
	CHECK(*previous.current_snapshot_id == 7817332053627255703);
	CHECK(test.state->Count(RequestType::GET_REQUEST) == 2);
	CHECK(test.state->Count(RequestType::HEAD_REQUEST) == 0);
}

TEST_CASE("Metadata caching respects explicit validation and disabled caching", "[iceberg_metadata]") {
	MetadataReadTest test;
	test.state->files["/metadata.json"] = test.Fixture("lineitem_iceberg/metadata/v2.metadata.json");
	OpenFileInfo file(string(ORIGIN) + "/metadata.json");
	SECTION("The caller requires validation") {
		file.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
		file.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(true);
	}
	SECTION("The external file cache is disabled") {
		test.Query("SET GLOBAL enable_external_file_cache = false");
	}
	auto original = file.ToValue();
	for (idx_t i = 0; i < 2; i++) {
		auto metadata = test.ReadMetadata(file);
		REQUIRE(metadata.current_snapshot_id);
		CHECK(*metadata.current_snapshot_id == 2354745328521181395);
		CHECK(test.state->Count(RequestType::GET_REQUEST) == i + 1);
		CHECK(test.state->Count(RequestType::HEAD_REQUEST) == 0);
	}
	CHECK(file.ToValue() == original);
}

TEST_CASE("A failed metadata download is retried by the next read", "[iceberg_metadata]") {
	MetadataReadTest test;
	OpenFileInfo file(string(ORIGIN) + "/metadata.json");
	REQUIRE_THROWS_AS(test.ReadMetadata(file), HTTPException);
	CHECK(test.state->Count(RequestType::GET_REQUEST) == 1);
	test.state->files["/metadata.json"] = test.Fixture("lineitem_iceberg/metadata/v2.metadata.json");
	auto metadata = test.ReadMetadata(file);
	REQUIRE(metadata.current_snapshot_id);
	CHECK(*metadata.current_snapshot_id == 2354745328521181395);
	CHECK(test.state->Count(RequestType::GET_REQUEST) == 2);
	CHECK(test.state->Count(RequestType::HEAD_REQUEST) == 0);
}

TEST_CASE("Version hints remain fresh across reads", "[iceberg_metadata]") {
	MetadataReadTest test;
	for (auto version : {"1", "2"}) {
		test.state->files["/metadata/version-hint.text"] = version;
		Connection connection(test.database);
		connection.BeginTransaction();
		auto actual = IcebergTableMetadataIO::GetTableVersionFromHint(
		    string(ORIGIN) + "/metadata", FileSystem::GetFileSystem(*connection.context), "version-hint.text");
		connection.Commit();
		CHECK(actual == version);
	}
	CHECK(test.state->Count(RequestType::GET_REQUEST) == 2);
	CHECK(test.state->Count(RequestType::HEAD_REQUEST) == 0);
}

TEST_CASE("A manifest with an unknown content value fails with a clear error", "[iceberg_metadata]") {
	// A manifest can carry a 'content' value that is neither 'data' nor 'deletes'. The error must name that value,
	// not fail in the formatter because the content enum was passed to a '%s' placeholder.
	InsertionOrderPreservingMap<Value> metadata;
	metadata.insert("format-version", Value("2"));
	metadata.insert("schema-id", Value("0"));
	metadata.insert("partition-spec-id", Value("0"));
	metadata.insert("content", Value("bogus"));
	IcebergTableMetadata table_metadata {IcebergTableMetadataSchemas()};
	IcebergManifest descriptor(0, IcebergManifestContentType::DATA, 0);

	REQUIRE_THROWS_AS(
	    IcebergManifestMetadata::FromAvroMetadata(metadata, "manifest-0.avro", table_metadata, descriptor),
	    InvalidConfigurationException);
	REQUIRE_THROWS_WITH(
	    IcebergManifestMetadata::FromAvroMetadata(metadata, "manifest-0.avro", table_metadata, descriptor),
	    Catch::Contains("bogus"));
}
