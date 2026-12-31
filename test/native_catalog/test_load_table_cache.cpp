#define CATCH_CONFIG_RUNNER
#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/exception/http_exception.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/logging/log_type.hpp"
#include "catalog/rest/api/catalog_api.hpp"
#include "catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/iceberg_file_credentials.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/storage/authorization/sigv4.hpp"
#include "catalog/rest/storage/iceberg_authorization.hpp"
#include "catalog/rest/storage/iceberg_table_secret_provider.hpp"
#include "maintenance/orphan_scanner.hpp"

#include <condition_variable>
#include <filesystem>
#include <functional>
#include <initializer_list>
#include <new>
#include <thread>

#ifndef _WIN32
#include <utime.h>
#endif

using namespace duckdb;

namespace {

struct LoadTableCacheTest {
	LoadTableCacheTest()
	    : root(FileSystem::CreateLocal()->JoinPath(FileSystem::GetWorkingDirectory(), "duckdb_unittest_tempdir",
	                                               "load-table-api-" + UUID::ToString(UUID::GenerateRandomUUID()))),
	      database(nullptr), connection(database) {
		Query("CALL iceberg_test_catalog_init('" + root + "')");
		Query("ATTACH '' AS lake (TYPE ICEBERG, URI 'http://iceberg-mock.invalid', "
		      "AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none', STAGE_CREATE_TABLES true)");
		Query("CREATE SCHEMA lake.default");
		Query("CREATE TABLE lake.default.t AS SELECT 1 AS id");
		Query("SET VARIABLE original_response = (SELECT body::JSON FROM "
		      "iceberg_test_catalog_request('GET', '/v1/namespaces/default/tables/t', NULL))");
		Query("CALL enable_logging('HTTP', storage = 'memory')");
		Query("SET redact_http_logs = false");
		Query("BEGIN");
		Publish("old", "\"A\"");
	}

	~LoadTableCacheTest() {
		connection.Query("ROLLBACK");
		FileSystem::CreateLocal()->RemoveDirectory(root);
	}

	template <typename... ARGS>
	unique_ptr<QueryResult> Query(const string &sql, ARGS... args) {
		auto result = connection.Query(sql, args...);
		if (result->HasError()) {
			FAIL(result->GetError());
		}
		result->Collection();
		return result;
	}

	IcebergCatalog &Catalog() {
		return duckdb::Catalog::GetCatalog(*connection.context, Identifier("lake")).Cast<IcebergCatalog>();
	}

	LoadTableResultCache &Cache() {
		return Catalog().table_request_cache;
	}

	IcebergTable &Table() {
		EntryLookupInfo lookup(CatalogType::TABLE_ENTRY,
		                       QualifiedName(Identifier("lake"), Identifier("default"), Identifier("t")));
		return duckdb::Catalog::GetEntry(*connection.context, lookup).Cast<IcebergTableSchemaVersion>().table_info;
	}

	void Respond(const string &etag, int status = 200, const string &patch = "{}") {
		auto result = Query("SELECT status FROM iceberg_test_catalog_request('POST', '/__test/response', "
		                    "json_object('method', 'GET', 'path', '/v1/namespaces/default/tables/t', 'status', ?, "
		                    "'headers', json_object('ETag', ?), 'body', CASE WHEN ? = 304 THEN NULL ELSE "
		                    "json_merge_patch(getvariable('original_response'), ?::JSON) END)::VARCHAR)",
		                    status, Value(etag), status, Value(patch));
		REQUIRE(result->Collection().GetValue(0, 0).GetValue<int32_t>() == 204);
	}

	void Publish(const string &version, const string &etag) {
		Respond(etag, 200, "{\"config\":{\"test-version\":\"" + version + "\"}}");
		auto publication = Cache().BeginLoad(key);
		auto result =
		    IcebergLoadTableRequest({"default"}, "t", publication.get()).Execute(*connection.context, Catalog());
		REQUIRE_FALSE(result.error_);
		REQUIRE(publication->TryPublish(std::move(result.result_), std::move(result.etag)));
	}

	Value LastValidator() {
		auto result = Query("SELECT message FROM duckdb_logs() WHERE type = 'HTTP' "
		                    "ORDER BY timestamp DESC LIMIT 1");
		REQUIRE(result->Collection().Count() == 1);
		auto log = result->Collection().GetValue(0, 0).DefaultCastAs(HTTPLogType::GetLogType());
		auto &request = StructValue::GetChildren(log)[0];
		auto &fields = StructValue::GetChildren(request);
		REQUIRE(fields[0].ToString() == "GET");
		REQUIRE(fields[1].ToString() == "http://iceberg-mock.invalid/v1/namespaces/default/tables/t");
		for (auto &entry : MapValue::GetChildren(fields.back())) {
			auto &pair = StructValue::GetChildren(entry);
			if (pair[0].ToString() == "If-None-Match") {
				return pair[1];
			}
		}
		return Value();
	}

	string root;
	DuckDB database;
	Connection connection;
	const IcebergEntryId key {{"default"}, "t"};
};

struct TableProbeFault {
	std::function<void(ClientContext &)> raise;
	atomic<idx_t> probes {0};
	atomic<idx_t> listings {0};
};

// Keep catalog requests real, replacing only the selected table probe with a failure.
class TableProbeFaultAuthorization : public IcebergAuthorization {
public:
	TableProbeFaultAuthorization(unique_ptr<IcebergAuthorization> delegate_p, RequestType method_p,
	                             shared_ptr<TableProbeFault> fault_p)
	    : IcebergAuthorization(delegate_p->db, delegate_p->type), delegate(std::move(delegate_p)), method(method_p),
	      fault(std::move(fault_p)) {
	}

	unique_ptr<HTTPResponse> Request(RequestType request_type, ClientContext &context,
	                                 const IRCEndpointBuilder &endpoint, HTTPHeaders &headers,
	                                 const string &data) override {
		auto url = endpoint.GetURLEncoded();
		if (request_type == RequestType::GET_REQUEST && StringUtil::EndsWith(url, "/namespaces/default/tables")) {
			fault->listings++;
		}
		if (request_type == method && StringUtil::EndsWith(url, "/namespaces/default/tables/t")) {
			fault->probes++;
			fault->raise(context);
		}
		return delegate->Request(request_type, context, endpoint, headers, data);
	}

private:
	unique_ptr<IcebergAuthorization> delegate;
	RequestType method;
	shared_ptr<TableProbeFault> fault;
};

shared_ptr<TableProbeFault> InjectTableProbeFault(LoadTableCacheTest &test, RequestType method,
                                                  std::function<void(ClientContext &)> raise) {
	auto fault = make_shared_ptr<TableProbeFault>();
	fault->raise = std::move(raise);
	auto &catalog = test.Catalog();
	const string head_endpoint = "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}";
	if (method == RequestType::HEAD_REQUEST) {
		catalog.supported_urls.insert(head_endpoint);
	} else {
		catalog.supported_urls.erase(head_endpoint);
	}
	catalog.auth_handler = make_uniq<TableProbeFaultAuthorization>(std::move(catalog.auth_handler), method, fault);
	return fault;
}

constexpr char TABLE_NAME_QUERY[] = "SELECT table_name FROM duckdb_tables() "
                                    "WHERE database_name = 'lake' AND schema_name = 'default' AND table_name = 't'";

} // namespace

TEST_CASE("Table-name discovery falls back after a transport failure", "[iceberg_cache][iceberg_table_name_scan]") {
	for (auto method : {RequestType::GET_REQUEST, RequestType::HEAD_REQUEST}) {
		DYNAMIC_SECTION((method == RequestType::GET_REQUEST ? "GET" : "HEAD")) {
			LoadTableCacheTest test;
			auto fault = InjectTableProbeFault(
			    test, method, [](ClientContext &) { throw IOException("table probe connection closed"); });
			auto result = test.Query(TABLE_NAME_QUERY);
			REQUIRE((result->Collection().Count() == 1));
			CHECK((result->Collection().GetValue(0, 0).ToString() == "t"));
			CHECK((fault->probes.load() == 1));
			CHECK((fault->listings.load() == 1));
		}
	}
}

TEST_CASE("Table-name discovery propagates cancellation without listing", "[iceberg_cache][iceberg_table_name_scan]") {
	for (auto method : {RequestType::GET_REQUEST, RequestType::HEAD_REQUEST}) {
		DYNAMIC_SECTION((method == RequestType::GET_REQUEST ? "GET" : "HEAD")) {
			LoadTableCacheTest test;
			std::function<void(ClientContext &)> raise;
			SECTION("Interrupted transport failure") {
				raise = [](ClientContext &context) {
					context.Interrupt();
					throw IOException("table probe connection closed");
				};
			}
			SECTION("Interrupted HTTP failure") {
				raise = [](ClientContext &context) {
					context.Interrupt();
					throw HTTPException("table probe unavailable");
				};
			}
			SECTION("Interrupt exception") {
				raise = [](ClientContext &) {
					throw InterruptException();
				};
			}
			auto fault = InjectTableProbeFault(test, method, std::move(raise));
			auto result = test.connection.Query(TABLE_NAME_QUERY);
			REQUIRE(result->HasError());
			CHECK((result->GetErrorObject().Type() == ExceptionType::INTERRUPT));
			CHECK((fault->probes.load() == 1));
			CHECK((fault->listings.load() == 0));
		}
	}
}

TEST_CASE("Table-name discovery propagates serious errors without listing",
          "[iceberg_cache][iceberg_table_name_scan]") {
	for (auto method : {RequestType::GET_REQUEST, RequestType::HEAD_REQUEST}) {
		DYNAMIC_SECTION((method == RequestType::GET_REQUEST ? "GET" : "HEAD")) {
			LoadTableCacheTest test;
			std::function<void(ClientContext &)> raise;
			ExceptionType expected_type = ExceptionType::INVALID;
#ifndef DUCKDB_CRASH_ON_ASSERT
			SECTION("Internal error") {
				raise = [](ClientContext &) {
					throw InternalException("table probe failed");
				};
				expected_type = ExceptionType::INTERNAL;
			}
#endif
			SECTION("Out of memory") {
				raise = [](ClientContext &) {
					throw OutOfMemoryException("table probe failed");
				};
				expected_type = ExceptionType::OUT_OF_MEMORY;
			}
			SECTION("Fatal error") {
				raise = [](ClientContext &) {
					throw FatalException("table probe failed");
				};
				expected_type = ExceptionType::FATAL;
			}
			auto fault = InjectTableProbeFault(test, method, std::move(raise));
			auto result = test.connection.Query(TABLE_NAME_QUERY);
			REQUIRE(result->HasError());
			CHECK((result->GetErrorObject().Type() == expected_type));
			CHECK_THAT(result->GetError(), Catch::Matchers::Contains("table probe failed"));
			CHECK((fault->probes.load() == 1));
			CHECK((fault->listings.load() == 0));
		}
	}
}

TEST_CASE("Iceberg entry IDs preserve identifier boundaries", "[iceberg_cache][iceberg_table_key]") {
	auto dotted_table = IcebergEntryId({"sales"}, "eu.orders");
	auto dotted_namespace = IcebergEntryId({"sales.eu"}, "orders");
	CHECK(dotted_table != dotted_namespace);
	CHECK(dotted_table == IcebergEntryId({"sales"}, "eu.orders"));
	CHECK(IcebergEntryId({}, "sales.orders") != IcebergEntryId({"sales"}, "orders"));
	CHECK(IcebergEntryId({}, "orders") != IcebergEntryId({""}, "orders"));

	auto nested = IcebergEntryId({"sales", "eu"}, "orders");
	CHECK(nested != dotted_namespace);
	CHECK(nested != IcebergEntryId({"eu", "sales"}, "orders"));
	CHECK(nested != IcebergEntryId({"sales", "eu"}, "Orders"));
	CHECK(nested != IcebergEntryId({"Sales", "eu"}, "orders"));
	CHECK(IcebergEntryIdHash()(nested) == IcebergEntryIdHash()(IcebergEntryId({"sales", "eu"}, "orders")));
	auto separator = IcebergAttachOptions().namespace_separator;
	CHECK(nested != IcebergEntryId({"sales" + separator + "eu"}, "orders"));
	CHECK(IcebergEntryId({"sales.eu", "west.co"}, "orders") != IcebergEntryId({"sales.eu\".\"west.co"}, "orders"));
}

TEST_CASE("LoadTable publishes and evicts dotted identifiers independently", "[iceberg_cache][iceberg_table_key]") {
	LoadTableCacheTest test;
	auto &catalog = test.Catalog();
	auto &context = *test.connection.context;
	auto &cache = catalog.table_request_cache;
	catalog.attach_options.max_table_staleness_micros = 3600000000ULL;
	auto first = cache.BeginLoad(test.key)->cached_result;
	REQUIRE(first);
	auto wire = first->result.Copy();
	wire.metadata.table_uuid = UUID::ToString(UUID::GenerateRandomUUID());
	auto second = make_shared_ptr<const IcebergLoadTableResponse>(std::move(wire));

	auto sales = catalog.GetSchemas().MakeEntry(context, {"sales"});
	IcebergTable table(catalog, *sales, "eu.orders", first);
	auto table_id = table.GetEntryId();
	auto other_key = IcebergEntryId({"sales.eu"}, "orders");
	auto load = cache.BeginLoad(table_id);
	auto other_load = cache.BeginLoad(other_key);
	REQUIRE(load->TryPublish(first, "\"A\""));
	REQUIRE(other_load->TryPublish(second, "\"B\""));
	auto lookup = [&](const IcebergEntryId &key) {
		shared_ptr<const IcebergLoadTableResponse> response;
		cache.Get(context, key,
		          [&](shared_ptr<const IcebergLoadTableResponse> cached) { response = std::move(cached); });
		return response;
	};
	REQUIRE(lookup(table_id) == first);
	REQUIRE(lookup(other_key) == second);

	cache.EvictIfCurrent(table);
	CHECK_FALSE(lookup(table_id));
	CHECK(lookup(other_key) == second);
}

TEST_CASE("LoadTable revalidation retains its response when the cache is replaced", "[iceberg_cache]") {
	LoadTableCacheTest test;
	auto publication = test.Cache().BeginLoad(test.key);
	IcebergLoadTableRequest request({"default"}, "t", publication.get());
	string expected_etag = "\"B\"";

	SECTION("A newer load publishes first") {
		test.Publish("new", "\"B\"");
	}
	SECTION("The scheduling owner is destroyed before execution") {
		publication.reset();
		test.Publish("new", "\"B\"");
	}
	SECTION("Authoritative publication clears the validator") {
		auto replacement =
		    make_shared_ptr<rest_api_objects::LoadTableResult>(publication->cached_result->result.Copy());
		(*replacement->config)["test-version"] = "new";
		test.Cache().SetOrOverwrite(test.key, make_shared_ptr<const IcebergLoadTableResponse>(std::move(*replacement)));
		expected_etag.clear();
	}

	test.Respond("\"A\"", 304);
	test.Query("CALL truncate_duckdb_logs()");
	auto result = request.Execute(*test.connection.context, test.Catalog());
	REQUIRE(result.status_ == HTTPStatusCode::NotModified_304);
	REQUIRE(result.result_);
	REQUIRE(result.result_->result.config->at("test-version") == "old");
	REQUIRE(test.LastValidator().ToString() == "\"A\"");
	if (publication) {
		REQUIRE_FALSE(publication->TryPublish(std::move(result.result_), std::move(result.etag)));
	}
	auto current = test.Cache().BeginLoad(test.key);
	REQUIRE(current->cached_result);
	REQUIRE(current->cached_result->result.config->at("test-version") == "new");
	// SetOrOverwrite has no HTTP validator; a fetched replacement carries its own.
	REQUIRE(current->etag == expected_etag);
}

TEST_CASE("Superseded LoadTable revalidations cannot publish after a newer load is abandoned", "[iceberg_cache]") {
	LoadTableCacheTest test;
	auto first = test.Cache().BeginLoad(test.key);
	auto second = test.Cache().BeginLoad(test.key);
	test.Respond("\"A\"", 304);
	auto result =
	    IcebergLoadTableRequest({"default"}, "t", first.get()).Execute(*test.connection.context, test.Catalog());

	SECTION("The newer load is still pending") {
		REQUIRE_FALSE(first->TryPublish(result.result_, "\"stale\""));
		REQUIRE(second->TryPublish(result.result_, "\"B\""));
		auto current = test.Cache().BeginLoad(test.key);
		REQUIRE(current->etag == "\"B\"");
	}
	SECTION("The newer load is cancelled") {
		second.reset();
		REQUIRE_FALSE(first->TryPublish(result.result_, "\"stale\""));
		auto current = test.Cache().BeginLoad(test.key);
		REQUIRE(current->etag == "\"A\"");
		REQUIRE(current->TryPublish(result.result_, "\"B\""));
	}
}

TEST_CASE("An evicted LoadTable response stays alive for its request but cannot repopulate the cache",
          "[iceberg_cache]") {
	LoadTableCacheTest test;
	auto &table = test.Table();
	auto publication = test.Cache().BeginLoad(test.key);
	IcebergLoadTableRequest request({"default"}, "t", publication.get());
	test.Cache().EvictIfCurrent(table);

	test.Respond("\"A\"", 304);
	auto result = request.Execute(*test.connection.context, test.Catalog());
	REQUIRE(result.result_);
	REQUIRE(result.result_->result.config->at("test-version") == "old");
	REQUIRE_FALSE(publication->TryPublish(std::move(result.result_), std::move(result.etag)));
	auto current = test.Cache().BeginLoad(test.key);
	REQUIRE_FALSE(current->cached_result);
	REQUIRE(current->etag.empty());
}

TEST_CASE("LoadTable refresh revalidates metadata while credential refresh remains unconditional", "[iceberg_cache]") {
	LoadTableCacheTest test;
	auto &table = test.Table();
	test.Catalog().attach_options.access_mode = IRCAccessDelegationMode::VENDED_CREDENTIALS;
	test.Respond("\"A\"", 200, R"({"metadata":{"location":"s3://test/t"},
	    "config":{"s3.region":"us-east-1","s3.session-token":"EXPIRED_TOKEN","s3.session-token-expires-at-ms":"1"}})");
	table.RefreshFromCatalog(*test.connection.context);
	auto snapshot_id = table.GetMetadata().current_snapshot_id;
	auto parsed = table.GetMetadataOwner();
	test.Respond("\"B\"", 304);
	test.Query("CALL truncate_duckdb_logs()");
	table.RefreshFromCatalog(*test.connection.context);
	REQUIRE(table.GetMetadata().current_snapshot_id == snapshot_id);
	REQUIRE(table.GetMetadataOwner() == parsed);
	REQUIRE(test.LastValidator().ToString() == "\"A\"");
	{
		auto current = test.Cache().BeginLoad(test.key);
		REQUIRE(current->etag == "\"B\"");
	}
	auto prepared = table.GetVendedCredentials(*test.connection.context);
	REQUIRE(prepared.config);
	REQUIRE(prepared.config->provider == IcebergTableSecretProvider::Provider());
	REQUIRE(prepared.config->options.at("session_token").ToString() == "EXPIRED_TOKEN");
	REQUIRE(prepared.config->options.at("expires_at").ToString() == "1");

	test.Catalog().supported_urls.erase("GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials");
	test.Respond("\"B\"", 200, R"({"config":{"s3.region":"us-east-1","s3.access-key-id":"NEW_CONFIG_KEY"},
	    "storage-credentials":[{"prefix":"s3://test/","config":{"s3.access-key-id":"NEW_SCOPED_KEY"}}]})");
	test.Query("CALL truncate_duckdb_logs()");
	auto credentials = IRCAPI::GetTableCredentials(*test.connection.context, test.Catalog(), table.schema, table.name);
	REQUIRE_FALSE(credentials.error_);
	REQUIRE(credentials.result_.config);
	REQUIRE(credentials.result_.config->at("s3.access-key-id") == "NEW_CONFIG_KEY");
	REQUIRE(credentials.result_.storage_credentials.size() == 1);
	REQUIRE(credentials.result_.storage_credentials[0].config.at("s3.access-key-id") == "NEW_SCOPED_KEY");
	REQUIRE(test.LastValidator().IsNull());

	// Exercise the provider HTTPFS calls when the credential from the 304 expires.
	auto &refresh = *prepared.config;
	refresh.options["catalog_name"] = Value("lake");
	refresh.options["schema"] = Value("default");
	refresh.options["table"] = Value("t");
	test.Query("CALL truncate_duckdb_logs()");
	auto secret = IcebergTableSecretProvider::CreateSecret(*test.connection.context, refresh);
	auto &kv_secret = dynamic_cast<const KeyValueSecret &>(*secret);
	REQUIRE(kv_secret.TryGetValue("key_id").ToString() == "NEW_SCOPED_KEY");
	REQUIRE(kv_secret.TryGetValue("session_token").IsNull());
	REQUIRE(test.LastValidator().IsNull());

	test.Respond("\"B\"", 304);
	REQUIRE_THROWS_WITH(IRCAPI::GetTableCredentials(*test.connection.context, test.Catalog(), table.schema, table.name),
	                    Catch::Contains("HTTP 304 without a cached response"));
}

TEST_CASE("Parsed LoadTable generations survive replacement and rejected publication", "[iceberg_cache]") {
	LoadTableCacheTest test;
	auto &table = test.Table();
	auto first = test.Cache().BeginLoad(test.key);
	auto response = first->cached_result;
	auto parsed = response->GetMetadata(*test.connection.context, table);
	REQUIRE(parsed == table.GetMetadataOwner());
	auto snapshot = parsed->GetLatestSnapshot();
	REQUIRE(snapshot);

	test.Respond("\"rotated\"", 304);
	auto unchanged =
	    IcebergLoadTableRequest({"default"}, "t", first.get()).Execute(*test.connection.context, test.Catalog());
	REQUIRE(unchanged.result_ == response);
	REQUIRE(unchanged.result_->GetMetadata(*test.connection.context, table) == parsed);
	REQUIRE(first->TryPublish(unchanged.result_, unchanged.etag));
	first.reset();

	// A request owns A even if B publishes before its 304 completes.
	auto late = test.Cache().BeginLoad(test.key);
	IcebergLoadTableRequest request({"default"}, "t", late.get());
	SECTION("A new 200 uses the same ETag but different metadata") {
		test.Respond("\"rotated\"", 200, R"({"metadata":{"properties":{"owner-test":"new"}}})");
		table.RefreshFromCatalog(*test.connection.context);
		REQUIRE(table.GetMetadataOwner() != parsed);
		REQUIRE(table.GetMetadata().GetTableProperty("owner-test") == "new");
	}
	SECTION("Eviction releases the cache while an old reader stays active") {
		test.Cache().EvictIfCurrent(table);
		auto empty = test.Cache().BeginLoad(test.key);
		REQUIRE_FALSE(empty->cached_result);
	}
	test.Respond("\"late\"", 304);
	auto old = request.Execute(*test.connection.context, test.Catalog());
	REQUIRE(old.result_ == response);
	REQUIRE(old.result_->GetMetadata(*test.connection.context, table) == parsed);
	REQUIRE_FALSE(late->TryPublish(old.result_, old.etag));
	REQUIRE(parsed->GetLatestSnapshot().get() == snapshot.get());
	REQUIRE(parsed->GetTableProperty("owner-test").empty());
}

TEST_CASE("Staleness reads and table copies share metadata until a writer detaches", "[iceberg_cache]") {
	LoadTableCacheTest test;
	auto &table = test.Table();
	auto parsed = table.GetMetadataOwner();
	auto copy = table.Copy();
	auto &transaction = IcebergTransaction::Get(*test.connection.context, test.Catalog());
	auto transaction_copy = table.Copy(transaction);
	REQUIRE(copy.GetMetadataOwner() == parsed);
	REQUIRE(transaction_copy.GetMetadataOwner() == parsed);

	// The existing entry has no staleness expiry; republish it with a configured lifetime.
	test.Catalog().attach_options.max_table_staleness_micros = 3600000000ULL;
	auto publication = test.Cache().BeginLoad(test.key);
	REQUIRE(publication->TryPublish(publication->cached_result, publication->etag));
	auto reader = IcebergTable::CreatePlaceholder(test.Catalog(), table.schema, table.name);
	REQUIRE(
	    test.Cache().Get(*test.connection.context, test.key, [&](shared_ptr<const IcebergLoadTableResponse> response) {
		    reader->InitializeFromCatalogResponse(*test.connection.context, std::move(response));
	    }));
	REQUIRE(reader->GetMetadataOwner() == parsed);

	auto &writable = copy.GetMetadataMutable();
	writable.table_properties["owner-test"] = "private";
	REQUIRE(copy.GetMetadataOwner() != parsed);
	REQUIRE(reader->GetMetadata().GetTableProperty("owner-test").empty());
	REQUIRE(table.GetMetadata().GetTableProperty("owner-test").empty());
	REQUIRE(transaction_copy.GetMetadataOwner() == parsed);
	// A scan may retain the private version while a later statement writes again.
	auto scan_owner = copy.GetMetadataOwner();
	copy.GetMetadataMutable().table_properties["owner-test"] = "next";
	REQUIRE(scan_owner->GetTableProperty("owner-test") == "private");
	REQUIRE(copy.GetMetadata().GetTableProperty("owner-test") == "next");
	REQUIRE(scan_owner != copy.GetMetadataOwner());
}

TEST_CASE("Authoritative metadata fallback does not poison a parsed generation", "[iceberg_cache]") {
	LoadTableCacheTest test;
	auto &table = test.Table();
	test.Catalog().attach_options.use_metadata_location = true;
	auto wire = table.initialization_source->result.Copy();
	const auto path = test.root + "/authoritative.metadata.json";
	wire.metadata_location = path;
	auto response = make_shared_ptr<const IcebergLoadTableResponse>(std::move(wire));
	auto fallback = response->GetMetadata(*test.connection.context, table);
	auto authoritative = fallback->Copy();
	authoritative.table_properties["owner-test"] = "file";
	authoritative.WriteMetadata(*test.connection.context, path);
	auto from_file = response->GetMetadata(*test.connection.context, table);
	REQUIRE(from_file != fallback);
	REQUIRE(from_file->GetTableProperty("owner-test") == "file");
	REQUIRE(fallback->GetTableProperty("owner-test").empty());
	REQUIRE(response->GetMetadata(*test.connection.context, table) == from_file);
	// A different response generation with no authoritative location must use its embedded metadata.
	auto embedded_wire = table.initialization_source->result.Copy();
	embedded_wire.metadata_location.reset();
	auto embedded = make_shared_ptr<const IcebergLoadTableResponse>(std::move(embedded_wire));
	REQUIRE(embedded->GetMetadata(*test.connection.context, table) != from_file);
	REQUIRE(embedded->GetMetadata(*test.connection.context, table)->GetTableProperty("owner-test").empty());
}

TEST_CASE("An interrupted metadata reload preserves a committed snapshot expiration", "[iceberg_cache]") {
	LoadTableCacheTest test;
	test.Catalog().attach_options.use_metadata_location = true;
	test.Query("ROLLBACK");
	test.Query("SELECT status FROM iceberg_test_catalog_request('DELETE', '/__test/response', NULL)");
	test.Query("INSERT INTO lake.default.t VALUES (2)");
	test.Query("SET VARIABLE expired_list = (SELECT manifest_list FROM iceberg_snapshots(lake.default.t) "
	           "WHERE sequence_number = 1)");
	test.Query("BEGIN");
	test.Query(
	    "FROM iceberg_expire_snapshots('lake.default.t', older_than => TIMESTAMP '2999-01-01', retain_last => 1)");

	struct InterruptMetadataRead : public IcebergFileCredentialsCallback {
		string GetFileSecret(ClientContext &, const IcebergTable &) override {
			called = true;
			throw InterruptException();
		}
		bool called = false;
	};
	auto interrupt = make_shared_ptr<InterruptMetadataRead>();
	ExtensionCallback::Register(DBConfig::GetConfig(*test.connection.context), interrupt);
	auto commit = test.connection.Query("COMMIT");
	REQUIRE(interrupt->called);
	auto state = test.Query("SELECT json_array_length(body::JSON, '$.metadata.snapshots'), "
	                        "(SELECT count(*) FROM glob(getvariable('expired_list'))) "
	                        "FROM iceberg_test_catalog_request('GET', '/v1/namespaces/default/tables/t', NULL)");
	REQUIRE(state->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);
	REQUIRE(state->Collection().GetValue(1, 0).GetValue<int64_t>() == 1);
	REQUIRE_FALSE(commit->HasError());
}

TEST_CASE("Concurrent readers share one parsed payload and release superseded generations", "[iceberg_cache]") {
	LoadTableCacheTest test;
	auto &table = test.Table();
	auto response = make_shared_ptr<const IcebergLoadTableResponse>(table.initialization_source->result.Copy());
	test.Cache().SetOrOverwrite(test.key, response);
	weak_ptr<const IcebergLoadTableResponse> response_lifetime(response);
	Connection left(test.database);
	Connection right(test.database);
	shared_ptr<const IcebergTableMetadata> readers[2];
	std::exception_ptr errors[2];
	std::mutex gate;
	std::condition_variable ready;
	idx_t waiting = 0;
	bool start = false;
	auto read = [&](idx_t index, Connection &connection) {
		{
			std::unique_lock<std::mutex> guard(gate);
			waiting++;
			ready.notify_all();
			ready.wait(guard, [&] { return start; });
		}
		try {
			readers[index] = response->GetMetadata(*connection.context, table);
		} catch (...) {
			errors[index] = std::current_exception();
		}
	};
	// Only immutable metadata is shared; each thread has its own ClientContext. No catalog or file mutations.
	std::thread first(read, 0, std::ref(left));
	std::thread second(read, 1, std::ref(right));
	{
		std::unique_lock<std::mutex> guard(gate);
		ready.wait(guard, [&] { return waiting == 2; });
		start = true;
	}
	ready.notify_all();
	first.join();
	second.join();
	for (auto &error : errors) {
		if (error) {
			std::rethrow_exception(error);
		}
	}
	REQUIRE(readers[0] == readers[1]);
	REQUIRE(readers[0] != table.GetMetadataOwner());
	weak_ptr<const IcebergTableMetadata> parsed_lifetime(readers[0]);
	test.Cache().SetOrOverwrite(test.key, table.initialization_source);
	response.reset();
	REQUIRE(response_lifetime.expired());
	REQUIRE_FALSE(parsed_lifetime.expired());
	REQUIRE(readers[0]->GetLatestSnapshot());
	readers[0].reset();
	REQUIRE_FALSE(parsed_lifetime.expired());
	readers[1].reset();
	REQUIRE(parsed_lifetime.expired());
}

TEST_CASE("Historical transaction metadata has its own owner outside the head cache", "[iceberg_cache]") {
	LoadTableCacheTest test;
	auto &table = test.Table();
	auto head = table.GetMetadataOwner();
	auto historical = head->Copy();
	historical.table_properties["owner-test"] = "historical";
	const auto path = test.root + "/historical.metadata.json";
	historical.WriteMetadata(*test.connection.context, path);

	auto future_table = table.Copy();
	auto &future = future_table.GetMetadataMutable();
	auto start = IcebergUtils::GetTransactionStartTimeMS(*test.connection.context);
	future.last_updated_ms = timestamp_ms_t(start.value + 60000);
	future.metadata_log.clear();
	future.metadata_log.emplace_back(path, timestamp_ms_t(start.value - 1));
	future.table_properties["owner-test"] = "future";
	auto &transaction = IcebergTransaction::Get(*test.connection.context, test.Catalog());
	auto reconstructed = future_table.Copy(transaction);
	REQUIRE(reconstructed.GetMetadataOwner() != head);
	REQUIRE(reconstructed.GetMetadataOwner() != future_table.GetMetadataOwner());
	REQUIRE(reconstructed.GetMetadata().GetTableProperty("owner-test") == "historical");
	REQUIRE(future_table.GetMetadata().GetTableProperty("owner-test") == "future");
	auto current = test.Cache().BeginLoad(test.key);
	REQUIRE(current->cached_result->GetMetadata(*test.connection.context, table) == head);
}

TEST_CASE("LoadTable does not revalidate expired Azure vended credentials", "[iceberg_cache]") {
	for (const string scheme : {"abfs", "abfss", "az"}) {
		for (const bool scoped : {false, true}) {
			DYNAMIC_SECTION(scheme << (scoped ? " scoped credentials" : " config credentials")) {
				LoadTableCacheTest test;
				auto &schema = test.Table().schema;
				auto &catalog = test.Catalog();
				catalog.attach_options.access_mode = IRCAccessDelegationMode::VENDED_CREDENTIALS;
				const auto location = scheme + "://container@account.dfs.core.windows.net/t";
				const string expired = "se=2000-01-01T00%3A00%3A00Z&sig=expired";
				const string fresh = "se=2999-01-01T00%3A00%3A00Z&sig=fresh";
				auto respond = [&](const string &token) {
					const auto config = R"({"adls.sas-token.account.dfs.core.windows.net":")" + token + "\"}";
					auto patch = "{\"metadata\":{\"location\":\"" + location + "\"},";
					if (scoped) {
						patch +=
						    "\"storage-credentials\":[{\"prefix\":\"" + location + "\",\"config\":" + config + "}]";
					} else {
						patch += "\"config\":" + config;
					}
					test.Respond("\"A\"", 200, patch + "}");
				};

				// Seed an old cached response whose SAS has expired, without a timing-dependent sleep.
				respond(expired);
				auto initial = IcebergLoadTableRequest({"default"}, "t").Execute(*test.connection.context, catalog);
				REQUIRE_FALSE(initial.error_);
				auto publication = test.Cache().BeginLoad(test.key);
				REQUIRE(publication->TryPublish(initial.result_, initial.etag));
				IcebergTable old_table(catalog, schema, "t", initial.result_);
				auto old_credentials = old_table.GetVendedCredentials(*test.connection.context);
				auto &old_secret = scoped ? old_credentials.storage_credentials.at(0) : *old_credentials.config;
				REQUIRE(old_secret.provider == "config");
				REQUIRE(StringUtil::Contains(old_secret.options.at("connection_string").ToString(), expired));

				test.Respond("\"A\"", 304);
				test.Query("CALL truncate_duckdb_logs()");
				auto reload = test.Cache().BeginLoad(test.key);
				REQUIRE_THROWS_WITH(
				    IcebergLoadTableRequest({"default"}, "t", reload.get()).Execute(*test.connection.context, catalog),
				    Catch::Contains("HTTP 304 without a cached response to revalidate"));
				REQUIRE(test.LastValidator().IsNull());

				// Identical metadata/ETag can carry a new SAS; always obtain the full response.
				respond(fresh);
				test.Query("CALL truncate_duckdb_logs()");
				auto result =
				    IcebergLoadTableRequest({"default"}, "t", reload.get()).Execute(*test.connection.context, catalog);
				REQUIRE_FALSE(result.error_);
				REQUIRE(result.status_ == HTTPStatusCode::OK_200);
				REQUIRE(test.LastValidator().IsNull());
				IcebergTable fresh_table(catalog, schema, "t", result.result_);
				auto credentials = fresh_table.GetVendedCredentials(*test.connection.context);
				auto &secret = scoped ? credentials.storage_credentials.at(0) : *credentials.config;
				REQUIRE(StringUtil::Contains(secret.options.at("connection_string").ToString(), fresh));
				REQUIRE(reload->TryPublish(result.result_, result.etag));

				// With user-managed credentials, the Azure metadata remains safe to revalidate.
				catalog.attach_options.access_mode = IRCAccessDelegationMode::NONE;
				test.Respond("\"A\"", 304);
				test.Query("CALL truncate_duckdb_logs()");
				auto metadata_only = test.Cache().BeginLoad(test.key);
				auto unchanged = IcebergLoadTableRequest({"default"}, "t", metadata_only.get())
				                     .Execute(*test.connection.context, catalog);
				REQUIRE(unchanged.status_ == HTTPStatusCode::NotModified_304);
				REQUIRE(unchanged.result_ == result.result_);
				REQUIRE(test.LastValidator().ToString() == "\"A\"");
			}
		}
	}
}

TEST_CASE("Orphan cleanup installs credentials from the caller in the I/O transaction", "[orphan_cleanup]") {
	LoadTableCacheTest test;
	auto &original = test.Table();
	test.Query("CREATE SECRET signer (TYPE s3, KEY_ID 'source-key', SECRET 'test', REGION 'eu-west-1')");
	test.Query("CREATE SECRET proxy (TYPE http, HTTP_PROXY 'http://source-proxy:8080')");

	IcebergAttachOptions options;
	options.access_mode = IRCAccessDelegationMode::VENDED_CREDENTIALS;
	string endpoint;
	SECTION("Glue takes its region from the caller's signing secret") {
		options.catalog_uri = "glue.eu-west-1.amazonaws.com/iceberg";
		endpoint = "s3.eu-west-1.amazonaws.com";
	}
	SECTION("S3 Tables takes its region from the warehouse and credentials from the caller") {
		options.catalog_uri = "s3tables.us-east-1.amazonaws.com/iceberg";
		options.warehouse = "arn:aws:s3tables:us-east-1:123456789012:bucket/test";
		endpoint = "s3.us-east-1.amazonaws.com";
	}
	auto &db = test.Catalog().GetAttached();
	IcebergCatalog catalog(db, AccessMode::READ_WRITE, make_uniq<SIGV4Authorization>(db, "signer"), options, {});
	IcebergTable table(catalog, original.schema, original.name, original.GetMetadataOwner());
	Connection io(test.database);
	io.BeginTransaction();
	table.LoadCredentials(*test.connection.context, io.context.get());

	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(*io.context);
	auto match =
	    SecretManager::Get(*io.context).LookupSecret(transaction, table.GetMetadata().GetLocation() + "/file", "s3");
	REQUIRE(match.HasMatch());
	const auto &secret = match.GetSecret().Cast<KeyValueSecret>();
	CHECK(secret.TryGetValue("endpoint").ToString() == endpoint);
	CHECK(secret.TryGetValue("key_id").ToString() == "source-key");
	CHECK(secret.TryGetValue("http_proxy").ToString() == "http://source-proxy:8080");
	auto count = test.Query("SELECT count(*) FROM duckdb_secrets() WHERE provider = 'iceberg'");
	CHECK(count->Collection().GetValue(0, 0).GetValue<int64_t>() == 0);
}

TEST_CASE("Orphan cleanup compares storage references conservatively", "[iceberg_cache][orphan_cleanup]") {
	DuckDB database(nullptr);
	Connection connection(database);
	auto referenced = [&](const string &candidate, std::initializer_list<const char *> paths) {
		OrphanPathNormalizer normalizer(*connection.context);
		auto candidate_key = normalizer.ReferenceKey(candidate);
		OrphanFileReferences references(candidate_key);
		for (const auto *path : paths) {
			auto key = normalizer.ReferenceKey(path, true);
			references.Add(path, std::move(key));
		}
		return references.Contains(candidate_key);
	};

	const auto *s3 = "s3://bucket/table/a.parquet";
	CHECK(referenced(s3, {"s3a://bucket/table/a.parquet"}));
	CHECK(referenced("s3n://bucket/table/a.parquet", {s3}));
	CHECK(referenced(s3, {"s3://Bucket/table/a.parquet"}));
	CHECK(referenced("s3://Bucket/table/a.parquet", {s3}));
	CHECK_FALSE(referenced(s3, {"s3://Bucket/table/A.parquet"}));
	CHECK(referenced("gs://bucket/table/a.parquet", {"gcs://bucket/table/a.parquet"}));
	OrphanFileReferences hints(s3);
	hints.AddMetadataDirectory("s3://Bucket/table/Metadata");
	CHECK(hints.Contains("s3://bucket/table/Metadata/custom.text"));
	hints.AddMetadataDirectory("s3://bucket/table/Metadata");
	CHECK(hints.Contains("s3://BUCKET/table/Metadata/custom.txt"));
	CHECK_FALSE(hints.Contains("s3://bucket/table/metadata/custom.txt"));
	CHECK_FALSE(hints.Contains("s3://bucket/table/Metadata-old/custom.txt"));
	CHECK_FALSE(hints.Contains("s3://bucket/table/Metadata/orphan.parquet"));
	CHECK(hints.Count() == 0);
	REQUIRE_FALSE(connection.Query("SET GLOBAL s3_url_scheme_aliases = '[oss]'::VARCHAR[]")->HasError());
	CHECK(referenced(s3, {"oss://bucket/table/a.parquet"}));
	CHECK_FALSE(referenced(s3, {"oss://bucket/table/b.parquet"}));
	REQUIRE_FALSE(connection.Query("RESET GLOBAL s3_url_scheme_aliases")->HasError());
	CHECK_THROWS_WITH(referenced(s3, {"oss://bucket/table/a.parquet"}),
	                  Catch::Matchers::Contains("cannot verify a remote path with scheme 'oss'"));

	for (const auto *path : {"s3a://bucket/table//a.parquet", "s3a://bucket/table/./a.parquet", "s3a://bucket/table/.",
	                         "s3a://bucket/table/a.parquet/"}) {
		CAPTURE(path);
		CHECK_THROWS_WITH(referenced(s3, {path}), Catch::Matchers::Contains("cannot verify S3 object keys"));
	}
	for (const auto *path : {"s3://bucket/table/a.parquet?key=value", "s3://bucket/table/a.parquet#reference"}) {
		CAPTURE(path);
		CHECK_THROWS_WITH(referenced(s3, {path}), Catch::Matchers::Contains("cannot verify S3 paths containing"));
	}
	for (const auto *path :
	     {"gs://bucket/table/a.parquet", "r2://bucket/table/a.parquet", "/mnt/bucket/table/a.parquet"}) {
		CAPTURE(path);
		CHECK_THROWS_WITH(referenced(s3, {path}), Catch::Matchers::Contains("cannot compare reference"));
	}
	CHECK_THROWS_WITH(referenced(s3, {"https://storage.example/bucket/table/a.parquet"}),
	                  Catch::Matchers::Contains("cannot verify a remote path with scheme 'https'"));

#ifndef _WIN32
	CHECK_FALSE(referenced("/tmp/table/back/slash/data", {"/tmp/table/back\\slash/data"}));
	CHECK_FALSE(referenced("/tmp/Table://data/a.parquet", {"/tmp/table://data/a.parquet"}));
#endif
}

TEST_CASE("Orphan cleanup compares scan boundaries using literal paths", "[iceberg_cache][orphan_cleanup]") {
	const auto *s3 = "s3://bucket/table";
	CHECK(HasOrphanPathPrefix("s3://bucket/table//metadata/v1.json", s3));
	CHECK(HasOrphanPathPrefix(s3, "s3://bucket/table/"));
	CHECK_FALSE(HasOrphanPathPrefix(s3, "s3://bucket/table//"));
	CHECK_FALSE(HasOrphanPathPrefix("s3a://bucket/table/data/a.parquet", s3));
	CHECK_FALSE(HasOrphanPathPrefix("gs://bucket/table/data/a.parquet", s3));
	CHECK_FALSE(HasOrphanPathPrefix("s3://bucket/table-other/data/a.parquet", s3));
	CHECK(HasOrphanPathPrefix("/tmp/table/data/a.parquet", "/"));
	CHECK(HasParentDirectoryReference("/tmp/table/../other"));
	CHECK(HasParentDirectoryReference("s3://bucket/table/.."));
	CHECK(HasParentDirectoryReference("../table"));
	CHECK_FALSE(HasParentDirectoryReference("s3://bucket/table/.../file..parquet"));
#ifndef _WIN32
	CHECK_FALSE(HasOrphanPathPrefix("/tmp/table/back/slash/data", "/tmp/table/back\\slash"));
	CHECK(HasParentDirectoryReference("/tmp/table://../outside"));
#endif
}

class OrphanStatFileSystem final : public LocalFileSystem {
public:
	OrphanStatFileSystem(string path, std::function<void()> action) : path(std::move(path)), action(std::move(action)) {
	}
	string GetName() const override {
		return "OrphanStatFileSystem";
	}
	bool CanHandleFile(const string &file) override {
		return std::filesystem::path(file) == std::filesystem::path(path);
	}
	optional<FileMetadata> GetStatsIfExists(const OpenFileInfo &file, optional_ptr<FileOpener> opener) override {
		stat_calls++;
		if (action) {
			auto run = std::move(action);
			action = nullptr;
			run();
		}
		return LocalFileSystem::GetStatsIfExists(file, opener);
	}

	idx_t stat_calls = 0;

private:
	string path;
	std::function<void()> action;
};

TEST_CASE("Physical orphan cleanup deletes only the unreferenced aged file, once", "[iceberg_cache][orphan_cleanup]") {
	LoadTableCacheTest test;
	test.Query("COMMIT");
	test.Query("SELECT status FROM iceberg_test_catalog_request('DELETE', '/__test/response', NULL)");
	auto fs = FileSystem::CreateLocal();
	auto live = fs->ExpandPath(test.Query("SELECT file_path FROM iceberg_metadata(lake.default.t) WHERE content='DATA'")
	                               ->Collection()
	                               .GetValue(0, 0)
	                               .ToString());
#ifdef _WIN32
	const auto *filename = "untracked.parquet";
#else
	// POSIX directory listings return literal basenames, including colons.
	const auto *filename = "untracked:orphan.parquet";
#endif
	auto orphan = (std::filesystem::path(live).parent_path() / filename).string();
	std::filesystem::copy_file(live, orphan);
	auto old = std::filesystem::file_time_type::clock::now() - std::chrono::hours(24 * 7);
	std::filesystem::last_write_time(live, old);
	std::filesystem::last_write_time(orphan, old);
	const char *cleanup = "SELECT error_code, deleted_file_count, failed_file_count "
	                      "FROM iceberg_remove_orphan_files('lake.default.t')";

	Connection writer(test.database);
	string write_sql;
	string expected_code = "SUCCESS";
	string expected_error;
	bool keep_orphan = false;
	SECTION("No concurrent write") {
#ifndef _WIN32
		const time_t seconds = GENERATE(-1, 0, 1);
		struct utimbuf times = {seconds, seconds};
		REQUIRE(utime(orphan.c_str(), &times) == 0);
#endif
		auto stats = fs->GetStatsIfExists(OpenFileInfo(orphan));
		REQUIRE(stats.has_value());
		auto preview = test.Query("SELECT error_code, len(orphan_file_locations) "
		                          "FROM iceberg_remove_orphan_files('lake.default.t', dry_run => true, "
		                          "older_than => TIMESTAMP '" +
		                          Timestamp::ToString(stats->last_modification_time) + "')");
		REQUIRE(preview->Collection().GetValue(0, 0).ToString() == "SUCCESS");
		REQUIRE(preview->Collection().GetValue(1, 0).GetValue<int64_t>() == 0);
		auto candidates = test.Query("SELECT len(orphan_file_locations) FROM "
		                             "iceberg_remove_orphan_files('lake.default.t', dry_run => true)");
		REQUIRE(candidates->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);
	}
	SECTION("A concurrent append advances the snapshot") {
		write_sql = "INSERT INTO lake.default.t VALUES (2)";
	}
	SECTION("GC is disabled during the scan") {
		write_sql = "ALTER TABLE lake.default.t SET ('gc.enabled' = 'false')";
		expected_code = "GC_DISABLED";
	}
	SECTION("A refreshed metadata directory protects its version hint through another local name") {
		auto new_metadata = std::filesystem::path(test.root) / "new-metadata";
		std::filesystem::create_directory(new_metadata);
		std::filesystem::create_hard_link(orphan, new_metadata / "version-hint.text");
		write_sql = "ALTER TABLE lake.default.t SET ('write.metadata.path' = '" + new_metadata.string() + "')";
		keep_orphan = true;
	}
	SECTION("A new table is registered under the same name") {
		write_sql = "DROP TABLE lake.default.t; CREATE TABLE lake.default.t AS SELECT 3 AS id";
		expected_error = "table identity or location changed during orphan scanning";
	}
	bool committed = false;
	auto watched_file = make_uniq<OrphanStatFileSystem>(orphan, [&] {
		if (!write_sql.empty()) {
			// Put the commit between the two LoadTable requests without timing a race.
			auto write = writer.Query(write_sql);
			REQUIRE_FALSE(write->HasError());
			committed = true;
		}
	});
	auto &orphan_fs = *watched_file;
	test.database.GetFileSystem().RegisterSubSystem(std::move(watched_file));
	auto result = test.connection.Query(cleanup);
	REQUIRE(orphan_fs.stat_calls == 1);
	REQUIRE(committed == !write_sql.empty());
	if (!expected_error.empty()) {
		REQUIRE(result->HasError());
		REQUIRE_THAT(result->GetError(), Catch::Matchers::Contains(expected_error));
		REQUIRE(fs->FileExists(orphan));
		return;
	}
	REQUIRE_FALSE(result->HasError());
	REQUIRE(result->Collection().GetValue(0, 0).ToString() == expected_code);
	if (expected_code != "SUCCESS" || keep_orphan) {
		REQUIRE(result->Collection().GetValue(1, 0).GetValue<int64_t>() == 0);
		REQUIRE(result->Collection().GetValue(2, 0).GetValue<int64_t>() == 0);
		REQUIRE(fs->FileExists(orphan));
		return;
	}
	REQUIRE(result->Collection().GetValue(1, 0).GetValue<int64_t>() == 1);
	REQUIRE(result->Collection().GetValue(2, 0).GetValue<int64_t>() == 0);
	REQUIRE_FALSE(fs->FileExists(orphan));
	REQUIRE(test.Query(cleanup)->Collection().GetValue(1, 0).GetValue<int64_t>() == 0);
	REQUIRE(fs->FileExists(live));
	auto rows = test.Query("SELECT id FROM lake.default.t ORDER BY id");
	REQUIRE(rows->Collection().Count() == (committed ? 2 : 1));
	REQUIRE(rows->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
	if (committed) {
		REQUIRE(rows->Collection().GetValue(0, 1).GetValue<int32_t>() == 2);
	}
}

TEST_CASE("An unreadable retained manifest prevents orphan deletion", "[iceberg_cache][orphan_cleanup]") {
	LoadTableCacheTest test;
	test.Query("COMMIT");
	test.Query("SELECT status FROM iceberg_test_catalog_request('DELETE', '/__test/response', NULL)");
	test.Query("BEGIN");
	auto paths = test.Query("SELECT manifest_path, file_path FROM iceberg_metadata(lake.default.t)");
	auto fs = FileSystem::CreateLocal();
	auto manifest = fs->ExpandPath(paths->Collection().GetValue(0, 0).ToString());
	auto live = fs->ExpandPath(paths->Collection().GetValue(1, 0).ToString());
	auto orphan = (std::filesystem::path(live).parent_path() / "unreferenced.parquet").string();
	std::filesystem::copy_file(live, orphan);
	auto old = std::filesystem::file_time_type::clock::now() - std::chrono::hours(24 * 7);
	std::filesystem::last_write_time(live, old);
	std::filesystem::last_write_time(orphan, old);
	std::filesystem::rename(manifest, manifest + ".unavailable");
	test.Query("COMMIT");

	const char *cleanup = "SELECT error_code, deleted_file_count FROM iceberg_remove_orphan_files('lake.default.t')";
	auto failed = test.connection.Query(cleanup);
	REQUIRE(failed->HasError());
	CHECK_THAT(failed->GetError(), Catch::Matchers::Contains(std::filesystem::path(manifest).filename().string()));
	CHECK(fs->FileExists(live));
	CHECK(fs->FileExists(orphan));

	std::filesystem::rename(manifest + ".unavailable", manifest);
	auto retry = test.Query(cleanup);
	CHECK(retry->Collection().GetValue(0, 0).ToString() == "SUCCESS");
	CHECK(retry->Collection().GetValue(1, 0).GetValue<int64_t>() == 1);
	CHECK_FALSE(fs->FileExists(orphan));
	CHECK(test.Query("SELECT id FROM lake.default.t")->Collection().GetValue(0, 0).GetValue<int32_t>() == 1);
}

TEST_CASE("Orphan cleanup propagates interrupts and allocation failures", "[iceberg_cache][orphan_cleanup]") {
	LoadTableCacheTest test;
	test.Query("COMMIT");
	test.Query("SELECT status FROM iceberg_test_catalog_request('DELETE', '/__test/response', NULL)");
	auto metadata_location =
	    test.Query("SELECT json_extract_string(getvariable('original_response'), '$.metadata-location')")
	        ->Collection()
	        .GetValue(0, 0)
	        .ToString();

	std::function<void()> raise;
	string expected_error;
	SECTION("Interrupt") {
		raise = [] {
			throw InterruptException();
		};
		expected_error = "Interrupted!";
	}
	SECTION("Out of memory") {
		raise = [] {
			throw OutOfMemoryException("orphan metadata stat failed");
		};
		expected_error = "orphan metadata stat failed";
	}
	SECTION("Allocation failure") {
		raise = [] {
			throw std::bad_alloc();
		};
		expected_error = "Allocation failure";
	}
	auto &fs = test.database.GetFileSystem();
	fs.RegisterSubSystem(make_uniq<OrphanStatFileSystem>(fs.ExpandPath(metadata_location), std::move(raise)));
	auto preview = test.connection.Prepare(
	    "SELECT error_code FROM iceberg_remove_orphan_files('lake.default.t', dry_run => true)");
	REQUIRE_FALSE(preview->HasError());
	auto failure = preview->Execute();
	REQUIRE(failure->HasError());
	REQUIRE(StringUtil::Contains(failure->GetError(), expected_error));
	auto retry = preview->Execute();
	REQUIRE_FALSE(retry->HasError());
	REQUIRE(retry->Collection().GetValue(0, 0).ToString() == "SUCCESS");
}

int main(int argc, char **argv) {
	return Catch::Session().run(argc, argv);
}
