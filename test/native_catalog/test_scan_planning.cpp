#define CATCH_CONFIG_RUNNER
#include "duckdb/main/context.hpp"
#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/common/bswap.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/storage/table/row_group_order_options.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "catalog/rest/api/iceberg_expression.hpp"
#include "catalog/rest/api/iceberg_scan_planning.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/iceberg_rest_backend.hpp"
#include "core/deletes/iceberg_deletion_vector.hpp"
#include "core/expression/iceberg_value.hpp"
#include "core/metadata/manifest/avro/iceberg_avro_manifest_reader.hpp"
#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "function/scan_planning/iceberg_row_filter.hpp"
#include "planning/deletes/iceberg_delete_file_scanner.hpp"
#include "planning/iceberg_manifest_read_state.hpp"
#include "planning/iceberg_multi_file_list.hpp"
#include "planning/metadata_io/iceberg_manifest_cache.hpp"
#include "planning/metadata_io/avro/avro_scan.hpp"
#include "planning/metadata_io/manifest/iceberg_manifest_reader.hpp"
#include "planning/metadata_io/manifest_list/bound_iceberg_manifest_list_entry.hpp"
#include "core/metadata/manifest/parquet_manifest_reader.hpp"
#include "planning/scan_order/iceberg_scan_order.hpp"

#include <future>
#include <condition_variable>
#include <limits>
#include <thread>

namespace duckdb {

//! A probe of load ownership lets the test release I/O only after the overlapping
//! caller registered its shared load, without a production callback or timed race.
struct IcebergManifestStoreTest {
	static long LoadOwners(IcebergManifestStore &store, idx_t index) {
		annotated_lock_guard<annotated_mutex> guard(store.lock);
		annotated_lock_guard<annotated_mutex> delete_guard(store.delete_manifest_lock);
		return store.delete_manifest_loads[index].use_count();
	}
};

//! A probe of the load of a delete file lets a test wait until the file was read, without a production
//! callback or a timed race.
struct IcebergDeleteExecutionStateTest {
	static shared_ptr<IcebergDeleteFileLoadState> Load(IcebergDeleteExecutionState &state,
	                                                   const IcebergDeleteFile &file) {
		lock_guard<mutex> guard(state.lock);
		auto bucket = state.descriptor_loads.find(IcebergFileIdentity(file.file_path, file.content_offset));
		if (bucket == state.descriptor_loads.end()) {
			return nullptr;
		}
		for (auto &entry : bucket->second) {
			if (entry.first == file) {
				return entry.second;
			}
		}
		return nullptr;
	}
	static bool Complete(IcebergDeleteExecutionState &state, const IcebergDeleteFile &file) {
		auto load = Load(state, file);
		if (!load) {
			return false;
		}
		lock_guard<mutex> guard(load->lock);
		return load->complete;
	}
	static bool HasReadTasks(IcebergDeleteExecutionState &state, const IcebergDeleteFile &file) {
		auto load = Load(state, file);
		if (!load) {
			return false;
		}
		lock_guard<mutex> guard(load->lock);
		return bool(load->read_tasks);
	}
	//! Completes a load that nothing completes, so that a failing test can join the worker that waits for it
	static void Abandon(IcebergDeleteExecutionState &state, const IcebergDeleteFile &file) {
		auto load = Load(state, file);
		if (!load) {
			return;
		}
		{
			lock_guard<mutex> guard(load->lock);
			if (load->complete) {
				return;
			}
			load->error = ErrorData("Abandoned by the test");
			load->complete = true;
		}
		load->cv.notify_all();
	}
};

} // namespace duckdb

using namespace duckdb;

namespace {

void Query(Connection &connection, const string &sql) {
	auto result = connection.Query(sql);
	if (result->HasError()) {
		FAIL(result->GetError());
	}
}

IcebergTableFilters Filters(ClientContext &context, const LogicalType &schema, const string &sql) {
	auto expression = IcebergRowFilter::Bind(context, sql, schema);
	vector<ColumnIndex> columns;
	for (idx_t i = 0; i < StructType::GetChildCount(schema); i++) {
		columns.emplace_back(i);
	}
	bool always_false = false;
	auto filters = IcebergRowFilter::TableFilters(context, *expression, columns, always_false);
	REQUIRE_FALSE(always_false);
	IcebergTableFilters result;
	for (auto &entry : filters.ColumnFilters()) {
		result.PushFilter(columns[entry.GetIndex().GetIndex()],
		                  ExpressionFilter::GetExpressionFilter(entry.Filter(), "planning test").Copy());
	}
	return result;
}

struct PlanningTest {
	PlanningTest()
	    : database(nullptr), root(FileSystem::GetLocal(*database.instance)
	                                  .JoinPath(FileSystem::GetWorkingDirectory(), "duckdb_unittest_tempdir",
	                                            "planning-api-" + UUID::ToString(UUID::GenerateRandomUUID()))),
	      connection(database) {
		Query(connection, "CALL iceberg_test_catalog_init('" + root + "')");
		Query(connection, "ATTACH '' AS lake (TYPE ICEBERG, URI 'http://iceberg-mock.invalid', "
		                  "AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none', STAGE_CREATE_TABLES true)");
		Query(connection, "CREATE SCHEMA lake.default");
		Query(connection, "SET iceberg_use_server_side_scan_planning=false");
	}

	~PlanningTest() {
		connection.Query("ROLLBACK");
		FileSystem::GetLocal(*database.instance).RemoveDirectory(root);
	}

	unique_ptr<FunctionData> Bind() {
		Query(connection, "BEGIN");
		auto &context = *connection.context;
		context.transaction.SetActiveQuery(DatabaseManager::Get(context).GetNewQueryNumber());
		EntryLookupInfo lookup(CatalogType::TABLE_ENTRY,
		                       QualifiedName(Identifier("lake"), Identifier("default"), Identifier("t")));
		auto &entry = Catalog::GetEntry(context, lookup).Cast<IcebergTableSchemaVersion>();
		unique_ptr<FunctionData> data;
		entry.GetScanFunction(context, data, lookup);
		return data;
	}

	DuckDB database;
	string root;
	Connection connection;
};

} // namespace

TEST_CASE("Iceberg server scan planning propagates internal request errors", "[iceberg_planning]") {
	struct FailingPlanRequest : IcebergAuthorization {
		using IcebergAuthorization::IcebergAuthorization;

		unique_ptr<HTTPResponse> Request(RequestType, ClientContext &, const IRCEndpointBuilder &endpoint,
		                                 HTTPHeaders &, const string &) override {
			// Errors transported through ErrorData keep their type on a generic DuckDB Exception.
			ErrorData(ExceptionType::INTERNAL, "Injected request failure at " + endpoint.GetURLEncoded()).Throw();
		}
	};

	PlanningTest test;
	Query(test.connection, "CREATE TABLE lake.default.t AS SELECT 1 AS id");
	Query(test.connection, "SET iceberg_use_server_side_scan_planning=true");
	auto bound = test.Bind();
	auto &planner = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
	auto &catalog = Catalog::GetCatalog(*test.connection.context, Identifier("lake")).Cast<IcebergCatalog>();
	auto &rest = IcebergRestBackend::Get(catalog);
	rest.supported_urls.insert(IcebergServerSideScanPlanning::PLAN_ENDPOINT);
	rest.auth_handler = make_uniq<FailingPlanRequest>(catalog.GetAttached(), IcebergAuthorizationType::NONE);

	try {
		planner.GetScanTask(0);
		FAIL("Scan planning swallowed the internal request error");
	} catch (const Exception &ex) {
		ErrorData error(ex);
		REQUIRE(error.Type() == ExceptionType::INTERNAL);
		REQUIRE(StringUtil::EndsWith(error.RawMessage(), "/namespaces/default/tables/t/plan"));
	}
}

TEST_CASE("Iceberg scan order requires known zero NaN counts to prune floating-point files", "[iceberg_planning]") {
	DuckDB database(nullptr);
	Connection connection(database);
	for (const auto &type : {LogicalType::FLOAT, LogicalType::DOUBLE}) {
		CAPTURE(type);
		IcebergTableSchema schema;
		auto column = make_uniq<IcebergColumnDefinition>();
		column->id = 17;
		column->name = "a";
		column->type = type;
		column->required = false;
		schema.columns.push_back(std::move(column));

		IcebergManifestListEntry manifest(
		    IcebergManifestFile("manifest.avro", 0, 1, IcebergManifest(0, IcebergManifestContentType::DATA, 1)));
		BoundIcebergManifestListEntry binding(manifest, IcebergRowLineageMode::NONE);

		// Missing NaN counts are distinct from an explicit zero. Bounds omit NaNs in either case.
		for (int64_t nan_count : {-1, 0, 1}) {
			CAPTURE(nan_count);
			auto &files = manifest.manifest_entries.emplace(3);
			vector<IcebergResolvedDataFile> entries;
			for (idx_t i = 0; i < files.size(); i++) {
				auto &file = files[i].data_file;
				files[i].status = IcebergManifestEntryStatusType::ADDED;
				file.content = IcebergManifestEntryContentType::DATA;
				file.record_count = 2;
				auto value = Value::DOUBLE(static_cast<double>(i + 1)).DefaultCastAs(type);
				auto bound = IcebergValue::SerializeValue(value, type, SerializeBound::LOWER_BOUND);
				REQUIRE_FALSE(bound.HasError());
				REQUIRE(bound.HasValue());
				file.lower_bounds[17] = bound.GetValue();
				file.upper_bounds[17] = bound.GetValue();
				file.null_value_counts[17] = 0;
				if (nan_count >= 0) {
					file.nan_value_counts[17] = nan_count;
				}
				entries.push_back(binding.BindEntry(i));
			}

			IcebergScanOrder order;
			order.Set(make_uniq<RowGroupOrderOptions>(StorageIndex(0), OrderByStatistics::MAX, OrderType::DESCENDING,
			                                          OrderByNullType::NULLS_LAST, OrderByColumnType::NUMERIC, 1));
			order.Apply(*connection.context, schema, false, entries);
			if (nan_count == 0) {
				REQUIRE(entries.size() == 1);
				REQUIRE(&entries[0].file == &files[2].data_file);
			} else {
				// Every file can contain a NaN tied for first place, with an unknown secondary sort key.
				REQUIRE(entries.size() == files.size());
				for (auto &file : files) {
					bool retained = false;
					for (auto &entry : entries) {
						retained |= &entry.file == &file.data_file;
					}
					REQUIRE(retained);
				}
			}
		}
	}
}

TEST_CASE("Iceberg scan order keeps a file with an unknown NaN count and skips distant finite files",
          "[iceberg_planning]") {
	DuckDB database(nullptr);
	Connection connection(database);
	for (const auto &type : {LogicalType::FLOAT, LogicalType::DOUBLE}) {
		CAPTURE(type);
		IcebergTableSchema schema;
		auto column = make_uniq<IcebergColumnDefinition>();
		column->id = 17;
		column->name = "a";
		column->type = type;
		column->required = false;
		schema.columns.push_back(std::move(column));

		IcebergManifestListEntry manifest(
		    IcebergManifestFile("manifest.avro", 0, 1, IcebergManifest(0, IcebergManifestContentType::DATA, 1)));
		BoundIcebergManifestListEntry binding(manifest, IcebergRowLineageMode::NONE);

		// Bounds [1, 1], [2, 2], [3, 3] and [4, 4]. Only file 1 has no NaN count, so it can hold NaN.
		auto &files = manifest.manifest_entries.emplace(4);
		auto apply = [&](OrderByStatistics order_by, OrderType order_type, idx_t limit) {
			vector<IcebergResolvedDataFile> entries;
			for (idx_t i = 0; i < files.size(); i++) {
				auto &file = files[i].data_file;
				files[i].status = IcebergManifestEntryStatusType::ADDED;
				file.content = IcebergManifestEntryContentType::DATA;
				file.record_count = 2;
				auto value = Value::DOUBLE(static_cast<double>(i + 1)).DefaultCastAs(type);
				auto bound = IcebergValue::SerializeValue(value, type, SerializeBound::LOWER_BOUND);
				REQUIRE_FALSE(bound.HasError());
				REQUIRE(bound.HasValue());
				file.lower_bounds[17] = bound.GetValue();
				file.upper_bounds[17] = bound.GetValue();
				file.null_value_counts[17] = 0;
				if (i != 1) {
					file.nan_value_counts[17] = 0;
				}
				entries.push_back(binding.BindEntry(i));
			}
			IcebergScanOrder order;
			order.Set(make_uniq<RowGroupOrderOptions>(StorageIndex(0), order_by, order_type,
			                                          OrderByNullType::NULLS_LAST, OrderByColumnType::NUMERIC, limit));
			order.Apply(*connection.context, schema, false, entries);
			vector<bool> retained(files.size(), false);
			for (auto &entry : entries) {
				for (idx_t i = 0; i < files.size(); i++) {
					retained[i] = retained[i] || &entry.file == &files[i].data_file;
				}
			}
			return retained;
		};

		// DESC: the file that can hold NaN comes first, the largest finite file follows, the other files are skipped
		REQUIRE(apply(OrderByStatistics::MAX, OrderType::DESCENDING, 1) == vector<bool> {false, true, false, true});
		// ASC: the rows of the file that can hold NaN are not counted before file 2, file 3 is skipped
		REQUIRE(apply(OrderByStatistics::MIN, OrderType::ASCENDING, 3) == vector<bool> {true, true, true, false});
	}
}

TEST_CASE("Iceberg partition filters borrow originals and own extracted paths", "[iceberg_planning]") {
	DuckDB database(nullptr);
	Connection connection(database);
	Query(connection, "BEGIN");
	auto &context = *connection.context;
	auto nested = LogicalType::STRUCT({{"x", LogicalType::INTEGER}, {"y", LogicalType::INTEGER}});
	auto schema = LogicalType::STRUCT({{"id", LogicalType::INTEGER}, {"s", LogicalType::STRUCT({{"child", nested}})}});
	IcebergTableFilters filters;
	filters.PushFilter(
	    ColumnIndex(0),
	    make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(
	        ExpressionFilter::CreateInExpression(make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL),
	                                             {Value(1), Value(3), Value(5), Value(7), Value(9), Value(11)}),
	        LogicalType::INTEGER)));
	filters.PushFilter(ColumnIndex(1), make_uniq<ExpressionFilter>(
	                                       IcebergRowFilter::Bind(context, "s.child.x=2 AND s.child.y=4", schema)));
	auto original = filters.TryGetFilterByColumnIndex(ColumnIndex(0));
	REQUIRE(original);
	REQUIRE(filters.GetFilterForColumnIndex(ColumnIndex(0)).get() == original.get());
	auto original_copy = original->Copy();

	// Partition-source maps encode successive levels as a flat list of child indexes.
	ColumnIndex x(1);
	x.AddChildIndex(ColumnIndex(0));
	x.AddChildIndex(ColumnIndex(0));
	ColumnIndex y(1);
	y.AddChildIndex(ColumnIndex(0));
	y.AddChildIndex(ColumnIndex(1));
	auto parent = filters.TryGetFilterByColumnIndex(ColumnIndex(1));
	REQUIRE(parent);
	auto parent_copy = parent->Copy();
	auto x_filter = filters.GetFilterForColumnIndex(x);
	REQUIRE(x_filter);
	auto y_filter = filters.GetFilterForColumnIndex(y);
	REQUIRE(y_filter);
	REQUIRE(x_filter.get() != y_filter.get());
	REQUIRE(x_filter.get() != parent.get());
	REQUIRE(filters.GetFilterForColumnIndex(x).get() == x_filter.get());
	REQUIRE(filters.GetFilterForColumnIndex(y).get() == y_filter.get());
	REQUIRE(parent->Equals(*parent_copy));
	REQUIRE(original->Equals(*original_copy));

	REQUIRE(x_filter->EvaluateWithConstant(context, Value::INTEGER(2)));
	REQUIRE_FALSE(y_filter->EvaluateWithConstant(context, Value::INTEGER(2)));

	// A missing path remains conservative across repeated lookups and cache growth.
	ColumnIndex missing(1);
	missing.AddChildIndex(ColumnIndex(1));
	REQUIRE_FALSE(filters.GetFilterForColumnIndex(missing));
	REQUIRE_FALSE(filters.GetFilterForColumnIndex(missing));
	REQUIRE(filters.GetFilterForColumnIndex(x).get() == x_filter.get());

	// Optional IN filters must be extracted without modifying the original.
	IcebergTableFilters optional_filters;
	optional_filters.PushFilter(ColumnIndex(1),
	                            make_uniq<ExpressionFilter>(CreateOptionalFilterExpression(
	                                IcebergRowFilter::Bind(context, "s.child.x IN (1,3,5,7,9,11)", schema),
	                                StructType::GetChildType(schema, 1))));
	auto optional_parent = optional_filters.TryGetFilterByColumnIndex(ColumnIndex(1));
	REQUIRE(optional_parent);
	auto optional_copy = optional_parent->Copy();
	auto optional_child = optional_filters.GetFilterForColumnIndex(x);
	REQUIRE(optional_child);
	REQUIRE_FALSE(optional_child->EvaluateWithConstant(context, Value::INTEGER(2)));
	REQUIRE(optional_filters.GetFilterForColumnIndex(x).get() == optional_child.get());
	REQUIRE(optional_parent->Equals(*optional_copy));
	Query(connection, "COMMIT");
}

TEST_CASE("Iceberg partition filter caches invalidate missing paths when filters are added", "[iceberg_planning]") {
	DuckDB database(nullptr);
	Connection connection(database);
	Query(connection, "BEGIN");
	auto &context = *connection.context;
	auto nested = LogicalType::STRUCT({{"x", LogicalType::INTEGER}, {"y", LogicalType::INTEGER}});
	auto schema = LogicalType::STRUCT({{"id", LogicalType::INTEGER}, {"s", nested}});
	ColumnIndex x(1);
	x.AddChildIndex(ColumnIndex(0));
	ColumnIndex y(1);
	y.AddChildIndex(ColumnIndex(1));

	IcebergTableFilters filters;
	REQUIRE_FALSE(filters.GetFilterForColumnIndex(x));
	REQUIRE_FALSE(filters.GetFilterForColumnIndex(y));
	filters.PushFilter(ColumnIndex(1),
	                   make_uniq<ExpressionFilter>(IcebergRowFilter::Bind(context, "s.x=2 AND s.y IS NULL", schema)));
	auto x_filter = filters.GetFilterForColumnIndex(x);
	auto y_filter = filters.GetFilterForColumnIndex(y);
	REQUIRE(x_filter);
	REQUIRE(y_filter);
	REQUIRE(x_filter->EvaluateWithConstant(context, Value::INTEGER(2)));
	REQUIRE_FALSE(x_filter->EvaluateWithConstant(context, Value::INTEGER(3)));
	REQUIRE(y_filter->EvaluateWithConstant(context, Value(LogicalType::INTEGER)));
	REQUIRE_FALSE(y_filter->EvaluateWithConstant(context, Value::INTEGER(2)));

	// Adding another column invalidates owned paths without changing their predicates.
	auto x_copy = x_filter->Copy();
	auto y_copy = y_filter->Copy();
	filters.PushFilter(ColumnIndex(0), make_uniq<ExpressionFilter>(IcebergRowFilter::Bind(context, "id=7", schema)));
	x_filter = filters.GetFilterForColumnIndex(x);
	y_filter = filters.GetFilterForColumnIndex(y);
	REQUIRE(x_filter);
	REQUIRE(y_filter);
	REQUIRE(x_filter->Equals(*x_copy));
	REQUIRE(y_filter->Equals(*y_copy));
	Query(connection, "COMMIT");
}

TEST_CASE("Iceberg concurrent nested filter lookups retain extracted and missing paths", "[iceberg_planning]") {
	DuckDB database(nullptr);
	Connection connection(database);
	Query(connection, "BEGIN");
	auto &context = *connection.context;
	auto schema =
	    LogicalType::STRUCT({{"s", LogicalType::STRUCT({{"x", LogicalType::INTEGER}, {"y", LogicalType::INTEGER}})}});
	IcebergTableFilters filters;
	filters.PushFilter(ColumnIndex(0),
	                   make_uniq<ExpressionFilter>(IcebergRowFilter::Bind(context, "s.x=2 AND s.y IS NULL", schema)));
	auto parent = filters.TryGetFilterByColumnIndex(ColumnIndex(0));
	REQUIRE(parent);
	auto original = parent->Copy();
	ColumnIndex x(0);
	x.AddChildIndex(ColumnIndex(0));
	ColumnIndex y(0);
	y.AddChildIndex(ColumnIndex(1));
	std::promise<void> start;
	auto ready = start.get_future().share();
	vector<std::future<pair<const ExpressionFilter *, const ExpressionFilter *>>> workers;
	for (idx_t worker = 0; worker < 8; worker++) {
		workers.push_back(std::async(std::launch::async, [&, worker] {
			ready.wait();
			auto x_filter = filters.GetFilterForColumnIndex(x);
			auto y_filter = filters.GetFilterForColumnIndex(y);
			for (idx_t i = 0; i < 64; i++) {
				ColumnIndex missing(0);
				missing.AddChildIndex(ColumnIndex(2 + worker * 64 + i));
				if (filters.GetFilterForColumnIndex(missing) ||
				    filters.GetFilterForColumnIndex(x).get() != x_filter.get() ||
				    filters.GetFilterForColumnIndex(y).get() != y_filter.get()) {
					throw InternalException("Nested filter cache changed during concurrent lookups");
				}
			}
			return make_pair(x_filter.get(), y_filter.get());
		}));
	}
	start.set_value();
	// Join every reader before asserting, including when one reader failed.
	vector<pair<const ExpressionFilter *, const ExpressionFilter *>> results;
	for (auto &worker : workers) {
		results.push_back(worker.get());
	}
	auto x_filter = filters.GetFilterForColumnIndex(x);
	auto y_filter = filters.GetFilterForColumnIndex(y);
	REQUIRE(x_filter);
	REQUIRE(y_filter);
	for (auto &result : results) {
		REQUIRE(result.first == x_filter.get());
		REQUIRE(result.second == y_filter.get());
	}
	REQUIRE(x_filter->EvaluateWithConstant(context, Value(2)));
	REQUIRE_FALSE(x_filter->EvaluateWithConstant(context, Value(3)));
	REQUIRE(y_filter->EvaluateWithConstant(context, Value(LogicalType::INTEGER)));
	REQUIRE_FALSE(y_filter->EvaluateWithConstant(context, Value(2)));
	REQUIRE(parent->Equals(*original));
	Query(connection, "COMMIT");
}

TEST_CASE("Iceberg cursors borrow the same manifest batch across appends", "[iceberg_planning]") {
	ManifestEntryReadState state;
	IcebergDataFile original_file;
	vector<IcebergResolvedDataFile> files {{original_file, 0, 1, 0, IcebergRowLineageMode::COMMITTED, true}};
	state.InitializeParquetManifests(1024, 1);
	state.PushParquetFiles(0, files);

	IcebergDataViewCursor first;
	REQUIRE(state.TryReadBatch(first));
	for (idx_t i = 0; i < 1024; i++) {
		state.PushBatch({i, 0, 1});
	}
	IcebergDataViewCursor replay;
	REQUIRE(state.TryReadBatch(replay));
	REQUIRE(replay.current_batch.get() == first.current_batch.get());
	REQUIRE(replay.current_batch->manifest_idx == 1024);
	REQUIRE(replay.parquet_files.get() == first.parquet_files.get());
	REQUIRE(&replay.parquet_files->front().file == &original_file);
}

TEST_CASE("V4 manifest bounds are inclusive and only tight counts exclude NULL or NaN", "[iceberg_planning]") {
	DuckDB database(nullptr);
	Connection connection(database);
	connection.BeginTransaction();
	IcebergTableSchema schema;
	auto column = make_uniq<IcebergColumnDefinition>();
	column->id = 17;
	column->name = "x";
	column->type = LogicalType::DOUBLE;
	column->required = false;
	schema.columns.push_back(std::move(column));
	IcebergTableMetadata metadata(IcebergTableMetadataSchemas {});
	IcebergDataManifestRef ref;
	ref.record_count = 1;
	ref.manifest_info.existing_files_count = 1;
	auto matches = [&](const string &predicate) {
		auto filters = Filters(*connection.context, LogicalType::STRUCT({{"x", LogicalType::DOUBLE}}), predicate);
		return IcebergFilePruner(*connection.context, metadata, schema, filters).ManifestMatchesFilter(ref);
	};
	CHECK(matches("x = 9"));
	auto &stats = ref.content_stats.emplace()[17];
	stats.lower_bound = Value::DOUBLE(2);
	stats.upper_bound = Value::DOUBLE(4);
	stats.null_value_count = 0;
	stats.nan_value_count = 0;
	for (auto tight : {optional<bool>(), optional<bool>(false), optional<bool>(true)}) {
		ref.tight_stats = tight;
		CHECK(matches("x = 4"));
		CHECK_FALSE(matches("x = 9"));
		CHECK(matches("x IS NULL") == !tight.value_or(false));
		CHECK(matches("x > 4") == !tight.value_or(false));
	}
	stats.nan_value_count.reset();
	stats.null_value_count.reset();
	CHECK(matches("x > 4"));
	CHECK(matches("x IS NULL"));
	// Bounds with a different physical type are unknown under this read schema.
	stats.lower_bound = Value(2);
	stats.upper_bound = Value(4);
	CHECK(matches("x = 9"));
	// The manifest tracks one file, which contains 50 rows of NULLs.
	stats.lower_bound = stats.upper_bound = Value();
	stats.value_count = stats.null_value_count = 50;
	CHECK_FALSE(matches("x IS NOT NULL"));
	CHECK(matches("x IS NULL"));
}

TEST_CASE("Iceberg data file batches preserve inheritance across batches and views", "[iceberg_planning]") {
	DuckDB database(nullptr);
	Connection connection(database);
	IcebergTableMetadata metadata(IcebergTableMetadataSchemas {});
	IcebergServerSideScanPlan plan;
	plan.data_manifests.emplace_back(
	    IcebergManifestFile("pruned.avro", 0, 1, IcebergManifest(0, IcebergManifestContentType::DATA, 1)));
	plan.data_manifests.back().GetOrCreateManifestEntries().resize(1);
	IcebergManifest manifest(3, IcebergManifestContentType::DATA, 17);
	manifest.first_row_id = 100;
	plan.data_manifests.emplace_back(IcebergManifestFile("manifest.avro", 0, 1, std::move(manifest)));
	auto &entries = plan.data_manifests.back().GetOrCreateManifestEntries();
	entries.resize(STANDARD_VECTOR_SIZE + 1);
	for (auto &entry : entries) {
		entry.status = IcebergManifestEntryStatusType::ADDED;
		entry.data_file.record_count = 2;
	}
	entries[0].status = IcebergManifestEntryStatusType::DELETED;
	entries[1].data_file.SetFirstRowId(20);
	entries[1].SetSequenceNumber(5);

	ServerSideScanPlanProvider provider(std::move(plan), metadata, *connection.context);
	auto create_view = [&] {
		IcebergDataFileScan scan;
		for (auto &source : provider.DataManifests()) {
			scan.manifests.emplace_back(source);
		}
		scan.matching_manifests = {false, true};
		return scan;
	};
	auto first = create_view();
	auto second = create_view();
	provider.StartDataManifestScan(first.matching_manifests, 0);
	for (auto view : {&first, &second}) {
		provider.GetDataFileBatch(*view);
		REQUIRE(view->files.size() == STANDARD_VECTOR_SIZE);
		REQUIRE_FALSE(view->files[0].is_live);
		REQUIRE_FALSE(view->files[0].sequence_number);
		REQUIRE(view->files[1].first_row_id == 20);
		REQUIRE(view->files[1].sequence_number == 5);
		REQUIRE(view->files[2].first_row_id == 100);
	}
	for (auto view : {&second, &first}) {
		provider.GetDataFileBatch(*view);
		REQUIRE(view->files.size() == 1);
		auto &last = view->files[0];
		REQUIRE(&last.file == &provider.DataManifests().back().GetManifestEntries().back().data_file);
		REQUIRE(last.is_live);
		REQUIRE(last.first_row_id == 100 + 2 * (STANDARD_VECTOR_SIZE - 2));
		REQUIRE(last.partition_spec_id == 3);
		REQUIRE(last.sequence_number == 17);
		provider.GetDataFileBatch(*view);
		REQUIRE(view->files.empty());
	}
}

TEST_CASE("Iceberg filtered views recompute delete predicates on a shared provider", "[iceberg_planning]") {
	PlanningTest test;
	Query(test.connection, "SET __iceberg_unsafe_enable_equality_deletes=true");
	Query(test.connection, "CREATE TABLE lake.default.t (id INTEGER) WITH "
	                       "('format-version'=2, 'commit.manifest-merge.enabled'='false')");
	for (idx_t i = 0; i < 3; i++) {
		Query(test.connection, "INSERT INTO lake.default.t SELECT range FROM range(1,11)");
	}
	Query(test.connection, "DELETE FROM lake.default.t WHERE id=2");
	Query(test.connection, "DELETE FROM lake.default.t WHERE id=8");
	auto bound = test.Bind();
	auto &base = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
	auto schema = LogicalType::STRUCT({{"id", LogicalType::INTEGER}});
	auto low = base.CreateView(Filters(*test.connection.context, schema, "id<=3"));
	vector<string> low_deletes;
	for (idx_t i = 0; i < 3; i++) {
		auto task = low->GetScanTask(i);
		REQUIRE(task);
		REQUIRE(task->delete_files.size() == 1);
		low_deletes.push_back(task->delete_files[0].file_path);
	}
	// Create the second view after the first has populated both positive and negative results.
	auto high = low->CreateView(Filters(*test.connection.context, schema, "id>=7"));
	for (idx_t i = 0; i < 3; i++) {
		auto task = high->GetScanTask(i);
		REQUIRE(task);
		REQUIRE(task->delete_files.size() == 1);
		REQUIRE(task->delete_files[0].file_path != low_deletes[i]);
		auto revisited = low->GetScanTask(i);
		REQUIRE(revisited);
		REQUIRE(revisited->delete_files.size() == 1);
		REQUIRE(revisited->delete_files[0].file_path == low_deletes[i]);
	}
}

namespace {

IcebergManifestEntry DeleteEntry(idx_t id, Value partition, optional<string> referenced = nullopt) {
	IcebergManifestEntry entry;
	entry.status = IcebergManifestEntryStatusType::ADDED;
	entry.data_file.content = IcebergManifestEntryContentType::POSITION_DELETES;
	entry.data_file.file_path = "shared.puffin";
	entry.data_file.content_offset = static_cast<int64_t>(id * 100);
	entry.data_file.file_format = "puffin";
	entry.data_file.record_count = 1;
	entry.data_file.file_size_in_bytes = 100;
	entry.data_file.partition_info = {{1000, std::move(partition)}};
	entry.data_file.referenced_data_file = std::move(referenced);
	return entry;
}

void SetFilePathBounds(IcebergDataFile &file, optional<string> lower, optional<string> upper) {
	if (lower) {
		file.lower_bounds[MultiFileReader::DELETE_FILE_PATH_FIELD_ID] = Value::BLOB_RAW(*lower);
	}
	if (upper) {
		file.upper_bounds[MultiFileReader::DELETE_FILE_PATH_FIELD_ID] = Value::BLOB_RAW(*upper);
	}
}

vector<idx_t> Candidates(const IcebergDeleteCandidateIndex &index, const IcebergDataFile &data, int32_t spec_id) {
	vector<idx_t> result;
	for (auto &bucket : index.Lookup(data.file_path, spec_id, IcebergFilePruner::PartitionValueMap(data))) {
		result.insert(result.end(), bucket.get().begin(), bucket.get().end());
	}
	std::sort(result.begin(), result.end());
	return result;
}

IcebergPartitionSpec PartitionSpec() {
	IcebergPartitionSpec spec(17);
	IcebergPartitionSpecField field;
	field.source_id = 1;
	field.partition_field_id = 1000;
	field.transform = IcebergTransform("identity");
	spec.fields.push_back(std::move(field));
	return spec;
}

} // namespace

TEST_CASE("Iceberg retires a position delete file only when all chunks reference one data file", "[iceberg_planning]") {
	PlanningTest test;
	auto &context = *test.connection.context;
	auto &fs = FileSystem::GetFileSystem(context);
	auto delete_path = fs.JoinPath(test.root, "positions.parquet");
	string last_target;
	vector<IcebergFileIdentity> superseded;
	SECTION("Single target across chunks") {
		last_target = "a.parquet";
		superseded.emplace_back(delete_path);
	}
	SECTION("The last row references another target") {
		last_target = "b.parquet";
	}
	const idx_t count = STANDARD_VECTOR_SIZE + 1;
	Query(test.connection, StringUtil::Format("COPY (SELECT CASE WHEN i = %llu THEN '%s' ELSE 'a.parquet' END AS "
	                                          "file_path, i AS pos FROM range(%llu) t(i) ORDER BY i) TO '%s' "
	                                          "(FORMAT PARQUET, FIELD_IDS {file_path: 2147483546, pos: 2147483545})",
	                                          count - 1, last_target, count, delete_path));
	IcebergDeleteFile file;
	file.file_path = delete_path;
	file.file_format = "parquet";
	file.file_size_in_bytes = fs.GetFileSize(*fs.OpenFile(delete_path, FileFlags::FILE_FLAGS_READ));
	file.record_count = count;
	IcebergTableMetadata metadata {IcebergTableMetadataSchemas {}};
	IcebergDeleteExecutionContext execution {context, fs, test.root, false, metadata};
	IcebergDeleteExecutionState state;
	Query(test.connection, "BEGIN");
	context.transaction.SetActiveQuery(DatabaseManager::Get(context).GetNewQueryNumber());
	auto plan = state.ProcessDeletes(execution, "a.parquet", {file});
	REQUIRE(plan.positional_deletes);
	auto positions = state.GetExistingPositionalDeleteData("a.parquet");
	REQUIRE(positions);
	REQUIRE(positions->source_files == superseded);
}

TEST_CASE("Iceberg Puffin validation requires an explicit reference even with equal bounds", "[iceberg_planning]") {
	DuckDB database(nullptr);
	Connection connection(database);
	auto &context = *connection.context;
	auto &fs = FileSystem::GetFileSystem(context);
	const string table_path = "unused";
	IcebergTableMetadata metadata {IcebergTableMetadataSchemas {}};
	metadata.iceberg_version = 3;
	IcebergDeleteExecutionContext execution {context, fs, table_path, false, metadata};
	auto file = DeleteEntry(0, Value(1)).data_file;
	SetFilePathBounds(file, "data.parquet", "data.parquet");
	IcebergDeleteScanEntry entry {IcebergDeleteFile(file), make_shared_ptr<IcebergDeleteFileLoadState>()};
	REQUIRE_THROWS_WITH(IcebergDeleteFileScanner::ScanFiles(execution, {entry}),
	                    Catch::Matchers::Contains("Puffin delete file is missing 'referenced_data_file'"));
}

TEST_CASE("Iceberg deletion vector blobs that are cut short or padded are refused", "[iceberg_planning]") {
	unordered_map<int32_t, roaring::Roaring> bitmaps;
	bitmaps.emplace(0, roaring::Roaring {1, 5, 9});
	bitmaps.emplace(1, roaring::Roaring {7});
	auto blob = IcebergDeletionVectorData::ToBlob(bitmaps);
	IcebergFileIdentity file("data.parquet");
	REQUIRE(IcebergDeletionVectorData::FromBlob(file, blob.data(), blob.size()));

	//! Refused with a query error, not one that invalidates the database
	auto refused = [&](vector<data_t> cut, bool fix_length) {
		if (fix_length && cut.size() >= 2 * sizeof(uint32_t)) {
			Store<uint32_t>(BSwap(static_cast<uint32_t>(cut.size() - 2 * sizeof(uint32_t))), cut.data());
		}
		try {
			IcebergDeletionVectorData::FromBlob(file, cut.data(), cut.size());
		} catch (InvalidInputException &) {
			return true;
		}
		return false;
	};
	for (idx_t length = 0; length < blob.size(); length++) {
		INFO("cut at " << length << " of " << blob.size() << " bytes");
		vector<data_t> cut(blob.begin(), blob.begin() + NumericCast<int64_t>(length));
		CHECK(refused(cut, false));
		//! With a matching length field the parser reaches the bitmaps
		CHECK(refused(cut, true));
	}

	//! Bytes between the bitmaps and the checksum
	blob.insert(blob.end() - sizeof(uint32_t), 4, data_t(0));
	Store<uint32_t>(BSwap(static_cast<uint32_t>(blob.size() - 2 * sizeof(uint32_t))), blob.data());
	REQUIRE_THROWS_WITH(IcebergDeletionVectorData::FromBlob(file, blob.data(), blob.size()),
	                    Catch::Matchers::Contains("4 bytes after its bitmaps"));
}

TEST_CASE("Iceberg deletion vectors keep exactly the rows they do not delete", "[iceberg_planning]") {
	const uint64_t key_size = uint64_t(1) << 32;
	auto data = make_shared_ptr<IcebergDeletionVectorData>(IcebergFileIdentity("data.parquet"));
	//! Runs, single positions and both ends of a bitmap, and a key with no bitmap between two that have one
	roaring::Roaring low;
	low.addRange(100, 200);
	for (uint32_t position : {0U, 2047U, 2048U, 4095U, 5000U, 0xFFFFFFFEU, 0xFFFFFFFFU}) {
		low.add(position);
	}
	//! Chunks with more deleted positions than Filter reads at once: all of them, and every other one
	const uint64_t dense_start = 10000;
	const uint64_t alternating_start = 20000;
	low.addRange(dense_start, dense_start + STANDARD_VECTOR_SIZE);
	for (uint64_t row = alternating_start; row < alternating_start + STANDARD_VECTOR_SIZE; row += 2) {
		low.add(static_cast<uint32_t>(row));
	}
	data->bitmaps.emplace(0, low);
	data->bitmaps.emplace(2, roaring::Roaring {0, 1, 3});
	auto deleted = [&](uint64_t row) {
		auto entry = data->bitmaps.find(static_cast<int32_t>(row >> 32));
		return entry != data->bitmaps.end() && entry->second.contains(static_cast<uint32_t>(row));
	};
	auto expected = [&](uint64_t start, idx_t count) {
		vector<idx_t> kept;
		for (idx_t i = 0; i < count; i++) {
			if (!deleted(start + i)) {
				kept.push_back(i);
			}
		}
		return kept;
	};
	auto filtered = [](DeleteFilter &filter, uint64_t start, idx_t count) {
		SelectionVector sel;
		auto kept_count = filter.Filter(static_cast<row_t>(start), count, sel);
		vector<idx_t> kept;
		for (idx_t i = 0; i < kept_count; i++) {
			kept.push_back(sel.get_index(i));
		}
		return kept;
	};

	vector<pair<uint64_t, idx_t>> ranges {{0, STANDARD_VECTOR_SIZE},
	                                      {STANDARD_VECTOR_SIZE, STANDARD_VECTOR_SIZE},
	                                      {90, 20},
	                                      {150, 10},
	                                      {4096, 1},
	                                      {5000, 1},
	                                      {6000, STANDARD_VECTOR_SIZE},
	                                      {dense_start, STANDARD_VECTOR_SIZE},
	                                      {dense_start - 100, STANDARD_VECTOR_SIZE},
	                                      {alternating_start, STANDARD_VECTOR_SIZE},
	                                      {alternating_start + 1, STANDARD_VECTOR_SIZE},
	                                      {key_size - 1000, STANDARD_VECTOR_SIZE},
	                                      {key_size - 1, 2},
	                                      {2 * key_size - 5, 10},
	                                      {2 * key_size + 2, 1},
	                                      {3 * key_size - 1, 2}};
	auto filter = data->ToFilter();
	for (auto &range : ranges) {
		INFO("rows " << range.first << " to " << range.first + range.second);
		REQUIRE(filtered(*filter, range.first, range.second) == expected(range.first, range.second));
	}
	REQUIRE(filtered(*filter, dense_start, STANDARD_VECTOR_SIZE).empty());
	REQUIRE(filtered(*filter, alternating_start, STANDARD_VECTOR_SIZE).size() == STANDARD_VECTOR_SIZE / 2);

	//! Threads that share one filter, as the threads scanning one data file do, each get their own rows
	vector<std::thread> threads;
	atomic<idx_t> mismatches {0};
	for (idx_t t = 0; t < 8; t++) {
		threads.emplace_back([&, t]() {
			for (idx_t round = 0; round < 200; round++) {
				for (idx_t r = 0; r < ranges.size(); r++) {
					auto &range = ranges[(r + t) % ranges.size()];
					if (filtered(*filter, range.first, range.second) != expected(range.first, range.second)) {
						mismatches++;
					}
				}
			}
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	REQUIRE(mismatches.load() == 0);
}

TEST_CASE("Iceberg delete candidate buckets preserve paths partitions and conservative fallbacks",
          "[iceberg_planning]") {
	DuckDB database(nullptr);
	Connection connection(database);
	auto &context = *connection.context;
	auto spec = PartitionSpec();
	vector<IcebergManifestEntry> entries;
	entries.push_back(DeleteEntry(0, Value::DOUBLE(1), "original.parquet"));
	entries.push_back(DeleteEntry(1, Value::DOUBLE(1), "original.parquet"));
	entries.push_back(DeleteEntry(2, Value::DOUBLE(1), "other.parquet"));
	entries.push_back(DeleteEntry(3, Value::DOUBLE(1)));
	entries.push_back(DeleteEntry(4, Value::DOUBLE(2)));
	entries.push_back(DeleteEntry(5, Value(LogicalType::DOUBLE)));
	entries.push_back(DeleteEntry(6, Value::DOUBLE(std::numeric_limits<double>::quiet_NaN())));
	entries.push_back(DeleteEntry(7, Value::DOUBLE(-0.0)));
	entries.push_back(DeleteEntry(8, Value::DOUBLE(1)));
	entries.back().status = IcebergManifestEntryStatusType::DELETED;
	entries.push_back(DeleteEntry(9, Value::DOUBLE(1)));
	entries.back().data_file.partition_info.clear();
	entries.push_back(DeleteEntry(10, Value::INTEGER(1))); // unlike numeric types can compare equal
	entries[3].data_file.content = IcebergManifestEntryContentType::EQUALITY_DELETES;
	// Equal file_path bounds name the one data file a position delete file references.
	entries.push_back(DeleteEntry(11, Value::DOUBLE(1)));
	SetFilePathBounds(entries.back().data_file, "original.parquet", "original.parquet");
	entries.push_back(DeleteEntry(12, Value::DOUBLE(1)));
	SetFilePathBounds(entries.back().data_file, "other.parquet", "other.parquet");
	// A range of paths, a one-sided bound, or bounds on an equality delete name no data file.
	entries.push_back(DeleteEntry(13, Value::DOUBLE(1)));
	SetFilePathBounds(entries.back().data_file, "other.parquet", "zzz.parquet");
	entries.push_back(DeleteEntry(14, Value::DOUBLE(1)));
	SetFilePathBounds(entries.back().data_file, "other.parquet", nullopt);
	entries.push_back(DeleteEntry(15, Value::DOUBLE(1)));
	SetFilePathBounds(entries.back().data_file, nullopt, "other.parquet");
	entries.push_back(DeleteEntry(16, Value::DOUBLE(1)));
	SetFilePathBounds(entries.back().data_file, "other.parquet", "other.parquet");
	entries.back().data_file.content = IcebergManifestEntryContentType::EQUALITY_DELETES;
	// A NULL bound is not a path, whatever the other bound names.
	entries.push_back(DeleteEntry(17, Value::DOUBLE(1)));
	SetFilePathBounds(entries.back().data_file, nullopt, "other.parquet");
	entries.back().data_file.lower_bounds[MultiFileReader::DELETE_FILE_PATH_FIELD_ID] = Value(LogicalType::BLOB);
	entries.push_back(DeleteEntry(18, Value::DOUBLE(1)));
	SetFilePathBounds(entries.back().data_file, "other.parquet", nullopt);
	entries.back().data_file.upper_bounds[MultiFileReader::DELETE_FILE_PATH_FIELD_ID] = Value(LogicalType::BLOB);
	IcebergDeleteCandidateIndex index(context, std::move(entries), spec);
	auto data = DeleteEntry(0, Value::DOUBLE(1)).data_file;
	data.file_path = "original.parquet";
	REQUIRE(Candidates(index, data, 17) == vector<idx_t> {0, 1, 3, 9, 10, 11, 13, 14, 15, 16, 17, 18});
	REQUIRE(index.Entries()[0].data_file.content_offset != index.Entries()[1].data_file.content_offset);
	// Only the original path participates in reference matching, even if a scan resolves a moved path.
	data.file_path = "resolved/original.parquet";
	REQUIRE(Candidates(index, data, 17) == vector<idx_t> {3, 9, 10, 13, 14, 15, 16, 17, 18});
	data.partition_info[0].value = Value(LogicalType::INTEGER);
	REQUIRE(Candidates(index, data, 17) == vector<idx_t> {5, 9, 10});
	data.partition_info[0].value = Value::DOUBLE(-std::numeric_limits<double>::quiet_NaN());
	REQUIRE(Candidates(index, data, 17) == vector<idx_t> {6, 9, 10});
	data.partition_info[0].value = Value::DOUBLE(0.0);
	REQUIRE(Candidates(index, data, 17) == vector<idx_t> {7, 9, 10});
	REQUIRE(Candidates(index, data, 18).empty());
	// Different types or missing fields cannot safely narrow the unreferenced bucket.
	data.partition_info[0].value = Value::INTEGER(1);
	REQUIRE(Candidates(index, data, 17) == vector<idx_t> {3, 4, 5, 6, 7, 9, 10, 13, 14, 15, 16, 17, 18});
	data.partition_info.clear();
	REQUIRE(Candidates(index, data, 17) == vector<idx_t> {3, 4, 5, 6, 7, 9, 10, 13, 14, 15, 16, 17, 18});

	IcebergDeleteCandidateIndex global(context, {DeleteEntry(0, Value::INTEGER(1)), DeleteEntry(1, Value::INTEGER(2))},
	                                   IcebergPartitionSpec(0));
	REQUIRE(Candidates(global, data, 18) == vector<idx_t> {0, 1});
	// A spec consisting entirely of void transforms is also global.
	spec.fields[0].transform = IcebergTransform("void");
	IcebergDeleteCandidateIndex void_spec(context, {DeleteEntry(0, Value())}, spec);
	REQUIRE(Candidates(void_spec, data, 18) == vector<idx_t> {0});

	spec = PartitionSpec();
	auto second_field = spec.fields[0];
	second_field.partition_field_id = 1001;
	spec.fields.push_back(second_field);
	auto first = DeleteEntry(0, Value::DOUBLE(1));
	first.data_file.partition_info.push_back({1001, Value("a")});
	auto second = DeleteEntry(1, Value::DOUBLE(1));
	second.data_file.partition_info.insert(second.data_file.partition_info.begin(), {1001, Value("b")});
	IcebergDeleteCandidateIndex composite(context, {first, second}, spec);
	data.partition_info = {{1001, Value("b")}, {1000, Value::DOUBLE(1)}, {9999, Value(42)}};
	REQUIRE(Candidates(composite, data, 17) == vector<idx_t> {1});
	data.partition_info[0].value = Value("c");
	REQUIRE(Candidates(composite, data, 17).empty());

	// Even NULL entries in unsupported logical types must stay conservative.
	spec = PartitionSpec();
	auto list = Value::LIST(LogicalType::INTEGER, {Value(1)});
	IcebergDeleteCandidateIndex unsupported(context, {DeleteEntry(0, Value(list.type())), DeleteEntry(1, list)}, spec);
	data.partition_info = {{1000, Value(list.type())}};
	REQUIRE(Candidates(unsupported, data, 17) == vector<idx_t> {0, 1});

	// No entry has a value in a column that stayed untyped, so there only a NULL can match.
	IcebergDeleteCandidateIndex untyped(context, {DeleteEntry(0, Value()), DeleteEntry(1, Value())}, spec);
	data.partition_info = {{1000, Value::DOUBLE(1)}};
	REQUIRE(Candidates(untyped, data, 17).empty());
	data.partition_info = {{1000, Value(LogicalType::DOUBLE)}};
	REQUIRE(Candidates(untyped, data, 17) == vector<idx_t> {0, 1});
	data.partition_info.clear();
	REQUIRE(Candidates(untyped, data, 17) == vector<idx_t> {0, 1});
	// A typed column does not hide an untyped one.
	spec.fields.push_back(second_field);
	auto half_typed = DeleteEntry(0, Value::DOUBLE(1));
	half_typed.data_file.partition_info.push_back({1001, Value()});
	IcebergDeleteCandidateIndex half_untyped(context, {half_typed}, spec);
	data.partition_info = {{1000, Value::DOUBLE(1)}, {1001, Value("b")}};
	REQUIRE(Candidates(half_untyped, data, 17).empty());
	data.partition_info[1].value = Value(LogicalType::VARCHAR);
	REQUIRE(Candidates(half_untyped, data, 17) == vector<idx_t> {0});
}

TEST_CASE("Iceberg partition groups retain duplicate entries across growth and concurrent lookups",
          "[iceberg_planning]") {
	DuckDB database(nullptr);
	Connection connection(database);
	auto spec = PartitionSpec();
	for (uint64_t field_id : {1001, 1002}) {
		auto field = spec.fields[0];
		field.partition_field_id = field_id;
		spec.fields.push_back(field);
	}
	// More groups than one vector and the initial hash capacity; duplicate keys
	// are inserted again after growth. The last column stays SQLNULL throughout.
	constexpr idx_t group_count = 5000;
	auto entry_for = [](idx_t id) {
		auto entry = DeleteEntry(id, id % 11 ? Value::BIGINT(id) : Value());
		entry.data_file.partition_info.push_back({1001, Value(string(80, 'x') + std::to_string(id))});
		entry.data_file.partition_info.push_back({1002, Value()});
		return entry;
	};
	vector<IcebergManifestEntry> entries;
	for (idx_t pass = 0; pass < 2; pass++) {
		for (idx_t i = 0; i < group_count; i++) {
			auto entry = entry_for(i);
			entry.data_file.content_offset = static_cast<int64_t>((pass * group_count + i) * 100);
			entries.push_back(std::move(entry));
		}
	}
	IcebergDeleteCandidateIndex index(*connection.context, std::move(entries), spec);
	std::promise<void> start;
	auto ready = start.get_future().share();
	vector<std::future<bool>> workers;
	for (idx_t worker = 0; worker < 8; worker++) {
		workers.push_back(std::async(std::launch::async, [&, worker] {
			ready.wait();
			for (idx_t i = worker; i < group_count; i += 8) {
				auto data = entry_for(i).data_file;
				if (Candidates(index, data, spec.spec_id) != vector<idx_t> {i, group_count + i}) {
					return false;
				}
			}
			return Candidates(index, entry_for(group_count).data_file, spec.spec_id).empty();
		}));
	}
	start.set_value();
	for (auto &worker : workers) {
		REQUIRE(worker.get());
	}
	REQUIRE(index.Entries()[0].data_file.content_offset != index.Entries()[group_count].data_file.content_offset);
}

TEST_CASE("Iceberg partition groups preserve typed equality and boundary values", "[iceberg_planning]") {
	DuckDB database(nullptr);
	Connection connection(database);
	vector<vector<Value>> cases {
	    {Value::BOOLEAN(false), Value::BOOLEAN(true)},
	    {Value::INTEGER(NumericLimits<int32_t>::Minimum()), Value::INTEGER(NumericLimits<int32_t>::Maximum())},
	    {Value::BIGINT(NumericLimits<int64_t>::Minimum()), Value::BIGINT(NumericLimits<int64_t>::Maximum())},
	    {Value::FLOAT(-0.0f), Value::FLOAT(0.0f), Value::FLOAT(std::numeric_limits<float>::quiet_NaN()),
	     Value::FLOAT(-std::numeric_limits<float>::quiet_NaN()), Value::FLOAT(std::numeric_limits<float>::infinity()),
	     Value::FLOAT(-std::numeric_limits<float>::infinity())},
	    {Value::DOUBLE(-0.0), Value::DOUBLE(0.0), Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()),
	     Value::DOUBLE(-std::numeric_limits<double>::quiet_NaN()),
	     Value::DOUBLE(std::numeric_limits<double>::infinity()),
	     Value::DOUBLE(-std::numeric_limits<double>::infinity())},
	    {Value::DATE(1969, 12, 31), Value::DATE(1970, 1, 1)},
	    {Value::TIME(0, 0, 0, 0), Value::TIME(23, 59, 59, 999999)},
	    {Value::TIMESTAMP(timestamp_t(-1)), Value::TIMESTAMP(timestamp_t(1))},
	    {Value::TIMESTAMPTZ(timestamp_tz_t(-1)), Value::TIMESTAMPTZ(timestamp_tz_t(1))},
	    {Value::TIMESTAMPNS(timestamp_ns_t(-1)), Value::TIMESTAMPNS(timestamp_ns_t(1))},
	    {Value(""), Value(string(80, 'x')), Value(string(79, 'x') + "y")},
	    {Value::BLOB_RAW(string("a\0b", 3)), Value::BLOB_RAW(string("a\0c", 3)), Value::BLOB_RAW(string())},
	    {Value::UUID("00000000-0000-0000-0000-000000000000"), Value::UUID("ffffffff-ffff-ffff-ffff-ffffffffffff")}};
	// Exercise every physical decimal width, including values beyond int64.
	for (auto width : {4, 9, 18, 38}) {
		auto type = LogicalType::DECIMAL(width, 2);
		auto literal = string(width - 2, '9') + ".99";
		cases.push_back({Value(literal).DefaultCastAs(type), Value("-" + literal).DefaultCastAs(type)});
	}
	for (auto &values : cases) {
		INFO(values[0].type().ToString());
		// Discover the type after an initially untyped NULL; retain duplicate keys.
		vector<IcebergManifestEntry> entries {DeleteEntry(0, Value())};
		for (auto &value : values) {
			entries.push_back(DeleteEntry(entries.size(), value));
			entries.push_back(DeleteEntry(entries.size(), value));
		}
		entries.push_back(DeleteEntry(entries.size(), values[0]));
		entries.back().status = IcebergManifestEntryStatusType::DELETED;
		IcebergDeleteCandidateIndex index(*connection.context, std::move(entries), PartitionSpec());
		values.push_back(Value(values[0].type()));
		for (auto &value : values) {
			auto data = DeleteEntry(0, value).data_file;
			vector<idx_t> expected;
			for (idx_t i = 0; i < index.Entries().size(); i++) {
				auto &entry = index.Entries()[i];
				if (entry.status != IcebergManifestEntryStatusType::DELETED &&
				    Value::NotDistinctFrom(entry.data_file.partition_info[0].value, value)) {
					expected.push_back(i);
				}
			}
			REQUIRE_FALSE(expected.empty());
			REQUIRE(Candidates(index, data, 17) == expected);
		}
	}
}

TEST_CASE("Iceberg indexed candidates agree with exhaustive delete applicability", "[iceberg_planning]") {
	PlanningTest test;
	Query(test.connection, "CREATE TABLE lake.default.t (part DOUBLE)");
	auto bound = test.Bind();
	auto &base = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
	auto metadata = base.GetMetadata().Copy();
	auto spec = PartitionSpec();
	metadata.partition_specs.emplace(spec.spec_id, spec);
	metadata.partition_specs.emplace(18, IcebergPartitionSpec(18));
	metadata.partition_specs.emplace(19, spec).first->second.spec_id = 19;
	IcebergTableFilters filters;
	IcebergFilePruner pruner(*test.connection.context, metadata, base.GetSchema(), filters);
	vector<Value> values {Value::DOUBLE(1),           Value::DOUBLE(2),
	                      Value(LogicalType::DOUBLE), Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()),
	                      Value::DOUBLE(-0.0),        Value::INTEGER(1)};
	for (auto delete_spec_id : {0, 17, 18, 19}) {
		vector<IcebergManifestEntry> entries;
		for (auto &value : values) {
			for (auto content : {IcebergManifestEntryContentType::POSITION_DELETES,
			                     IcebergManifestEntryContentType::EQUALITY_DELETES}) {
				// Spec 19: only the entries that name a data file have a value, so the index column stays untyped.
				auto entry = DeleteEntry(entries.size(), delete_spec_id == 19 ? Value(LogicalType::DOUBLE) : value);
				entry.data_file.content = content;
				entry.data_file.file_format = "parquet";
				entry.data_file.equality_ids = {1}; // missing bounds must stay conservative
				entries.push_back(entry);
				for (auto bounded_path : {"data.parquet", "other.parquet"}) {
					auto bounded = entry;
					SetFilePathBounds(bounded.data_file, string(bounded_path), string(bounded_path));
					entries.push_back(std::move(bounded));
				}
				entry.data_file.referenced_data_file = "data.parquet";
				entry.data_file.partition_info[0].value = value;
				entries.push_back(std::move(entry));
			}
		}
		IcebergDeleteCandidateIndex index(*test.connection.context, std::move(entries),
		                                  metadata.partition_specs.at(delete_spec_id));
		for (auto data_spec_id : {0, 17, 18, 19}) {
			for (auto &value : values) {
				auto data_entry = DeleteEntry(0, value);
				data_entry.data_file.file_path = "data.parquet";
				data_entry.data_file.content = IcebergManifestEntryContentType::DATA;
				for (auto sequence : {4, 5, 6}) {
					IcebergManifest data_manifest(data_spec_id, IcebergManifestContentType::DATA, sequence);
					IcebergManifest delete_manifest(delete_spec_id, IcebergManifestContentType::DELETE, 5);
					vector<idx_t> exhaustive;
					vector<idx_t> indexed;
					auto applies = [&](idx_t idx) {
						IcebergEqualityDeleteBounds bounds;
						return pruner.DeleteFileMatchesDataFile(
						    index.Entries()[idx].data_file, delete_spec_id,
						    index.Entries()[idx].TryGetSequenceNumber(delete_manifest), data_entry.data_file,
						    data_spec_id, data_entry.TryGetSequenceNumber(data_manifest),
						    IcebergFilePruner::PartitionValueMap(data_entry.data_file), &bounds);
					};
					for (idx_t i = 0; i < index.Entries().size(); i++) {
						if (applies(i)) {
							exhaustive.push_back(i);
						}
					}
					for (auto i : Candidates(index, data_entry.data_file, data_spec_id)) {
						if (applies(i)) {
							indexed.push_back(i);
						}
					}
					REQUIRE(indexed == exhaustive);
				}
			}
		}
	}
}

TEST_CASE("All-NULL equality deletes require evidence before pruning a data file without bounds",
          "[iceberg_planning]") {
	PlanningTest test;
	Query(test.connection, "CREATE TABLE lake.default.t (group_id INTEGER, id INTEGER)");
	auto bound = test.Bind();
	auto &planner = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
	auto &schema = planner.GetSchema();
	auto field_id = schema.columns[1]->id;
	IcebergTableFilters filters;
	IcebergFilePruner pruner(*test.connection.context, planner.GetMetadata(), schema, filters);
	IcebergManifest data_manifest(0, IcebergManifestContentType::DATA, 1);
	IcebergManifest delete_manifest(0, IcebergManifestContentType::DELETE, 2);
	IcebergManifestEntry data_entry, delete_entry;
	data_entry.status = delete_entry.status = IcebergManifestEntryStatusType::ADDED;
	data_entry.data_file.content = IcebergManifestEntryContentType::DATA;
	delete_entry.data_file.content = IcebergManifestEntryContentType::EQUALITY_DELETES;
	// No metrics for the first equality key. The second key can still rule out a match.
	delete_entry.data_file.equality_ids = {schema.columns[0]->id, field_id};
	delete_entry.data_file.record_count = 2;
	delete_entry.data_file.null_value_counts[field_id] = 2;
	delete_entry.data_file.value_counts[field_id] = 2;
	data_entry.data_file.record_count = 3;
	data_entry.data_file.value_counts[field_id] = 3;
	IcebergEqualityDeleteBounds bounds;
	auto applies = [&] {
		return pruner.DeleteFileMatchesDataFile(delete_entry.data_file, delete_manifest.partition_spec_id,
		                                        delete_entry.TryGetSequenceNumber(delete_manifest),
		                                        data_entry.data_file, data_manifest.partition_spec_id,
		                                        data_entry.TryGetSequenceNumber(data_manifest), {}, &bounds);
	};
	REQUIRE(applies()); // Missing null counts allow a match.
	data_entry.data_file.null_value_counts[field_id] = 1;
	REQUIRE(applies());
	data_entry.data_file.null_value_counts[field_id] = 0;
	REQUIRE_FALSE(applies());
}

TEST_CASE("Iceberg deletes distinguish signed zeros in floating-point partitions", "[iceberg_planning]") {
	PlanningTest test;
	Query(test.connection, "CREATE TABLE lake.default.t (part DOUBLE)");
	auto bound = test.Bind();
	auto &base = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
	auto metadata = base.GetMetadata().Copy();
	auto spec = PartitionSpec();
	metadata.partition_specs.emplace(spec.spec_id, spec);
	IcebergTableFilters filters;
	IcebergFilePruner pruner(*test.connection.context, metadata, base.GetSchema(), filters);
	IcebergManifest delete_manifest(spec.spec_id, IcebergManifestContentType::DELETE, 2);
	IcebergManifest data_manifest(spec.spec_id, IcebergManifestContentType::DATA, 1);

	auto applies = [&](const Value &delete_value, const Value &data_value) {
		auto delete_entry = DeleteEntry(0, delete_value);
		delete_entry.data_file.content = IcebergManifestEntryContentType::EQUALITY_DELETES;
		auto data_entry = DeleteEntry(0, data_value);
		data_entry.data_file.content = IcebergManifestEntryContentType::DATA;
		IcebergEqualityDeleteBounds bounds;
		return pruner.DeleteFileMatchesDataFile(delete_entry.data_file, delete_manifest.partition_spec_id,
		                                        delete_entry.TryGetSequenceNumber(delete_manifest),
		                                        data_entry.data_file, data_manifest.partition_spec_id,
		                                        data_entry.TryGetSequenceNumber(data_manifest),
		                                        IcebergFilePruner::PartitionValueMap(data_entry.data_file), &bounds);
	};
	for (auto type_id : {LogicalTypeId::FLOAT, LogicalTypeId::DOUBLE}) {
		const LogicalType type(type_id);
		INFO(type.ToString());
		auto positive_zero = Value::DOUBLE(0.0).DefaultCastAs(type);
		auto negative_zero = Value::DOUBLE(-0.0).DefaultCastAs(type);
		auto nan = Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()).DefaultCastAs(type);
		auto negative_nan = Value::DOUBLE(-std::numeric_limits<double>::quiet_NaN()).DefaultCastAs(type);
		REQUIRE_FALSE(applies(positive_zero, negative_zero));
		REQUIRE_FALSE(applies(negative_zero, positive_zero));
		REQUIRE(applies(positive_zero, positive_zero));
		REQUIRE(applies(negative_zero, negative_zero));
		REQUIRE(applies(nan, negative_nan));
	}
}

TEST_CASE("Iceberg server predicates preserve SQL comparisons with either sign of zero", "[iceberg_planning]") {
	auto json = [](const rest_api_objects::Predicate &predicate) {
		JSONWriter writer;
		writer.SetRoot(predicate.ToJSON(writer));
		auto text = writer.ToString();
		return JSONDocument::Parse(text.data(), text.size());
	};
	for (auto &type : vector<LogicalType> {LogicalType::FLOAT, LogicalType::DOUBLE}) {
		for (auto number : {0.0, -0.0}) {
			auto zero = Value::DOUBLE(number).DefaultCastAs(type);
			CAPTURE(type.ToString(), zero.ToString());
			for (auto op : {ExpressionType::COMPARE_EQUAL, ExpressionType::COMPARE_NOTEQUAL,
			                ExpressionType::COMPARE_LESSTHAN, ExpressionType::COMPARE_LESSTHANOREQUALTO,
			                ExpressionType::COMPARE_GREATERTHAN, ExpressionType::COMPARE_GREATERTHANOREQUALTO}) {
				auto filter = ExpressionFilter::CreateComparisonFilter(op, zero);
				INFO(filter->ToString("p"));
				auto converted = IcebergExpression::TryConvertFilter(*filter->expr, "p");
				REQUIRE(converted);
				auto doc = json(*converted);
				auto root = doc->GetRoot();
				if (op == ExpressionType::COMPARE_EQUAL || op == ExpressionType::COMPARE_NOTEQUAL) {
					REQUIRE(root.GetMember("type").GetString() ==
					        (op == ExpressionType::COMPARE_EQUAL ? "in" : "not-in"));
					vector<bool> signs;
					root.GetMember("values").IterateArray([&](JSONValue value) {
						REQUIRE(value.GetNumber() == 0);
						signs.push_back(std::signbit(value.GetNumber()));
					});
					std::sort(signs.begin(), signs.end());
					CHECK(signs == vector<bool> {false, true});
				} else {
					auto value = root.GetMember("value").GetNumber();
					CHECK(value == 0);
					CHECK(std::signbit(value) == (op == ExpressionType::COMPARE_LESSTHAN ||
					                              op == ExpressionType::COMPARE_GREATERTHANOREQUALTO));
				}
			}
			auto other = Value::DOUBLE(2.5).DefaultCastAs(type);
			auto set = IcebergExpression::SetExpression("in", "p", {zero, other, zero});
			REQUIRE(set);
			auto doc = json(*set);
			vector<string> members;
			doc->GetRoot().GetMember("values").IterateArray(
			    [&](JSONValue value) { members.push_back(Value::DOUBLE(value.GetNumber()).ToString()); });
			std::sort(members.begin(), members.end());
			CHECK(members == vector<string> {"-0.0", "0.0", "2.5"});
			// Never send a partially converted set if a later literal is unsupported.
			auto null_value = Value(type);
			CHECK_FALSE(IcebergExpression::SetExpression("in", "p", {zero, null_value}));
		}
	}
}

TEST_CASE("Iceberg concurrent filtered views share completed indexes without sharing predicates",
          "[iceberg_planning]") {
	PlanningTest test;
	Query(test.connection, "SET __iceberg_unsafe_enable_equality_deletes=true");
	Query(test.connection, "CREATE TABLE lake.default.t (id INTEGER) WITH "
	                       "('format-version'=2, 'commit.manifest-merge.enabled'='false')");
	for (idx_t i = 0; i < 4; i++) {
		Query(test.connection, "INSERT INTO lake.default.t SELECT range FROM range(1,11)");
	}
	Query(test.connection, "DELETE FROM lake.default.t WHERE id=2");
	Query(test.connection, "DELETE FROM lake.default.t WHERE id=8");
	auto bound = test.Bind();
	auto &base = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
	auto schema = LogicalType::STRUCT({{"id", LogicalType::INTEGER}});
	auto low = base.CreateView(Filters(*test.connection.context, schema, "id<=3"));
	auto high = base.CreateView(Filters(*test.connection.context, schema, "id>=7"));
	std::promise<void> start;
	auto ready = start.get_future().share();
	vector<std::future<vector<string>>> workers;
	for (idx_t worker = 0; worker < 8; worker++) {
		workers.push_back(std::async(std::launch::async, [&, worker] {
			ready.wait();
			vector<string> deletes;
			auto &view = worker % 2 ? *high : *low;
			for (idx_t i = 0; i < 40; i++) {
				auto task = view.GetScanTask(i % 4);
				if (!task || task->delete_files.size() != 1) {
					throw InternalException("Concurrent view returned incorrect delete candidates");
				}
				deletes.push_back(task->delete_files[0].file_path);
			}
			return deletes;
		}));
	}
	start.set_value();
	vector<vector<string>> results;
	for (auto &worker : workers) {
		results.push_back(worker.get());
	}
	REQUIRE(results[0][0] != results[1][0]);
	for (idx_t i = 0; i < results.size(); i++) {
		for (auto &path : results[i]) {
			REQUIRE(path == results[i % 2][0]);
		}
	}
}

namespace {

class GatedManifestFileSystem : public LocalFileSystem {
public:
	GatedManifestFileSystem(string path_p, int failure_p) : path(std::move(path_p)), failure(failure_p) {
	}
	string GetName() const override {
		return "GatedManifestFileSystem";
	}
	bool CanHandleFile(const string &file) override {
		return file == path;
	}
	unique_ptr<FileHandle> OpenFile(Context &context, const string &file, FileOpenFlags flags) override {
		unique_lock<mutex> guard(lock);
		opens++;
		entered = true;
		cv.notify_all();
		if (!cv.wait_for(guard, std::chrono::seconds(30), [&] { return released; })) {
			throw IOException("Timed out waiting for manifest test gate");
		}
		if (failure == 1) {
			throw IOException("Injected delete manifest read failure");
		}
		if (failure == 2) {
			throw InterruptException();
		}
		return LocalFileSystem::OpenFile(context, file, flags);
	}
	bool WaitForReader() {
		unique_lock<mutex> guard(lock);
		return cv.wait_for(guard, std::chrono::seconds(10), [&] { return entered; });
	}
	void Release() {
		lock_guard<mutex> guard(lock);
		released = true;
		cv.notify_all();
	}
	idx_t OpenCount() {
		lock_guard<mutex> guard(lock);
		return opens;
	}

private:
	string path;
	int failure;
	mutex lock;
	std::condition_variable cv;
	bool entered = false;
	bool released = false;
	idx_t opens = 0;
};

//! Holds every open of one of the given files until a second one overlaps it, and records the overlap.
//! Once an open has waited in vain the gate stays open, so a serial reader still finishes.
class OverlappingOpensFileSystem : public LocalFileSystem {
public:
	explicit OverlappingOpensFileSystem(unordered_set<string> paths_p) : paths(std::move(paths_p)) {
	}
	string GetName() const override {
		return "OverlappingOpensFileSystem";
	}
	bool CanHandleFile(const string &file) override {
		return paths.count(file) > 0;
	}
	unique_ptr<FileHandle> OpenFile(Context &context, const string &file, FileOpenFlags flags) override {
		{
			unique_lock<mutex> guard(lock);
			active++;
			max_active = MaxValue(max_active, active);
			cv.notify_all();
			if (!gave_up && !cv.wait_for(guard, std::chrono::seconds(10), [&] { return max_active > 1 || gave_up; })) {
				gave_up = true;
				cv.notify_all();
			}
			active--;
		}
		return LocalFileSystem::OpenFile(context, file, flags);
	}
	idx_t MaxOverlappingOpens() {
		lock_guard<mutex> guard(lock);
		return max_active;
	}

private:
	unordered_set<string> paths;
	mutex lock;
	std::condition_variable cv;
	idx_t active = 0;
	idx_t max_active = 0;
	bool gave_up = false;
};

//! Fails every open of one file, and lets a test wait until that happened.
class FailingManifestFileSystem : public LocalFileSystem {
public:
	explicit FailingManifestFileSystem(string path_p) : path(std::move(path_p)) {
	}
	string GetName() const override {
		return "FailingManifestFileSystem";
	}
	bool CanHandleFile(const string &file) override {
		return file == path;
	}
	unique_ptr<FileHandle> OpenFile(Context &context, const string &file, FileOpenFlags flags) override {
		{
			lock_guard<mutex> guard(lock);
			opened = true;
		}
		cv.notify_all();
		throw IOException("Injected delete manifest read failure");
	}
	bool WaitForOpen() {
		unique_lock<mutex> guard(lock);
		return cv.wait_for(guard, std::chrono::seconds(10), [&] { return opened; });
	}
	bool WasOpened() {
		lock_guard<mutex> guard(lock);
		return opened;
	}

private:
	string path;
	mutex lock;
	std::condition_variable cv;
	bool opened = false;
};
} // namespace

TEST_CASE("Iceberg overlapping lazy delete loads publish atomically and propagate failures", "[iceberg_planning]") {
	int failure = 0;
	SECTION("Completed indexes are shared") {
		failure = 0;
	}
	SECTION("I/O failure reaches the owner and waiter") {
		failure = 1;
	}
	SECTION("Cancellation reaches the owner and waiter") {
		failure = 2;
	}
	PlanningTest test;
	Query(test.connection, "SET threads=1");
	Query(test.connection, "SET enable_external_file_cache=false");
	Query(test.connection, "SET iceberg_enable_manifest_cache=false");
	Query(test.connection, "CREATE TABLE lake.default.t (id INTEGER) WITH "
	                       "('format-version'=3, 'commit.manifest-merge.enabled'='false')");
	Query(test.connection, "INSERT INTO lake.default.t SELECT range FROM range(10)");
	Query(test.connection, "INSERT INTO lake.default.t SELECT range FROM range(10,20)");
	Query(test.connection, "DELETE FROM lake.default.t WHERE id=1");
	Query(test.connection, "DELETE FROM lake.default.t WHERE id=12");
	auto bound = test.Bind();
	Query(test.connection, "SET iceberg_enable_manifest_cache=true");
	auto &base = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
	auto &fs = FileSystem::GetFileSystem(*test.connection.context);
	IcebergScanPlanContext context {
	    *test.connection.context, fs,     base.GetPath(), base.GetOptions(), base.GetSnapshot(), base.GetMetadata(),
	    base.GetSchema(),         nullptr};
	annotated_mutex planning_lock;
	shared_ptr<const IcebergDeleteCandidateIndex> retained;
	{
		IcebergManifestStore store(planning_lock, context);
		string gated_path;
		{
			annotated_lock_guard<annotated_mutex> guard(store.lock);
			store.LoadManifestList();
			REQUIRE(store.DeleteManifests().size() == 2);
			gated_path = store.DeleteManifests()[1].GetFile().manifest_path;
		}
		auto gated = make_uniq<GatedManifestFileSystem>(gated_path, failure);
		auto &gate = *gated;
		FileSystem::GetFileSystem(*test.database.instance).RegisterSubSystem(std::move(gated));
		auto read = [&](vector<idx_t> indexes) {
			try {
				store.ReadDeleteManifests(indexes, 0);
				return string();
			} catch (std::exception &ex) {
				return string(ex.what());
			}
		};
		auto owner = std::async(std::launch::async, [&] { return read({0, 1}); });
		auto entered = gate.WaitForReader();
		auto owner_count = IcebergManifestStoreTest::LoadOwners(store, 0);
		auto waiter = std::async(std::launch::async, [&] { return read({0}); });
		auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
		while (IcebergManifestStoreTest::LoadOwners(store, 0) <= owner_count &&
		       std::chrono::steady_clock::now() < deadline) {
			std::this_thread::yield();
		}
		auto registered = IcebergManifestStoreTest::LoadOwners(store, 0) > owner_count;
		bool partial_index = false;
		{
			// Acquiring this while I/O is blocked also proves that the owner released
			// the planning lock. Neither entry set may be published at this point.
			annotated_lock_guard<annotated_mutex> guard(store.lock);
			try {
				store.GetDeleteIndexes({0});
				partial_index = true;
			} catch (InternalException &) {
			}
		}
		// Always unblock before assertions or future destruction, including on failure.
		gate.Release();
		auto owner_error = owner.get();
		auto waiter_error = waiter.get();
		INFO(owner_error);
		REQUIRE(entered);
		REQUIRE(registered);
		REQUIRE_FALSE(partial_index);
		REQUIRE(owner_error == waiter_error);
		REQUIRE(gate.OpenCount() == 1);
		if (failure) {
			REQUIRE_FALSE(owner_error.empty());
			REQUIRE(read({0, 1}) == owner_error);
			annotated_lock_guard<annotated_mutex> guard(store.lock);
			REQUIRE_THROWS(store.GetDeleteIndexes({0, 1}));
		} else {
			REQUIRE(owner_error.empty());
			REQUIRE(read({0, 1}).empty());
			annotated_lock_guard<annotated_mutex> guard(store.lock);
			auto indexes = store.GetDeleteIndexes({0, 1});
			REQUIRE(indexes.size() == 2);
			REQUIRE(indexes[0].index.get() == store.GetDeleteIndexes({0})[0].index.get());
			retained = indexes[0].index;
		}
	}
	if (retained) {
		// The reusable portion owns the raw entries, not a pointer into the store.
		REQUIRE_FALSE(retained->Entries().empty());
	}
	// A failed or interrupted load cannot leave the successfully read prefix cached.
	// A new store retries after the transport recovers.
	fs.UnregisterSubSystem("GatedManifestFileSystem");
	IcebergManifestStore retry(planning_lock, context);
	{
		annotated_lock_guard<annotated_mutex> guard(retry.lock);
		retry.LoadManifestList();
		auto descriptors = retry.DeleteManifests();
		IcebergManifestFileScanInfo info(context.context, context.metadata, context.snapshot, descriptors,
		                                 context.options, fs, context.path, {0, 1});
		auto &cache = ObjectCache::GetObjectCache(context.context);
		for (idx_t i = 0; i < 2; i++) {
			auto cached = cache.GetWithTypePrefix<IcebergParsedManifest>(ManifestCacheKey(info, i));
			REQUIRE(bool(cached) == !failure);
		}
	}
	retry.ReadDeleteManifests({0, 1}, 0);
	{
		annotated_lock_guard<annotated_mutex> guard(retry.lock);
		auto indexes = retry.GetDeleteIndexes({0, 1});
		REQUIRE(indexes.size() == 2);
		if (retained) {
			REQUIRE(indexes[0].index.get() == retained.get());
		}
	}
}

TEST_CASE("Iceberg delete manifest read failure on a waiting thread reaches the owner and waiter",
          "[iceberg_planning]") {
	bool interrupted = false;
	SECTION("I/O failure on the waiting thread") {
	}
	SECTION("A query interrupt prevents the waiting thread from reading another manifest") {
		interrupted = true;
	}
	PlanningTest test;
	// Two read tasks, and no thread besides the two callers below that could run them.
	Query(test.connection, "SET threads=2");
	Query(test.connection, "SET external_threads=2");
	Query(test.connection, "SET async_threads=0");
	Query(test.connection, "SET enable_external_file_cache=false");
	Query(test.connection, "SET iceberg_enable_manifest_cache=false");
	Query(test.connection, "CREATE TABLE lake.default.t (id INTEGER) WITH "
	                       "('format-version'=3, 'commit.manifest-merge.enabled'='false')");
	Query(test.connection, "INSERT INTO lake.default.t SELECT range FROM range(10)");
	Query(test.connection, "INSERT INTO lake.default.t SELECT range FROM range(10,20)");
	Query(test.connection, "DELETE FROM lake.default.t WHERE id=1");
	Query(test.connection, "DELETE FROM lake.default.t WHERE id=12");
	auto bound = test.Bind();
	Query(test.connection, "SET iceberg_enable_manifest_cache=true");
	auto &base = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
	auto &fs = FileSystem::GetFileSystem(*test.connection.context);
	IcebergScanPlanContext context {
	    *test.connection.context, fs,     base.GetPath(), base.GetOptions(), base.GetSnapshot(), base.GetMetadata(),
	    base.GetSchema(),         nullptr};
	annotated_mutex planning_lock;
	IcebergManifestStore store(planning_lock, context);
	string held_path;
	string failing_path;
	{
		annotated_lock_guard<annotated_mutex> guard(store.lock);
		store.LoadManifestList();
		REQUIRE(store.DeleteManifests().size() == 2);
		held_path = store.DeleteManifests()[0].GetFile().manifest_path;
		failing_path = store.DeleteManifests()[1].GetFile().manifest_path;
	}
	auto held = make_uniq<GatedManifestFileSystem>(held_path, 0);
	auto failing = make_uniq<FailingManifestFileSystem>(failing_path);
	auto &held_gate = *held;
	auto &failing_gate = *failing;
	auto &database_fs = FileSystem::GetFileSystem(*test.database.instance);
	database_fs.RegisterSubSystem(std::move(held));
	database_fs.RegisterSubSystem(std::move(failing));
	auto read = [&](vector<idx_t> indexes) {
		try {
			store.ReadDeleteManifests(indexes, 0);
			return string();
		} catch (std::exception &ex) {
			return string(ex.what());
		}
	};
	// The owner's read task stays inside the open of the first manifest until the gate is released.
	auto owner = std::async(std::launch::async, [&] { return read({0, 1}); });
	auto owner_held = held_gate.WaitForReader();
	auto owner_count = IcebergManifestStoreTest::LoadOwners(store, 0);
	if (interrupted) {
		context.context.Interrupt();
	}
	// The waiter can run the second task, which must honor the interrupt before attempting another open.
	auto waiter = std::async(std::launch::async, [&] { return read({0}); });
	bool waiter_progress;
	if (interrupted) {
		auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
		while (IcebergManifestStoreTest::LoadOwners(store, 0) <= owner_count &&
		       std::chrono::steady_clock::now() < deadline) {
			std::this_thread::yield();
		}
		waiter_progress = IcebergManifestStoreTest::LoadOwners(store, 0) > owner_count;
	} else {
		waiter_progress = failing_gate.WaitForOpen();
	}
	// Always unblock before assertions or future destruction, including on failure.
	held_gate.Release();
	auto owner_error = owner.get();
	auto waiter_error = waiter.get();
	auto second_manifest_opened = failing_gate.WasOpened();
	context.context.ClearInterrupt();
	database_fs.UnregisterSubSystem("GatedManifestFileSystem");
	database_fs.UnregisterSubSystem("FailingManifestFileSystem");
	INFO(owner_error);
	REQUIRE(owner_held);
	REQUIRE(waiter_progress);
	REQUIRE(StringUtil::Contains(owner_error, interrupted ? "Interrupted" : "Injected delete manifest read failure"));
	REQUIRE(owner_error == waiter_error);
	REQUIRE(second_manifest_opened == !interrupted);
	// Clearing the interrupt does not publish a failed load or cause a retry on this store.
	REQUIRE(read({0, 1}) == owner_error);
	// Neither index is published, and the manifest that was read is not cached either.
	annotated_lock_guard<annotated_mutex> guard(store.lock);
	REQUIRE_THROWS_AS(store.GetDeleteIndexes({0}), InternalException);
	REQUIRE_THROWS_AS(store.GetDeleteIndexes({1}), InternalException);
	auto descriptors = store.DeleteManifests();
	IcebergManifestFileScanInfo info(context.context, context.metadata, context.snapshot, descriptors, context.options,
	                                 fs, context.path, {0, 1});
	auto &cache = ObjectCache::GetObjectCache(context.context);
	for (idx_t i = 0; i < 2; i++) {
		REQUIRE_FALSE(cache.GetWithTypePrefix<IcebergParsedManifest>(ManifestCacheKey(info, i)));
	}
}

TEST_CASE("Iceberg delete manifests are read by waiting threads and by async threads", "[iceberg_planning]") {
	bool single_data_file = false;
	SECTION("Threads waiting for the load run its read tasks") {
	}
	SECTION("Async threads run the read tasks when no other thread waits") {
		single_data_file = true;
	}
	PlanningTest test;
	auto &connection = test.connection;
	// Two threads, so a load of the delete manifests schedules two read tasks.
	Query(connection, "SET threads=2");
	if (!single_data_file) {
		// Without async threads only a thread that waits for the load can run the second task.
		Query(connection, "SET async_threads=0");
	}
	Query(connection, "SET enable_external_file_cache=false");
	Query(connection, "SET iceberg_enable_manifest_cache=false");
	Query(connection, "CREATE TABLE lake.default.t (id INTEGER) WITH "
	                  "('format-version'=2, 'commit.manifest-merge.enabled'='false')");
	Query(connection, "INSERT INTO lake.default.t SELECT range FROM range(10)");
	if (!single_data_file) {
		Query(connection, "INSERT INTO lake.default.t SELECT range FROM range(10,20)");
	}
	// Every DELETE adds a delete manifest with deletes for every data file, so the scan of each needs all four.
	for (idx_t i = 0; i < 4; i++) {
		Query(connection, StringUtil::Format("DELETE FROM lake.default.t WHERE id %% 10 = %llu", i));
	}
	auto manifests = connection.Query("SELECT DISTINCT manifest_path FROM iceberg_metadata(lake.default.t) "
	                                  "WHERE manifest_content = 'DELETE'");
	REQUIRE_FALSE(manifests->HasError());
	unordered_set<string> delete_manifests;
	for (idx_t i = 0; i < manifests->RowCount(); i++) {
		delete_manifests.insert(manifests->Collection().GetValue(0, i).ToString());
	}
	REQUIRE(delete_manifests.size() == 4);

	auto gated = make_uniq<OverlappingOpensFileSystem>(std::move(delete_manifests));
	auto &gate = *gated;
	auto &fs = FileSystem::GetFileSystem(*test.database.instance);
	fs.RegisterSubSystem(std::move(gated));
	auto result = connection.Query("SELECT count(*) FROM lake.default.t");
	auto overlapping_opens = gate.MaxOverlappingOpens();
	fs.UnregisterSubSystem("OverlappingOpensFileSystem");

	REQUIRE_FALSE(result->HasError());
	REQUIRE(result->Collection().GetValue(0, 0) == Value::BIGINT(single_data_file ? 6 : 12));
	// Both read tasks ran at once: the second on the thread that waits for the load, or on an async thread.
	REQUIRE(overlapping_opens == 2);
}

TEST_CASE("Parquet leaf reads overlap and publish batches to independent scan views", "[iceberg_planning]") {
	PlanningTest test;
	auto &connection = test.connection;
	Query(connection, "SET threads=3");
	Query(connection, "SET async_threads=0");
	Query(connection, "SET enable_external_file_cache=false");
	const auto manifest_dir =
	    FileSystem::GetLocal(*test.database.instance)
	        .JoinPath(FileSystem::GetWorkingDirectory(), "data", "persistent", "leaf_planning_manifests");
	connection.BeginTransaction();
	auto schema = make_shared_ptr<IcebergTableSchema>();
	schema->schema_id = 0;
	auto id = make_uniq<IcebergColumnDefinition>();
	id->id = 1;
	id->name = "id";
	id->type = LogicalType::INTEGER;
	id->required = true;
	schema->columns.push_back(std::move(id));
	auto metadata = make_shared_ptr<IcebergTableMetadata>(IcebergTableMetadataSchemas {});
	metadata->iceberg_version = 4;
	metadata->location = manifest_dir;
	metadata->GetSchemasMutable().AddSchemaOrGetExisting(schema);
	IcebergSnapshot snapshot(0, 1);
	snapshot.root_manifest = IcebergRootManifestRef {"root.parquet"};
	auto scan_info =
	    make_shared_ptr<IcebergScanInfo>(manifest_dir, metadata, IcebergSnapshotScanInfo {snapshot, 0}, *schema);
	IcebergScanPlanner planner(*connection.context, scan_info, manifest_dir, {});
	auto view = planner.CreateView({});
	auto &fs = FileSystem::GetFileSystem(*test.database.instance);
	SECTION("Disjoint filtered views schedule previously skipped leaves and skip each other's batches") {
		// Give the two references disjoint bounds. The physical leaves have no per-file metrics.
		auto &context = *connection.context;
		auto root_path = manifest_dir + "/root.parquet";
		auto root = make_shared_ptr<IcebergParsedRootManifest>();
		root->manifest = ParquetManifestReader::ReadRoot(context, OpenFileInfo(root_path));
		for (auto &entry : root->manifest.entries) {
			if (auto leaf = std::get_if<IcebergDataManifestRef>(&entry)) {
				auto &stats = leaf->content_stats.emplace()[1];
				stats.lower_bound = stats.upper_bound = Value(leaf->location == "a.parquet" ? 1 : 2);
			}
		}
		IcebergScanPlanContext plan_context {
		    context, fs, manifest_dir, planner.GetOptions(), planner.GetSnapshot(), *metadata, *schema, nullptr, {}};
		auto key = ParquetManifestCacheKey(plan_context, ParquetManifestBindingKey(plan_context), root_path, nullopt);
		root->EstimateMemory(key.size(), manifest_dir.size());
		ObjectCache::GetObjectCache(context).PutWithTypePrefix<IcebergParsedRootManifest>(key, root);
		auto type = LogicalType::STRUCT({{"id", LogicalType::INTEGER}});
		auto a = planner.CreateView(Filters(context, type, "id=1"));
		auto b = planner.CreateView(Filters(context, type, "id=2"));
		// Both views retain the direct file, whose statistics are unknown.
		REQUIRE(a->GetTotalFileCount() == 2051);
		REQUIRE(StringUtil::EndsWith(a->GetDataFileDescriptor(1)->file_path, "/a-0.parquet"));
		REQUIRE(b->GetTotalFileCount() == 2051);
		REQUIRE(StringUtil::EndsWith(b->GetDataFileDescriptor(1)->file_path, "/b-0.parquet"));
		REQUIRE_FALSE(a->GetDataFileDescriptor(2051));
		REQUIRE(view->GetTotalFileCount() == 4101);
	}
	SECTION("A warm scan pins the parsed root and leaves after cache eviction") {
		{
			IcebergScanPlanner cold(*connection.context, scan_info, manifest_dir, {});
			REQUIRE(cold.GetTotalFileCount() == 4101);
		}
		IcebergScanPlanContext context {*connection.context,
		                                fs,
		                                manifest_dir,
		                                planner.GetOptions(),
		                                planner.GetSnapshot(),
		                                *metadata,
		                                *schema,
		                                nullptr,
		                                {}};
		auto binding = ParquetManifestBindingKey(context);
		auto root_key = ParquetManifestCacheKey(context, binding, manifest_dir + "/root.parquet", nullopt);
		auto &cache = ObjectCache::GetObjectCache(*connection.context);
		auto root = cache.GetWithTypePrefix<IcebergParsedRootManifest>(root_key);
		REQUIRE(root);
		REQUIRE(root->GetEstimatedCacheMemory().GetIndex() > sizeof(IcebergParsedRootManifest));
		weak_ptr<IcebergParsedRootManifest> root_owner = root;
		REQUIRE(planner.GetTotalFileCount() == 4101);
		for (auto &entry : root->manifest.entries) {
			auto leaf_ref = std::get_if<IcebergDataManifestRef>(&entry);
			if (!leaf_ref) {
				continue;
			}
			auto leaf_key = ParquetManifestCacheKey(context, binding, manifest_dir + "/" + leaf_ref->location,
			                                        leaf_ref->file_size_in_bytes);
			auto leaf = cache.GetWithTypePrefix<IcebergParsedLeafManifest>(leaf_key);
			REQUIRE(leaf);
			REQUIRE(leaf->manifest.entries.size() == 2050);
			weak_ptr<IcebergParsedLeafManifest> owner = leaf;
			leaf.reset();
			cache.DeleteWithTypePrefix<IcebergParsedLeafManifest>(leaf_key);
			REQUIRE(!owner.expired());
		}
		root.reset();
		cache.DeleteWithTypePrefix<IcebergParsedRootManifest>(root_key);
		REQUIRE(!root_owner.expired());
		REQUIRE(view->GetTotalFileCount() == 4101);
		REQUIRE(view->GetDataFileDescriptor(0)->first_row_id == 4100);
	}
	SECTION("Two distinct leaf files open concurrently") {
		auto gate = make_uniq<OverlappingOpensFileSystem>(
		    unordered_set<string> {manifest_dir + "/a.parquet", manifest_dir + "/b.parquet"});
		auto &opens = *gate;
		fs.RegisterSubSystem(std::move(gate));
		auto replay = std::async(std::launch::async, [&] { return view->GetTotalFileCount(); });
		REQUIRE(planner.GetTotalFileCount() == 4101);
		REQUIRE(replay.get() == 4101);
		REQUIRE(opens.MaxOverlappingOpens() == 2);
		fs.UnregisterSubSystem("OverlappingOpensFileSystem");
	}
	SECTION("A blocked leaf leaves other batches available") {
		auto gate = make_uniq<GatedManifestFileSystem>(manifest_dir + "/a.parquet", 0);
		auto &held = *gate;
		fs.RegisterSubSystem(std::move(gate));
		// Returning the direct file starts both leaf workers. One stays inside OpenFile until released.
		REQUIRE(planner.GetDataFileDescriptor(0)->first_row_id == 4100);
		auto entered = held.WaitForReader();
		auto other_leaf = std::async(std::launch::async, [&] { return view->GetDataFileDescriptor(2050); });
		auto streamed = other_leaf.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
		held.Release();
		auto last = other_leaf.get();
		fs.UnregisterSubSystem("GatedManifestFileSystem");
		REQUIRE(entered);
		REQUIRE(streamed);
		REQUIRE(last);
		REQUIRE(last->first_row_id == 4099);
		REQUIRE(planner.GetTotalFileCount() == 4101);
	}
	SECTION("Both views observe an interrupted leaf") {
		auto gate = make_uniq<GatedManifestFileSystem>(manifest_dir + "/a.parquet", 2);
		auto &held = *gate;
		fs.RegisterSubSystem(std::move(gate));
		REQUIRE(planner.GetDataFileDescriptor(0)->first_row_id == 4100);
		auto entered = held.WaitForReader();
		auto consume = [](IcebergScanPlanner &scan) {
			try {
				scan.GetTotalFileCount();
			} catch (const std::exception &ex) {
				return ErrorData(ex).Type();
			}
			return ExceptionType::INVALID;
		};
		auto first = std::async(std::launch::async, [&] { return consume(planner); });
		auto second = std::async(std::launch::async, [&] { return consume(*view); });
		held.Release();
		auto first_error = first.get();
		auto second_error = second.get();
		fs.UnregisterSubSystem("GatedManifestFileSystem");
		REQUIRE(entered);
		REQUIRE(first_error == ExceptionType::INTERRUPT);
		REQUIRE(second_error == first_error);
	}
}

TEST_CASE("Iceberg parsed manifest ownership inheritance identity and eviction", "[iceberg_planning]") {
	PlanningTest test;
	Query(test.connection, "SET iceberg_enable_manifest_cache=false");
	Query(test.connection, "CREATE TABLE lake.default.t (part INTEGER, id INTEGER) PARTITIONED BY (part) "
	                       "WITH ('format-version'=3, 'commit.manifest-merge.enabled'='false')");
	Query(test.connection, "INSERT INTO lake.default.t VALUES (1,11),(1,12)");
	Query(test.connection, "INSERT INTO lake.default.t VALUES (2,21),(2,22)");
	auto bound = test.Bind();
	auto &base = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
	auto &context = *test.connection.context;
	auto &fs = FileSystem::GetFileSystem(context);
	vector<IcebergManifestListEntry> descriptors;
	IcebergManifestList::LoadManifestFiles(base.GetSnapshot(), base.GetMetadata(), context, descriptors);
	REQUIRE(descriptors.size() == 2);
	Query(test.connection, "SET iceberg_enable_manifest_cache=true");
	// Orphan cleanup projects just the paths. It reports the reads and leaves both decoded manifests cold.
	Query(test.connection, "CALL enable_logging('Iceberg', storage='memory')");
	auto projected = descriptors;
	idx_t paths = 0;
	manifest_file::ReadPaths(projected, base.GetMetadata(), context, {}, [&](const string &) { paths++; });
	REQUIRE(paths == 2);
	auto logged = test.connection.Query(
	    "SELECT count(*) FROM duckdb_logs() WHERE type='Iceberg' AND message="
	    "'Iceberg metadata phase=manifest_parse scope=avro_scan manifest_parses=2 manifest_entries_converted=0'");
	REQUIRE_FALSE(logged->HasError());
	REQUIRE(logged->Collection().GetValue(0, 0).GetValue<int64_t>() == 1);
	Query(test.connection, "CALL disable_logging()");
	auto read = [&](vector<IcebergManifestListEntry> &files, vector<idx_t> indexes) {
		auto scan = AvroScan::ScanManifest(base.GetSnapshot(), files, base.GetOptions(), fs, base.GetPath(),
		                                   base.GetMetadata(), context, nullptr, std::move(indexes));
		manifest_file::ManifestReader reader(*scan);
		while (!reader.Finished()) {
			reader.Read();
		}
		scan->Complete();
		return scan->scan_info->manifest_parses.load();
	};
	auto first = descriptors;
	REQUIRE(read(first, {0}) == 1);
	REQUIRE(first[0].parsed_manifest);
	REQUIRE_FALSE(first[1].HasManifestEntries());
	auto owner = first[0].parsed_manifest;
	IcebergDataManifestRef carried;
	carried.target = owner->DataManifest();
	auto &avro = std::get<shared_ptr<const IcebergAvroDataManifest>>(carried.target);
	REQUIRE(avro->entries.get() == &first[0].GetManifestEntries());
	auto entry_address = &owner->Entries()[0];
	auto file = descriptors[0].GetFile();
	file.sequence_number = 100;
	file.added_snapshot_id = 200;
	file.first_row_id = 300;
	auto direct = manifest_file::ReadManifest(file, base.GetMetadata(), base.GetSnapshot(), context);
	REQUIRE(direct.parsed_manifest.get() == owner.get());
	REQUIRE(&direct.GetManifestEntries()[0] == entry_address);
	REQUIRE(direct.GetFile().first_row_id == 300);
	vector<IcebergManifestListEntry> second {IcebergManifestListEntry(file), descriptors[1]};
	REQUIRE(read(second, {0, 1}) == 1);
	REQUIRE(second[0].parsed_manifest.get() == owner.get());
	REQUIRE(second[0].parsed_manifest->DataManifest().get() == avro.get());
	REQUIRE(&second[0].GetManifestEntries()[0] == entry_address);
	REQUIRE(second[1].GetManifestEntries().size() == 1);
	const auto &entry = second[0].GetManifestEntries()[0];
	REQUIRE_FALSE(entry.ExplicitSequenceNumber());
	REQUIRE_FALSE(entry.ExplicitFileSequenceNumber());
	REQUIRE_FALSE(entry.HasSnapshotId());
	REQUIRE_FALSE(entry.data_file.HasFirstRowId());
	REQUIRE(entry.GetSequenceNumber(file) == 100);
	REQUIRE(entry.GetFileSequenceNumber(file) == 100);
	REQUIRE(entry.GetSnapshotId(file) == 200);
	BoundIcebergManifestListEntry binding(second[0], IcebergRowLineageMode::NONE);
	auto rebound = binding.BindEntry(0);
	REQUIRE(rebound.partition_spec_id == file.partition_spec_id);
	REQUIRE(rebound.sequence_number == 100);
	REQUIRE(rebound.row_lineage_mode == IcebergRowLineageMode::NONE);
	REQUIRE(rebound.first_row_id == 300);
	// Rewriting resolves this descriptor's inheritance in a private copy.
	auto rewritten = file.PrepareEntriesForRewrite(second[0].TakeManifestEntries());
	REQUIRE(rewritten[0].GetSnapshotId() == entry.GetSnapshotId(file));
	REQUIRE(entry.status == IcebergManifestEntryStatusType::ADDED);
	REQUIRE(rewritten[0].status == IcebergManifestEntryStatusType::EXISTING);
	REQUIRE(&first[0].GetManifestEntries()[0] == entry_address);

	IcebergManifestFileScanInfo info(context, base.GetMetadata(), base.GetSnapshot(), descriptors, base.GetOptions(),
	                                 fs, base.GetPath(), {0});
	auto key = ManifestCacheKey(info, 0);
	auto &cache = ObjectCache::GetObjectCache(context);
	REQUIRE(cache.GetWithTypePrefix<IcebergParsedManifest>(key).get() == owner.get());
	auto weight = owner->GetEstimatedCacheMemory().GetIndex();
	REQUIRE(weight > sizeof(IcebergManifestEntry));
	REQUIRE(cache.GetCurrentMemory() >= weight);
	REQUIRE(cache.EvictToReduceMemory(cache.GetCurrentMemory()) >= weight);
	REQUIRE_FALSE(cache.GetWithTypePrefix<IcebergParsedManifest>(key));
	REQUIRE(&owner->Entries()[0] == entry_address);
	auto reloaded = manifest_file::ReadManifest(file, base.GetMetadata(), base.GetSnapshot(), context);
	REQUIRE(reloaded.parsed_manifest.get() != owner.get());
	auto after_eviction = descriptors;
	REQUIRE(read(after_eviction, {0}) == 0);
	REQUIRE(after_eviction[0].parsed_manifest.get() == reloaded.parsed_manifest.get());

	auto wrong_count = file;
	auto ref = make_shared_ptr<IcebergManifestRef>();
	ref->record_count = NumericCast<int64_t>(reloaded.GetManifestEntries().size()) + 1;
	wrong_count.root_reference = ref;
	REQUIRE_THROWS_WITH(manifest_file::ReadManifest(wrong_count, base.GetMetadata(), base.GetSnapshot(), context),
	                    Catch::Contains("entry count"));

	auto invalid_counts = descriptors;
	invalid_counts[0].GetManifest().counts = IcebergManifestCounts::Zero();
	ManifestEntryReadState batches;
	REQUIRE_THROWS_WITH(AvroScan::ScanManifest(base.GetSnapshot(), invalid_counts, base.GetOptions(), fs,
	                                           base.GetPath(), base.GetMetadata(), context, &batches, {0}),
	                    Catch::Contains("more entries than its manifest-list counts"));
	auto invalid_content = descriptors;
	invalid_content[0].GetManifest().content = IcebergManifestContentType::DELETE;
	IcebergManifestFileScanInfo delete_info(context, base.GetMetadata(), base.GetSnapshot(), invalid_content,
	                                        base.GetOptions(), fs, base.GetPath(), {0});
	REQUIRE(ManifestCacheKey(delete_info, 0) != key);
	REQUIRE_THROWS_WITH(read(invalid_content, {0}), Catch::Contains("header does not match"));

	// Interleave two misses before either one publishes, as in concurrent scans.
	cache.DeleteWithTypePrefix<IcebergParsedManifest>(key);
	auto racing_a = descriptors;
	auto racing_b = descriptors;
	auto start = [&](vector<IcebergManifestListEntry> &files) {
		return AvroScan::ScanManifest(base.GetSnapshot(), files, base.GetOptions(), fs, base.GetPath(),
		                              base.GetMetadata(), context, nullptr, {0});
	};
	auto scan_a = start(racing_a);
	auto scan_b = start(racing_b);
	for (auto scan : {scan_a.get(), scan_b.get()}) {
		manifest_file::ManifestReader reader(*scan);
		while (!reader.Finished()) {
			reader.Read();
		}
		scan->Complete();
	}
	REQUIRE(racing_a[0].parsed_manifest.get() != racing_b[0].parsed_manifest.get());
	REQUIRE(cache.GetWithTypePrefix<IcebergParsedManifest>(key).get() == racing_b[0].parsed_manifest.get());
	REQUIRE(racing_a[0].GetManifestEntries()[0].data_file.file_path ==
	        racing_b[0].GetManifestEntries()[0].data_file.file_path);

	cache.DeleteWithTypePrefix<IcebergParsedManifest>(key);
	{
		auto partial_files = descriptors;
		auto partial = start(partial_files);
		manifest_file::ManifestReader reader(*partial);
		reader.Read();
		REQUIRE_THROWS_WITH(partial->Complete(), Catch::Contains("incomplete manifest scan"));
		REQUIRE_FALSE(cache.GetWithTypePrefix<IcebergParsedManifest>(key));
	}
	{
		auto interrupted_files = descriptors;
		auto interrupted = start(interrupted_files);
		manifest_file::ManifestReader reader(*interrupted);
		while (!reader.Finished()) {
			reader.Read();
		}
		context.Interrupt();
		REQUIRE_THROWS_AS(interrupted->Complete(), InterruptException);
		context.ClearInterrupt();
		REQUIRE_FALSE(cache.GetWithTypePrefix<IcebergParsedManifest>(key));
	}
	auto retried = descriptors;
	REQUIRE(read(retried, {0}) == 1);

	// Publication-time validation failure cannot destroy entries already exposed
	// to streaming consumers, nor publish the successful prefix of the load.
	IcebergManifestFileScanInfo both_info(context, base.GetMetadata(), base.GetSnapshot(), descriptors,
	                                      base.GetOptions(), fs, base.GetPath(), {0, 1});
	auto second_key = ManifestCacheKey(both_info, 1);
	cache.DeleteWithTypePrefix<IcebergParsedManifest>(key);
	cache.DeleteWithTypePrefix<IcebergParsedManifest>(second_key);
	auto rejected_files = descriptors;
	{
		auto rejected = AvroScan::ScanManifest(base.GetSnapshot(), rejected_files, base.GetOptions(), fs,
		                                       base.GetPath(), base.GetMetadata(), context);
		manifest_file::ManifestReader reader(*rejected);
		while (!reader.Finished()) {
			reader.Read();
		}
		auto retained_entry = &rejected_files[0].GetManifestEntries()[0];
		rejected_files[1].manifest_header["content"] = Value("deletes");
		REQUIRE_THROWS_WITH(rejected->Complete(), Catch::Contains("header does not match"));
		REQUIRE(&rejected_files[0].GetManifestEntries()[0] == retained_entry);
		REQUIRE(rejected_files[0].GetManifestEntries()[0].data_file.file_path == entry_address->data_file.file_path);
		REQUIRE_FALSE(cache.GetWithTypePrefix<IcebergParsedManifest>(key));
		REQUIRE_FALSE(cache.GetWithTypePrefix<IcebergParsedManifest>(second_key));
	}
	REQUIRE(rejected_files[0].HasManifestEntries());
	REQUIRE(rejected_files[1].HasManifestEntries());
	auto publication_retry = descriptors;
	REQUIRE(read(publication_retry, {0, 1}) == 2);

	info.file_secret.cache_scope = "different-attachment";
	REQUIRE(ManifestCacheKey(info, 0) != key);
	info.file_secret.cache_scope.clear();
	info.partition_field_id_to_type[1000] = LogicalType::BIGINT;
	REQUIRE(ManifestCacheKey(info, 0) != key);
	auto metadata = base.GetMetadata().Copy();
	IcebergManifestFileScanInfo changed(context, metadata, base.GetSnapshot(), descriptors, base.GetOptions(), fs,
	                                    base.GetPath(), {0});
	REQUIRE(ManifestCacheKey(changed, 0) == key);
	metadata.table_uuid += "-other";
	REQUIRE(ManifestCacheKey(changed, 0) != key);
	metadata.table_uuid = base.GetMetadata().table_uuid;
	metadata.iceberg_version = 2;
	REQUIRE(ManifestCacheKey(changed, 0) != key);
	metadata.iceberg_version = 3;
	metadata.partition_specs.begin()->second.fields[0].transform = IcebergTransform("day");
	REQUIRE(ManifestCacheKey(changed, 0) != key);
	auto moved_options = base.GetOptions();
	moved_options.allow_moved_paths = true;
	IcebergManifestFileScanInfo moved_a(context, base.GetMetadata(), base.GetSnapshot(), descriptors, moved_options, fs,
	                                    "/moved-a", {0});
	IcebergManifestFileScanInfo moved_b(context, base.GetMetadata(), base.GetSnapshot(), descriptors, moved_options, fs,
	                                    "/moved-b", {0});
	REQUIRE(ManifestCacheKey(moved_a, 0) != ManifestCacheKey(moved_b, 0));
	REQUIRE(ManifestCacheKey(moved_a, 0) != key);
}

TEST_CASE("Iceberg frozen partition index survives its creating connection and cache eviction", "[iceberg_planning]") {
	DuckDB database(nullptr);
	shared_ptr<IcebergParsedManifest> payload;
	IcebergDeleteManifestRef carried;
	auto spec = PartitionSpec();
	auto data = DeleteEntry(0, Value(string(100, 'x'))).data_file;
	{
		Connection creator(database);
		IcebergTableMetadata metadata {IcebergTableMetadataSchemas()};
		metadata.partition_specs.emplace(17, spec);
		IcebergManifestListEntry manifest(
		    IcebergManifestFile("immutable.avro", 1024, 1, IcebergManifest(17, IcebergManifestContentType::DELETE, 1)),
		    IcebergManifestMetadata(0, 17, 2, IcebergManifestContentType::DELETE),
		    {DeleteEntry(0, Value(string(100, 'x'))), DeleteEntry(1, Value()),
		     DeleteEntry(2, Value(string(100, 'x')))});
		payload = make_shared_ptr<IcebergParsedManifest>(*creator.context, manifest, metadata, 32);
		carried.target = payload->DeleteManifest();
		REQUIRE(carried.target->delete_index.get() == payload->DeleteIndex().get());
		REQUIRE(carried.target->entries.get() == &manifest.GetManifestEntries());
		auto &cache = ObjectCache::GetObjectCache(*creator.context);
		cache.PutWithTypePrefix<IcebergParsedManifest>("lifetime", payload);
	}
	Connection reader(database);
	auto &cache = ObjectCache::GetObjectCache(*reader.context);
	REQUIRE(cache.GetWithTypePrefix<IcebergParsedManifest>("lifetime").get() == payload.get());
	REQUIRE(Candidates(*payload->DeleteIndex(), data, 17) == vector<idx_t> {0, 2});
	cache.DeleteWithTypePrefix<IcebergParsedManifest>("lifetime");
	payload.reset();
	const auto &index = *carried.target->delete_index;
	REQUIRE(Candidates(index, data, 17) == vector<idx_t> {0, 2});
	REQUIRE(&index.Entries() == carried.target->entries.get());
}

namespace {

//! Fails every open of one delete file, and lets a test wait until that happened.
class FailingDeleteFileSystem : public LocalFileSystem {
public:
	explicit FailingDeleteFileSystem(string path_p) : path(std::move(path_p)) {
	}
	string GetName() const override {
		return "FailingDeleteFileSystem";
	}
	bool CanHandleFile(const string &file) override {
		return file == path;
	}
	unique_ptr<FileHandle> OpenFile(Context &context, const string &file, FileOpenFlags flags) override {
		{
			lock_guard<mutex> guard(lock);
			opened = true;
		}
		cv.notify_all();
		throw IOException("Injected delete file read failure");
	}
	bool WaitForOpen() {
		unique_lock<mutex> guard(lock);
		return cv.wait_for(guard, std::chrono::seconds(10), [&] { return opened; });
	}

private:
	string path;
	mutex lock;
	std::condition_variable cv;
	bool opened = false;
};

//! Throws from the next task start hook once armed, and lets a test wait until that happened.
class ThrowingTaskStartState : public ClientContextState {
public:
	void OnTaskStart(Context &context) override {
		{
			lock_guard<mutex> guard(lock);
			if (!armed) {
				return;
			}
			armed = false;
			thrown = true;
		}
		cv.notify_all();
		throw IOException("Injected task start failure");
	}
	void Arm() {
		lock_guard<mutex> guard(lock);
		armed = true;
	}
	bool WaitForThrow() {
		unique_lock<mutex> guard(lock);
		return cv.wait_for(guard, std::chrono::seconds(10), [&] { return thrown; });
	}

private:
	mutex lock;
	std::condition_variable cv;
	bool armed = false;
	bool thrown = false;
};

//! Waits until the delete file was read, for at most ten seconds.
bool WaitForLoad(IcebergDeleteExecutionState &state, const IcebergDeleteFile &file) {
	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
	while (!IcebergDeleteExecutionStateTest::Complete(state, file)) {
		if (std::chrono::steady_clock::now() >= deadline) {
			return false;
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	return true;
}

//! A table of one data file with a position delete file per DELETE, whose delete files a test reads through
//! the delete execution state of a scan, from the threads it chooses.
struct DeleteFileLoadTest {
	DeleteFileLoadTest(idx_t delete_files, const vector<string> &settings) {
		auto &connection = test.connection;
		for (auto &setting : settings) {
			Query(connection, setting);
		}
		Query(connection, "CREATE TABLE lake.default.t (id INTEGER) WITH ('format-version'=2)");
		Query(connection, "INSERT INTO lake.default.t SELECT range FROM range(1000)");
		for (idx_t i = 0; i < delete_files; i++) {
			Query(connection, StringUtil::Format("DELETE FROM lake.default.t WHERE id = %llu", i * 7));
		}
		bound = test.Bind();
		auto task = Planner().GetScanTask(0);
		REQUIRE(task);
		data_file = task->original_file_path;
		descriptors = task->delete_files;
		REQUIRE(descriptors.size() == delete_files);
	}

	IcebergScanPlanner &Planner() {
		return bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
	}

	//! Reads the delete files for a data file, as the scan of that data file does. Returns the error, if any.
	string Read(const string &data_file_path, const vector<IcebergDeleteFile> &files) {
		auto &planner = Planner();
		auto &context = planner.GetContext();
		IcebergDeleteExecutionContext execution {context,
		                                         FileSystem::GetFileSystem(context),
		                                         planner.GetPath(),
		                                         planner.ShouldRelocateFiles(),
		                                         planner.GetMetadata(),
		                                         planner.GetFileSecret()};
		try {
			state.ProcessDeletes(execution, data_file_path, files);
			return string();
		} catch (std::exception &ex) {
			return string(ex.what());
		}
	}

	//! The positions the delete files hold, read by read_parquet
	set<idx_t> DeletedPositions() {
		set<idx_t> positions;
		for (auto &descriptor : descriptors) {
			auto result = test.connection.Query("SELECT pos FROM read_parquet('" + descriptor.file_path + "')");
			if (result->HasError()) {
				FAIL(result->GetError());
			}
			for (idx_t i = 0; i < result->RowCount(); i++) {
				positions.insert(result->Collection().GetValue(0, i).GetValue<idx_t>());
			}
		}
		return positions;
	}

	PlanningTest test;
	unique_ptr<FunctionData> bound;
	string data_file;
	vector<IcebergDeleteFile> descriptors;
	IcebergDeleteExecutionState state;
};

} // namespace

TEST_CASE("Iceberg delete files a worker claims are read by waiting workers and by async threads",
          "[iceberg_planning]") {
	vector<string> settings;
	bool waiting_worker = false;
	SECTION("A waiting worker runs read tasks") {
		// No scheduler thread exists, so only the two callers below can read a delete file: the claiming worker
		// is the one held, and the worker that waits for it reads the last delete file.
		settings = {"SET threads=2", "SET external_threads=2", "SET async_threads=0"};
		waiting_worker = true;
	}
	SECTION("Async threads run read tasks when no worker waits") {
		// No regular scheduler thread exists and no second caller, so while one read is held the last delete
		// file is read by an async thread.
		settings = {"SET threads=1", "SET async_threads=4"};
	}
	bool one_read_task = false;
	SECTION("A claim of one read task is read by the claiming worker") {
		one_read_task = true;
	}
	// One delete file more than two read tasks hold, so the last one is read by the third read task, which a
	// waiting worker only gets to after the second. Or as many as a read task holds.
	const auto task_size = IcebergDeleteExecutionState::DELETE_FILES_PER_READ_TASK;
	DeleteFileLoadTest test(one_read_task ? task_size : 2 * task_size + 1, settings);
	const string other_data_file = "another-data-file.parquet";
	auto &last = test.descriptors.back();
	auto gated = make_uniq<GatedManifestFileSystem>(test.descriptors.front().file_path, 0);
	auto &gate = *gated;
	auto &fs = FileSystem::GetFileSystem(*test.test.database.instance);
	fs.RegisterSubSystem(std::move(gated));
	// The read of the first delete file stays inside its open until the gate is released, so the claiming
	// worker cannot be done before that.
	auto owner = std::async(std::launch::async, [&] { return test.Read(test.data_file, test.descriptors); });
	auto first_read_held = gate.WaitForReader();
	std::future<string> waiter;
	if (waiting_worker) {
		waiter = std::async(std::launch::async, [&] { return test.Read(other_data_file, test.descriptors); });
	}
	bool read_while_held = false;
	bool has_read_tasks = false;
	if (one_read_task) {
		has_read_tasks = IcebergDeleteExecutionStateTest::HasReadTasks(test.state, test.descriptors.front());
	} else {
		read_while_held = WaitForLoad(test.state, last);
	}
	// Always unblock before assertions or future destruction, including on failure.
	gate.Release();
	auto owner_error = owner.get();
	auto waiter_error = waiter.valid() ? waiter.get() : string();
	fs.UnregisterSubSystem("GatedManifestFileSystem");
	INFO(owner_error);
	REQUIRE(first_read_held);
	if (one_read_task) {
		// Nothing was queued for a worker or an async thread to take.
		REQUIRE_FALSE(has_read_tasks);
	} else {
		REQUIRE(read_while_held);
	}
	REQUIRE(owner_error.empty());
	REQUIRE(waiter_error.empty());
	// The claim is read: no delete file keeps its read tasks.
	for (auto &descriptor : test.descriptors) {
		REQUIRE_FALSE(IcebergDeleteExecutionStateTest::HasReadTasks(test.state, descriptor));
	}
	// Each worker has the deleted positions of its own data file: all of them, and none.
	auto positions = test.state.GetExistingPositionalDeleteData(test.data_file);
	REQUIRE(positions);
	set<idx_t> deleted;
	positions->ToSet(deleted);
	REQUIRE(deleted.size() == test.descriptors.size());
	REQUIRE(deleted == test.DeletedPositions());
	REQUIRE_FALSE(test.state.GetExistingPositionalDeleteData(other_data_file));
}

TEST_CASE("Iceberg delete file read failure on a waiting worker reaches the owner and waiter", "[iceberg_planning]") {
	// What the read of the first delete file does once the gate is released: 0 succeeds, 1 fails
	int owner_failure = 0;
	SECTION("One read fails") {
	}
	SECTION("The read of the claiming worker fails as well, later") {
		owner_failure = 1;
	}
	// Three read tasks, and no thread besides the two callers below that could run them.
	const auto task_size = IcebergDeleteExecutionState::DELETE_FILES_PER_READ_TASK;
	DeleteFileLoadTest test(2 * task_size + 1, {"SET threads=2", "SET external_threads=2", "SET async_threads=0"});
	auto held = make_uniq<GatedManifestFileSystem>(test.descriptors.front().file_path, owner_failure);
	auto failing = make_uniq<FailingDeleteFileSystem>(test.descriptors[task_size].file_path);
	auto &held_gate = *held;
	auto &failing_gate = *failing;
	auto &fs = FileSystem::GetFileSystem(*test.test.database.instance);
	fs.RegisterSubSystem(std::move(held));
	fs.RegisterSubSystem(std::move(failing));
	// The claiming worker stays inside the open of the first delete file until the gate is released,
	auto owner = std::async(std::launch::async, [&] { return test.Read(test.data_file, test.descriptors); });
	auto owner_held = held_gate.WaitForReader();
	// so the second read task, whose first delete file fails to open, runs on the waiting worker. That fails
	// the claim.
	auto waiter =
	    std::async(std::launch::async, [&] { return test.Read("another-data-file.parquet", test.descriptors); });
	auto waiter_failed = failing_gate.WaitForOpen();
	// Always unblock before assertions or future destruction, including on failure.
	held_gate.Release();
	auto owner_error = owner.get();
	auto waiter_returned = waiter.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
	if (!waiter_returned) {
		for (auto &descriptor : test.descriptors) {
			IcebergDeleteExecutionStateTest::Abandon(test.state, descriptor);
		}
	}
	auto waiter_error = waiter.get();
	fs.UnregisterSubSystem("GatedManifestFileSystem");
	fs.UnregisterSubSystem("FailingDeleteFileSystem");
	INFO(owner_error);
	REQUIRE(owner_held);
	REQUIRE(waiter_failed);
	// No worker waits for a delete file that nothing reads.
	REQUIRE(waiter_returned);
	if (owner_failure) {
		// Two reads failed. Which of the two errors the claim recorded first is not fixed, but it has one error.
		REQUIRE((StringUtil::Contains(owner_error, "Injected delete file read failure") ||
		         StringUtil::Contains(owner_error, "Injected delete manifest read failure")));
	} else {
		REQUIRE(StringUtil::Contains(owner_error, "Injected delete file read failure"));
	}
	REQUIRE(owner_error == waiter_error);
	// A delete file that was read stays published, and one of a failed read task has the error of the claim.
	// Whether the third read task still ran depends on when the failure was recorded, so its file is left out.
	for (idx_t i = 0; i < 2 * task_size; i++) {
		const auto read = !owner_failure && i < task_size;
		REQUIRE(test.Read("a-third-data-file.parquet", {test.descriptors[i]}) == (read ? string() : owner_error));
	}
	for (auto &descriptor : test.descriptors) {
		REQUIRE_FALSE(IcebergDeleteExecutionStateTest::HasReadTasks(test.state, descriptor));
	}
}

TEST_CASE("Iceberg delete file read failure is published on every delete file of the claim that was not read",
          "[iceberg_planning]") {
	const auto task_size = IcebergDeleteExecutionState::DELETE_FILES_PER_READ_TASK;
	idx_t delete_files = 0;
	idx_t failing_file = 0;
	idx_t read_files = 0;
	SECTION("A claim of three read tasks: the first is read, the second fails, the third is not run") {
		delete_files = 2 * task_size + 1;
		failing_file = task_size;
		read_files = task_size;
	}
	SECTION("A claim without read tasks") {
		delete_files = task_size;
	}
	// The caller is the only thread, so it runs the read tasks one after the other, in the order of the claim.
	DeleteFileLoadTest test(delete_files, {"SET threads=1", "SET async_threads=0"});
	auto &fs = FileSystem::GetFileSystem(*test.test.database.instance);
	fs.RegisterSubSystem(make_uniq<FailingDeleteFileSystem>(test.descriptors[failing_file].file_path));
	auto owner_error = test.Read(test.data_file, test.descriptors);
	fs.UnregisterSubSystem("FailingDeleteFileSystem");
	REQUIRE(StringUtil::Contains(owner_error, "Injected delete file read failure"));
	for (idx_t i = 0; i < test.descriptors.size(); i++) {
		auto &descriptor = test.descriptors[i];
		// Published, so that the read below cannot wait for it.
		REQUIRE(IcebergDeleteExecutionStateTest::Complete(test.state, descriptor));
		REQUIRE_FALSE(IcebergDeleteExecutionStateTest::HasReadTasks(test.state, descriptor));
		// What was read before the failure stays read. Everything else has the one error of the claim.
		REQUIRE(test.Read("another-data-file.parquet", {descriptor}) == (i < read_files ? string() : owner_error));
	}
}

TEST_CASE("Iceberg delete file read task that fails before it runs reaches the owner and waiter",
          "[iceberg_planning]") {
	// Two read tasks, and no thread besides the two callers below that could run them.
	DeleteFileLoadTest test(IcebergDeleteExecutionState::DELETE_FILES_PER_READ_TASK + 1,
	                        {"SET threads=2", "SET external_threads=2", "SET async_threads=0"});
	auto hook = test.test.connection.context->GetContext().GetRegisteredState().GetOrCreate<ThrowingTaskStartState>(
	    "throwing_task_start");
	auto &last = test.descriptors.back();
	auto gated = make_uniq<GatedManifestFileSystem>(test.descriptors.front().file_path, 0);
	auto &gate = *gated;
	auto &fs = FileSystem::GetFileSystem(*test.test.database.instance);
	fs.RegisterSubSystem(std::move(gated));
	// The claiming worker stays inside the open of the first delete file until the gate is released,
	auto owner = std::async(std::launch::async, [&] { return test.Read(test.data_file, test.descriptors); });
	auto owner_held = gate.WaitForReader();
	// so the next task to start is the second read task, on the waiting worker. Its start hook throws, which
	// the task executor records without running or cancelling the task.
	hook->Arm();
	auto waiter =
	    std::async(std::launch::async, [&] { return test.Read("another-data-file.parquet", test.descriptors); });
	auto start_failed = hook->WaitForThrow();
	// Always unblock before assertions or future destruction, including on failure.
	gate.Release();
	auto owner_error = owner.get();
	auto waiter_returned = waiter.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
	if (!waiter_returned) {
		for (auto &descriptor : test.descriptors) {
			IcebergDeleteExecutionStateTest::Abandon(test.state, descriptor);
		}
	}
	auto waiter_error = waiter.get();
	fs.UnregisterSubSystem("GatedManifestFileSystem");
	INFO(owner_error);
	REQUIRE(owner_held);
	REQUIRE(start_failed);
	// No worker waits for a delete file that nothing reads.
	REQUIRE(waiter_returned);
	REQUIRE(StringUtil::Contains(owner_error, "Injected task start failure"));
	REQUIRE(owner_error == waiter_error);
	REQUIRE(test.Read("a-third-data-file.parquet", {last}) == owner_error);
}

TEST_CASE("Iceberg interrupted delete file reads settle every claimed load", "[iceberg_planning]") {
	const auto task_size = IcebergDeleteExecutionState::DELETE_FILES_PER_READ_TASK;
	DeleteFileLoadTest test(2 * task_size + 1, {"SET threads=2", "SET external_threads=2", "SET async_threads=0"});
	auto &context = *test.test.connection.context;
	auto &fs = FileSystem::GetFileSystem(*test.test.database.instance);
	auto gated = make_uniq<GatedManifestFileSystem>(test.descriptors.front().file_path, 0);
	auto &gate = *gated;
	fs.RegisterSubSystem(std::move(gated));

	auto owner = std::async(std::launch::async, [&] { return test.Read(test.data_file, test.descriptors); });
	auto owner_held = gate.WaitForReader();
	auto first_load = IcebergDeleteExecutionStateTest::Load(test.state, test.descriptors.front());
	auto owners = first_load.use_count();
	context.Interrupt();
	auto waiter =
	    std::async(std::launch::async, [&] { return test.Read("another-data-file.parquet", test.descriptors); });
	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
	while (first_load.use_count() <= owners && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::yield();
	}
	auto waiter_registered = first_load.use_count() > owners;
	gate.Release();
	auto owner_error = owner.get();
	auto waiter_returned = waiter.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
	if (!waiter_returned) {
		for (auto &descriptor : test.descriptors) {
			IcebergDeleteExecutionStateTest::Abandon(test.state, descriptor);
		}
	}
	auto waiter_error = waiter.get();
	context.ClearInterrupt();
	fs.UnregisterSubSystem("GatedManifestFileSystem");

	INFO(owner_error);
	REQUIRE(owner_held);
	REQUIRE(waiter_registered);
	REQUIRE(waiter_returned);
	REQUIRE(StringUtil::Contains(owner_error, "Interrupted"));
	REQUIRE(owner_error == waiter_error);
	for (auto &descriptor : test.descriptors) {
		REQUIRE(IcebergDeleteExecutionStateTest::Complete(test.state, descriptor));
		REQUIRE_FALSE(IcebergDeleteExecutionStateTest::HasReadTasks(test.state, descriptor));
	}
	// Clearing the interrupt does not turn a cancelled cached load into a successful read.
	REQUIRE(test.Read(test.data_file, {test.descriptors.back()}) == owner_error);
}

TEST_CASE("Iceberg delete file waiters can finish before an unrelated read fails", "[iceberg_planning]") {
	const auto task_size = IcebergDeleteExecutionState::DELETE_FILES_PER_READ_TASK;
	DeleteFileLoadTest test(2 * task_size + 1, {"SET threads=2", "SET external_threads=2", "SET async_threads=0"});
	auto expected =
	    test.test.connection.Query("SELECT pos FROM read_parquet('" + test.descriptors.back().file_path + "')");
	REQUIRE_FALSE(expected->HasError());
	REQUIRE(expected->RowCount() == 1);
	auto expected_position = expected->Collection().GetValue(0, 0).GetValue<idx_t>();
	auto gated = make_uniq<GatedManifestFileSystem>(test.descriptors.front().file_path, 1);
	auto &gate = *gated;
	auto &fs = FileSystem::GetFileSystem(*test.test.database.instance);
	fs.RegisterSubSystem(std::move(gated));
	auto owner = std::async(std::launch::async, [&] { return test.Read(test.data_file, test.descriptors); });
	auto owner_held = gate.WaitForReader();
	// A duplicate descriptor must neither be read twice nor make this waiter depend on other files.
	auto waiter = std::async(std::launch::async, [&] {
		return test.Read(test.data_file, {test.descriptors.back(), test.descriptors.back()});
	});
	auto waiter_finished = waiter.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
	gate.Release();
	auto owner_error = owner.get();
	auto waiter_error = waiter.get();
	fs.UnregisterSubSystem("GatedManifestFileSystem");

	INFO(owner_error);
	REQUIRE(owner_held);
	REQUIRE(waiter_finished);
	REQUIRE(waiter_error.empty());
	REQUIRE(StringUtil::Contains(owner_error, "Injected delete manifest read failure"));
	// A later failure cannot overwrite the completed load or the waiter's assembled positions.
	REQUIRE(test.Read(test.data_file, {test.descriptors.back()}).empty());
	auto positions = test.state.GetExistingPositionalDeleteData(test.data_file);
	REQUIRE(positions);
	set<idx_t> deleted;
	positions->ToSet(deleted);
	REQUIRE(deleted == set<idx_t> {expected_position});
}

namespace {

IcebergPredicateStats MetricsBounds(const Value &lower, const Value &upper) {
	IcebergPredicateStats stats;
	stats.lower_bound = lower;
	stats.upper_bound = upper;
	stats.has_null = false;
	return stats;
}

void CheckMetrics(ClientContext &context, const ExpressionFilter &filter, const IcebergPredicateStats &stats,
                  IcebergMetricsMatch expected, const IcebergTransform &transform = IcebergTransform::Identity()) {
	INFO(filter.ToString("x"));
	INFO(transform.RawType());
	REQUIRE(IcebergPredicate::MatchBounds(context, filter, stats, transform, true) == expected);
	auto inclusive =
	    expected == IcebergMetricsMatch::ROWS_MUST_MATCH ? IcebergMetricsMatch::ROWS_MIGHT_MATCH : expected;
	REQUIRE(IcebergPredicate::MatchBounds(context, filter, stats, transform) == inclusive);
}

void CheckComparison(ClientContext &context, ExpressionType comparison, const Value &constant,
                     const IcebergPredicateStats &stats, IcebergMetricsMatch expected,
                     const IcebergTransform &transform = IcebergTransform::Identity()) {
	auto filter = ExpressionFilter::CreateComparisonFilter(comparison, constant);
	CheckMetrics(context, *filter, stats, expected, transform);
	ExpressionFilter reversed(BoundComparisonExpression::Create(
	    FlipComparisonExpression(comparison), make_uniq<BoundConstantExpression>(constant),
	    make_uniq<BoundReferenceExpression>(constant.type(), 0ULL)));
	CheckMetrics(context, reversed, stats, expected, transform);
}

void SetIntegerMetrics(IcebergDataFile &file, int32_t field_id, int32_t lower, int32_t upper) {
	auto lo = IcebergValue::SerializeValue(Value(lower), LogicalType::INTEGER, SerializeBound::LOWER_BOUND);
	auto hi = IcebergValue::SerializeValue(Value(upper), LogicalType::INTEGER, SerializeBound::UPPER_BOUND);
	REQUIRE_FALSE(lo.HasError());
	REQUIRE_FALSE(hi.HasError());
	file.lower_bounds[field_id] = lo.GetValue();
	file.upper_bounds[field_id] = hi.GetValue();
	file.value_counts[field_id] = file.record_count;
	file.null_value_counts[field_id] = 0;
}

IcebergManifestEntry MetricsEntry() {
	IcebergManifestEntry entry;
	entry.status = IcebergManifestEntryStatusType::ADDED;
	entry.data_file.content = IcebergManifestEntryContentType::DATA;
	entry.data_file.file_path = "data.parquet";
	entry.data_file.file_format = "parquet";
	entry.data_file.record_count = 10;
	entry.data_file.file_size_in_bytes = 100;
	return entry;
}

} // namespace

TEST_CASE("Iceberg strict metric steps preserve resolution and reject overflow", "[iceberg_metrics]") {
	Value result;
	for (auto &type :
	     vector<LogicalType> {LogicalType::TINYINT, LogicalType::SMALLINT, LogicalType::INTEGER, LogicalType::BIGINT,
	                          LogicalType::HUGEINT, LogicalType::UTINYINT, LogicalType::USMALLINT,
	                          LogicalType::UINTEGER, LogicalType::UBIGINT, LogicalType::UHUGEINT}) {
		INFO(type.ToString());
		REQUIRE(IcebergTryIncrement(Value(0).DefaultCastAs(type), result));
		REQUIRE(result.type() == type);
		REQUIRE(result == Value(1).DefaultCastAs(type));
		REQUIRE(IcebergTryDecrement(Value(1).DefaultCastAs(type), result));
		REQUIRE(result.type() == type);
		REQUIRE(result == Value(0).DefaultCastAs(type));
		REQUIRE_FALSE(IcebergTryIncrement(Value::MaximumValue(type), result));
		REQUIRE_FALSE(IcebergTryDecrement(Value::MinimumValue(type), result));
		REQUIRE_FALSE(IcebergTryIncrement(Value(type), result));
	}
	for (auto width : {4, 9, 18, 38}) {
		auto type = LogicalType::DECIMAL(width, 2);
		INFO(type.ToString());
		REQUIRE(IcebergTryIncrement(Value("-0.01").DefaultCastAs(type), result));
		REQUIRE(result.type() == type);
		REQUIRE(result == Value("0.00").DefaultCastAs(type));
		REQUIRE(IcebergTryDecrement(Value("0.00").DefaultCastAs(type), result));
		REQUIRE(result.type() == type);
		REQUIRE(result == Value("-0.01").DefaultCastAs(type));
		auto limit = string(width - 2, '9') + ".99";
		REQUIRE_FALSE(IcebergTryIncrement(Value(limit).DefaultCastAs(type), result));
		REQUIRE_FALSE(IcebergTryDecrement(Value("-" + limit).DefaultCastAs(type), result));
	}
	for (auto &type : vector<LogicalType> {LogicalType::TIMESTAMP, LogicalType::TIMESTAMP_TZ, LogicalType::TIMESTAMP_NS,
	                                       LogicalType::TIMESTAMP_TZ_NS}) {
		INFO(type.ToString());
		bool nanos = type.id() == LogicalTypeId::TIMESTAMP_NS || type.id() == LogicalTypeId::TIMESTAMP_TZ_NS;
		auto before_epoch =
		    Value(nanos ? "1969-12-31 23:59:59.999999999" : "1969-12-31 23:59:59.999999").DefaultCastAs(type);
		auto epoch = Value("1970-01-01 00:00:00").DefaultCastAs(type);
		REQUIRE(IcebergTryIncrement(before_epoch, result));
		REQUIRE(result.type() == type);
		REQUIRE(result == epoch);
		REQUIRE(IcebergTryDecrement(epoch, result));
		REQUIRE(result == before_epoch);
		REQUIRE_FALSE(IcebergTryIncrement(Value::MaximumValue(type), result));
		for (auto infinity : {"infinity", "-infinity"}) {
			REQUIRE_FALSE(IcebergTryIncrement(Value(infinity).DefaultCastAs(type), result));
			REQUIRE_FALSE(IcebergTryDecrement(Value(infinity).DefaultCastAs(type), result));
		}
	}
	REQUIRE(IcebergTryIncrement(Value::DATE(2000, 2, 28), result));
	REQUIRE(result == Value::DATE(2000, 2, 29));
	REQUIRE(IcebergTryDecrement(Value::DATE(2000, 3, 1), result));
	REQUIRE(result == Value::DATE(2000, 2, 29));
	REQUIRE_FALSE(IcebergTryIncrement(Value::DATE(date_t(date_t::infinity().days - 1)), result));
	REQUIRE_FALSE(IcebergTryDecrement(Value::DATE(date_t(date_t::ninfinity().days + 1)), result));
	for (auto infinity : {"infinity", "-infinity"}) {
		REQUIRE_FALSE(IcebergTryIncrement(Value(infinity).DefaultCastAs(LogicalType::DATE), result));
		REQUIRE_FALSE(IcebergTryDecrement(Value(infinity).DefaultCastAs(LogicalType::DATE), result));
	}
	for (auto &value : vector<Value> {Value(), Value("abc"), Value::DOUBLE(1), Value::FLOAT(1), Value::BOOLEAN(true),
	                                  Value::BLOB_RAW(string("abc"))}) {
		REQUIRE_FALSE(IcebergTryIncrement(value, result));
		REQUIRE_FALSE(IcebergTryDecrement(value, result));
	}
}

TEST_CASE("Iceberg strict identity metrics distinguish all some and no matching rows", "[iceberg_metrics]") {
	DuckDB database(nullptr);
	Connection connection(database);
	auto &context = *connection.context;
	auto stats = MetricsBounds(Value(10), Value(20));
	using Match = IcebergMetricsMatch;
	for (auto comparison :
	     {ExpressionType::COMPARE_EQUAL, ExpressionType::COMPARE_LESSTHAN, ExpressionType::COMPARE_LESSTHANOREQUALTO,
	      ExpressionType::COMPARE_GREATERTHAN, ExpressionType::COMPARE_GREATERTHANOREQUALTO}) {
		for (auto constant : {9, 10, 15, 20, 21}) {
			// Evaluate every possible row in this small domain independently of the metrics evaluator.
			auto filter = ExpressionFilter::CreateComparisonFilter(comparison, Value(constant));
			idx_t matches = 0;
			for (int row = 10; row <= 20; row++) {
				matches += filter->EvaluateWithConstant(context, Value(row));
			}
			auto expected = matches == 0    ? Match::ROWS_CANNOT_MATCH
			                : matches == 11 ? Match::ROWS_MUST_MATCH
			                                : Match::ROWS_MIGHT_MATCH;
			CheckComparison(context, comparison, Value(constant), stats, expected);
		}
	}
	auto singleton = MetricsBounds(Value(10), Value(10));
	CheckComparison(context, ExpressionType::COMPARE_EQUAL, Value(10), singleton, Match::ROWS_MUST_MATCH);
	singleton.has_null = true;
	CheckComparison(context, ExpressionType::COMPARE_EQUAL, Value(10), singleton, Match::ROWS_MIGHT_MATCH);
	singleton.has_null = false;
	singleton.lower_bound.reset();
	CheckComparison(context, ExpressionType::COMPARE_EQUAL, Value(10), singleton, Match::ROWS_MIGHT_MATCH);
	CheckComparison(context, ExpressionType::COMPARE_EQUAL, Value(LogicalType::INTEGER), stats,
	                Match::ROWS_CANNOT_MATCH);

	auto floating = MetricsBounds(Value::DOUBLE(10), Value::DOUBLE(20));
	CheckComparison(context, ExpressionType::COMPARE_LESSTHAN, Value::DOUBLE(30), floating, Match::ROWS_MIGHT_MATCH);
	floating.has_nan = true;
	CheckComparison(context, ExpressionType::COMPARE_LESSTHAN, Value::DOUBLE(30), floating, Match::ROWS_MIGHT_MATCH);
	CheckComparison(context, ExpressionType::COMPARE_GREATERTHAN, Value::DOUBLE(30), floating, Match::ROWS_MIGHT_MATCH);
	floating.has_nan = false;
	CheckComparison(context, ExpressionType::COMPARE_LESSTHAN, Value::DOUBLE(30), floating, Match::ROWS_MUST_MATCH);
	CheckComparison(context, ExpressionType::COMPARE_GREATERTHAN, Value::DOUBLE(30), floating,
	                Match::ROWS_CANNOT_MATCH);
}

TEST_CASE("Iceberg strict null IN conjunction and optional filters remain conservative", "[iceberg_metrics]") {
	DuckDB database(nullptr);
	Connection connection(database);
	auto &context = *connection.context;
	using Match = IcebergMetricsMatch;
	auto stats = MetricsBounds(Value(10), Value(10));
	ExpressionFilter is_null(ExpressionFilter::CreateNullCheckExpression(
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL), ExpressionType::OPERATOR_IS_NULL));
	ExpressionFilter not_null(ExpressionFilter::CreateNullCheckExpression(
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL), ExpressionType::OPERATOR_IS_NOT_NULL));
	CheckMetrics(context, is_null, stats, Match::ROWS_CANNOT_MATCH);
	CheckMetrics(context, not_null, stats, Match::ROWS_MUST_MATCH);
	stats.has_null = true;
	CheckMetrics(context, is_null, stats, Match::ROWS_MIGHT_MATCH);
	CheckMetrics(context, not_null, stats, Match::ROWS_MIGHT_MATCH);
	stats.has_not_null = false;
	stats.lower_bound.reset();
	stats.upper_bound.reset();
	CheckMetrics(context, is_null, stats, Match::ROWS_MUST_MATCH);
	CheckMetrics(context, not_null, stats, Match::ROWS_CANNOT_MATCH);
	stats = MetricsBounds(Value(10), Value(10));
	ExpressionFilter in(ExpressionFilter::CreateInExpression(
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL), {Value(5), Value(10), Value(25)}));
	CheckMetrics(context, in, stats, Match::ROWS_MUST_MATCH);
	stats.upper_bound = Value(20);
	CheckMetrics(context, in, stats, Match::ROWS_MIGHT_MATCH);
	stats.lower_bound = Value(11);
	CheckMetrics(context, in, stats, Match::ROWS_CANNOT_MATCH);

	stats = MetricsBounds(Value(10), Value(20));
	for (auto upper : {9, 15, 20}) {
		auto conjunction = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
		conjunction->GetChildrenMutable().push_back(
		    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value(10))
		        ->expr->Copy());
		conjunction->GetChildrenMutable().push_back(
		    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHANOREQUALTO, Value(upper))
		        ->expr->Copy());
		ExpressionFilter filter(std::move(conjunction));
		CheckMetrics(context, filter, stats,
		             upper == 9    ? Match::ROWS_CANNOT_MATCH
		             : upper == 20 ? Match::ROWS_MUST_MATCH
		                           : Match::ROWS_MIGHT_MATCH);
	}
	for (bool selectivity : {false, true}) {
		for (auto constant : {5, 25}) {
			auto child = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHAN, Value(constant));
			ExpressionFilter optional(
			    selectivity
			        ? CreateSelectivityOptionalFilterExpression(child->expr->Copy(), LogicalType::INTEGER, 0.5, 1)
			        : CreateOptionalFilterExpression(child->expr->Copy(), LogicalType::INTEGER));
			CheckMetrics(context, optional, stats, constant == 5 ? Match::ROWS_MIGHT_MATCH : Match::ROWS_CANNOT_MATCH);
		}
	}
}

TEST_CASE("Iceberg strict floating file bounds account for NaNs and missing metrics", "[iceberg_metrics]") {
	using Match = IcebergMetricsMatch;
	for (auto &type : vector<LogicalType> {LogicalType::FLOAT, LogicalType::DOUBLE}) {
		INFO(type.ToString());
		PlanningTest test;
		Query(test.connection, "CREATE TABLE lake.default.t (x " + type.ToString() + ", p INTEGER)");
		auto bound = test.Bind();
		auto &base = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
		auto metadata = base.GetMetadata().Copy();
		auto &schema = base.GetSchema();
		auto field_id = schema.columns[0]->id;
		// An evolved spec can retain a void source alongside a live partition field.
		// The void value cannot settle x's filter, so coverage must come from file metrics.
		auto spec = PartitionSpec();
		spec.fields[0].source_id = field_id;
		spec.fields[0].transform = IcebergTransform("void");
		auto live_field = spec.fields[0];
		live_field.source_id = schema.columns[1]->id;
		live_field.partition_field_id = 1001;
		live_field.transform = IcebergTransform::Identity();
		spec.fields.push_back(live_field);
		metadata.partition_specs.emplace(spec.spec_id, spec);
		IcebergManifest manifest(spec.spec_id, IcebergManifestContentType::DATA, 1);
		auto entry = MetricsEntry();
		auto &file = entry.data_file;
		file.partition_info = {{1000, Value(type)}, {1001, Value(1)}};
		file.record_count = 2;
		file.value_counts[field_id] = 2;
		file.null_value_counts[field_id] = 0;
		IcebergTableFilters not_null_filters;
		not_null_filters.PushFilter(
		    ColumnIndex(0),
		    make_uniq<ExpressionFilter>(ExpressionFilter::CreateNullCheckExpression(
		        make_uniq<BoundReferenceExpression>(type, 0ULL), ExpressionType::OPERATOR_IS_NOT_NULL)));
		IcebergFilePruner not_null_pruner(*test.connection.context, metadata, schema, not_null_filters);
		CHECK(not_null_pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file) ==
		      Match::ROWS_MIGHT_MATCH);
		CHECK(not_null_pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) ==
		      Match::ROWS_MUST_MATCH);

		auto zero = Value(0).DefaultCastAs(type);
		auto one = Value(1).DefaultCastAs(type);
		auto two = Value(2).DefaultCastAs(type);
		auto nan = Value("NaN").DefaultCastAs(type);
		file.lower_bounds[field_id] = IcebergValue::SerializeValue(one, type, SerializeBound::LOWER_BOUND).GetValue();
		file.upper_bounds[field_id] = IcebergValue::SerializeValue(one, type, SerializeBound::UPPER_BOUND).GetValue();
		auto check = [&](ExpressionType comparison, const Value &constant, Match expected) {
			auto filter = ExpressionFilter::CreateComparisonFilter(comparison, constant);
			INFO(filter->ToString("x"));
			IcebergTableFilters filters;
			filters.PushFilter(ColumnIndex(0), std::move(filter));
			IcebergFilePruner pruner(*test.connection.context, metadata, schema, filters);
			CHECK(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) == expected);
			CHECK(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file) ==
			      (expected == Match::ROWS_MUST_MATCH ? Match::ROWS_MIGHT_MATCH : expected));
		};
		for (auto nan_count : {-1, 0, 1}) {
			INFO(nan_count);
			if (nan_count >= 0) {
				file.nan_value_counts[field_id] = nan_count;
			}
			auto finite_only = nan_count == 0 ? Match::ROWS_MUST_MATCH : Match::ROWS_MIGHT_MATCH;
			// Equal finite bounds cannot rule out a matching NaN unless the count is known to be zero.
			check(ExpressionType::COMPARE_NOTEQUAL, one,
			      nan_count == 0 ? Match::ROWS_CANNOT_MATCH : Match::ROWS_MIGHT_MATCH);
			check(ExpressionType::COMPARE_LESSTHAN, two, finite_only);
			check(ExpressionType::COMPARE_LESSTHANOREQUALTO, one, finite_only);
			check(ExpressionType::COMPARE_EQUAL, one, finite_only);
			check(ExpressionType::COMPARE_LESSTHAN, nan, finite_only);
			// NaN sorts above finite values, so it cannot invalidate these coverage proofs.
			check(ExpressionType::COMPARE_GREATERTHAN, zero, Match::ROWS_MUST_MATCH);
			check(ExpressionType::COMPARE_GREATERTHANOREQUALTO, one, Match::ROWS_MUST_MATCH);
			check(ExpressionType::COMPARE_LESSTHANOREQUALTO, nan, Match::ROWS_MUST_MATCH);
		}
		file.nan_value_counts[field_id] = 0;
		file.null_value_counts[field_id] = 1;
		check(ExpressionType::COMPARE_GREATERTHAN, zero, Match::ROWS_MIGHT_MATCH);
		file.null_value_counts.clear();
		check(ExpressionType::COMPARE_GREATERTHAN, zero, Match::ROWS_MIGHT_MATCH);
		file.null_value_counts[field_id] = 0;
		file.lower_bounds.clear();
		check(ExpressionType::COMPARE_GREATERTHAN, zero, Match::ROWS_MIGHT_MATCH);
	}
}

TEST_CASE("Iceberg OR combines strict and inclusive matches in either child order", "[iceberg_metrics]") {
	DuckDB database(nullptr);
	Connection connection(database);
	auto &context = *connection.context;
	using Match = IcebergMetricsMatch;
	const auto any = ExpressionType::CONJUNCTION_OR;
	const auto all = ExpressionType::CONJUNCTION_AND;
	auto compare = [](ExpressionType op, int value) {
		return ExpressionFilter::CreateComparisonFilter(op, Value(value));
	};
	auto none = compare(ExpressionType::COMPARE_LESSTHAN, 10);
	auto some = compare(ExpressionType::COMPARE_EQUAL, 15);
	auto every = compare(ExpressionType::COMPARE_GREATERTHANOREQUALTO, 10);
	auto stats = MetricsBounds(Value(10), Value(20));

	auto check_pair = [&](const ExpressionFilter &a, const ExpressionFilter &b, Match expected) {
		CheckMetrics(context,
		             ExpressionFilter(make_uniq<BoundConjunctionExpression>(any, a.expr->Copy(), b.expr->Copy())),
		             stats, expected);
		CheckMetrics(context,
		             ExpressionFilter(make_uniq<BoundConjunctionExpression>(any, b.expr->Copy(), a.expr->Copy())),
		             stats, expected);
	};
	check_pair(*none, *none, Match::ROWS_CANNOT_MATCH);
	check_pair(*none, *some, Match::ROWS_MIGHT_MATCH);
	check_pair(*some, *some, Match::ROWS_MIGHT_MATCH);
	check_pair(*none, *every, Match::ROWS_MUST_MATCH);
	check_pair(*some, *every, Match::ROWS_MUST_MATCH);
	check_pair(*every, *every, Match::ROWS_MUST_MATCH);

	// An optional comparison cannot prove that every row matches. A required sibling still can.
	ExpressionFilter optional(CreateOptionalFilterExpression(every->expr->Copy(), LogicalType::INTEGER));
	check_pair(optional, *none, Match::ROWS_MIGHT_MATCH);
	check_pair(optional, *every, Match::ROWS_MUST_MATCH);
	ExpressionFilter nested(make_uniq<BoundConjunctionExpression>(all, some->expr->Copy(), none->expr->Copy()));
	check_pair(nested, *none, Match::ROWS_CANNOT_MATCH);
	check_pair(nested, *some, Match::ROWS_MIGHT_MATCH);

	// The >= arm no longer covers rows with NULL. Adding an IS NULL arm must keep the file.
	stats.has_null = true;
	check_pair(*none, *every, Match::ROWS_MIGHT_MATCH);
	ExpressionFilter is_null(ExpressionFilter::CreateNullCheckExpression(
	    make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL), ExpressionType::OPERATOR_IS_NULL));
	check_pair(*none, is_null, Match::ROWS_MIGHT_MATCH);
	stats.has_not_null = false;
	stats.lower_bound.reset();
	stats.upper_bound.reset();
	check_pair(*some, *every, Match::ROWS_CANNOT_MATCH);
	check_pair(*some, is_null, Match::ROWS_MUST_MATCH);
}

TEST_CASE("Iceberg NOT IN uses only provable exclusions", "[iceberg_metrics]") {
	DuckDB database(nullptr);
	Connection connection(database);
	auto &context = *connection.context;
	using Match = IcebergMetricsMatch;
	auto ref = [] {
		return make_uniq<BoundReferenceExpression>(LogicalType::INTEGER, 0ULL);
	};
	auto negate = [](unique_ptr<Expression> child) {
		auto op = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
		op->GetChildrenMutable().push_back(std::move(child));
		return ExpressionFilter(std::move(op));
	};
	auto excluded = [&](vector<Value> values) {
		return negate(ExpressionFilter::CreateInExpression(ref(), std::move(values)));
	};
	auto singleton = MetricsBounds(Value(10), Value(10));
	auto mixed = MetricsBounds(Value(10), Value(20));
	auto list = excluded({Value(5), Value(10), Value(10)});
	CheckMetrics(context, list, singleton, Match::ROWS_CANNOT_MATCH);
	CheckMetrics(context, list, mixed, Match::ROWS_MIGHT_MATCH);
	CheckMetrics(context, excluded({Value(5), Value(20)}), mixed, Match::ROWS_MIGHT_MATCH);
	// truncate[1] identifies the source integer. truncate[10] can represent 10 through 19.
	CheckMetrics(context, list, singleton, Match::ROWS_CANNOT_MATCH, IcebergTransform("truncate[1]"));
	CheckMetrics(context, list, singleton, Match::ROWS_MIGHT_MATCH, IcebergTransform("truncate[10]"));
	for (bool missing_upper : {false, true}) {
		auto partial = singleton;
		(missing_upper ? partial.upper_bound : partial.lower_bound).reset();
		CheckMetrics(context, list, partial, Match::ROWS_MIGHT_MATCH);
		CheckComparison(context, ExpressionType::COMPARE_NOTEQUAL, Value(10), partial, Match::ROWS_MIGHT_MATCH);
	}
	IcebergPredicateStats missing;
	CheckMetrics(context, list, missing, Match::ROWS_MIGHT_MATCH);
	missing.has_not_null = false;
	CheckMetrics(context, list, missing, Match::ROWS_CANNOT_MATCH);

	// No non-NULL probe can make NOT IN true when any list member is NULL.
	auto null = Value(LogicalType::INTEGER);
	CheckMetrics(context, excluded({null, Value(5)}), mixed, Match::ROWS_CANNOT_MATCH);
	CheckMetrics(context, excluded({Value(5), null}), mixed, Match::ROWS_CANNOT_MATCH);

	// CAST(x AS BOOLEAN) changes which values are equal. The bounds still describe integer x.
	auto cast = BoundCastExpression::AddCastToType(context, ref(), LogicalType::BOOLEAN);
	CheckMetrics(context, negate(ExpressionFilter::CreateInExpression(std::move(cast), {Value::BOOLEAN(false)})),
	             MetricsBounds(Value(0), Value(10)), Match::ROWS_MIGHT_MATCH);
	// b NOT IN (false, b IS NULL) is true for true rows and false for false rows.
	auto bool_ref = [] {
		return make_uniq<BoundReferenceExpression>(LogicalType::BOOLEAN, 0ULL);
	};
	auto in = ExpressionFilter::CreateInExpression(bool_ref(), {Value::BOOLEAN(false)});
	in->Cast<BoundOperatorExpression>().GetChildrenMutable().push_back(
	    ExpressionFilter::CreateNullCheckExpression(bool_ref(), ExpressionType::OPERATOR_IS_NULL));
	CheckMetrics(context, negate(std::move(in)), MetricsBounds(Value::BOOLEAN(false), Value::BOOLEAN(true)),
	             Match::ROWS_MIGHT_MATCH);
	mixed.has_null = true;
	CheckMetrics(context, negate(ExpressionFilter::CreateNullCheckExpression(ref(), ExpressionType::OPERATOR_IS_NULL)),
	             mixed, Match::ROWS_MIGHT_MATCH);
}

TEST_CASE("Iceberg ignores an unreadable partition bound and still uses other pruning evidence", "[iceberg_metrics]") {
	using Match = IcebergMetricsMatch;
	PlanningTest test;
	Query(test.connection, "CREATE TABLE lake.default.t (x INTEGER, y INTEGER) PARTITIONED BY (x, y)");
	auto bound = test.Bind();
	auto &base = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
	auto &metadata = base.GetMetadata();
	auto &spec = metadata.GetLatestPartitionSpec();
	auto schema = LogicalType::STRUCT({{"x", LogicalType::INTEGER}, {"y", LogicalType::INTEGER}});
	auto filters = Filters(*test.connection.context, schema, "x = 42 AND y = 7");
	IcebergFilePruner pruner(*test.connection.context, metadata, base.GetSchema(), filters);
	IcebergManifest manifest(spec.spec_id, IcebergManifestContentType::DATA, 1);
	auto entry = MetricsEntry();
	auto &file = entry.data_file;
	file.partition_info = {{spec.fields[0].partition_field_id, Value("not an integer")},
	                       {spec.fields[1].partition_field_id, Value(7)}};

	// With no usable evidence for x, the file can neither be skipped nor guaranteed to match.
	CHECK(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file) == Match::ROWS_MIGHT_MATCH);
	CHECK(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) == Match::ROWS_MIGHT_MATCH);

	file.partition_info[1].value = Value(8);
	CHECK(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file) == Match::ROWS_CANNOT_MATCH);
	file.partition_info[1].value = Value(7);
	SetIntegerMetrics(file, spec.fields[0].source_id, 43, 43);
	CHECK(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file) == Match::ROWS_CANNOT_MATCH);
	SetIntegerMetrics(file, spec.fields[0].source_id, 42, 42);
	CHECK(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) == Match::ROWS_MUST_MATCH);
}

TEST_CASE("Iceberg strict floating identity partitions need no file metrics", "[iceberg_metrics]") {
	using Match = IcebergMetricsMatch;
	for (auto &type : vector<LogicalType> {LogicalType::FLOAT, LogicalType::DOUBLE}) {
		INFO(type.ToString());
		PlanningTest test;
		Query(test.connection, "CREATE TABLE lake.default.t (x " + type.ToString() + ")");
		auto bound = test.Bind();
		auto &base = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
		auto metadata = base.GetMetadata().Copy();
		auto spec = PartitionSpec();
		spec.fields[0].source_id = base.GetSchema().columns[0]->id;
		metadata.partition_specs.emplace(spec.spec_id, spec);
		IcebergManifest manifest(spec.spec_id, IcebergManifestContentType::DATA, 1);
		auto entry = MetricsEntry();
		auto check = [&](ExpressionType comparison, const Value &constant, Match expected) {
			auto filter = ExpressionFilter::CreateComparisonFilter(comparison, constant);
			INFO(filter->ToString("x"));
			IcebergTableFilters filters;
			filters.PushFilter(ColumnIndex(0), std::move(filter));
			IcebergFilePruner pruner(*test.connection.context, metadata, base.GetSchema(), filters);
			CHECK(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) == expected);
			CHECK(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file) ==
			      (expected == Match::ROWS_MUST_MATCH ? Match::ROWS_MIGHT_MATCH : expected));
		};
		auto nan = Value("NaN").DefaultCastAs(type);
		for (auto literal : {"1", "Infinity", "NaN"}) {
			INFO(literal);
			auto partition = Value(literal).DefaultCastAs(type);
			entry.data_file.partition_info = {{1000, partition}};
			check(ExpressionType::COMPARE_EQUAL, partition, Match::ROWS_MUST_MATCH);
			check(ExpressionType::COMPARE_GREATERTHAN, Value(0).DefaultCastAs(type), Match::ROWS_MUST_MATCH);
			check(ExpressionType::COMPARE_LESSTHANOREQUALTO, nan, Match::ROWS_MUST_MATCH);
			check(ExpressionType::COMPARE_LESSTHAN, nan,
			      string(literal) == "NaN" ? Match::ROWS_CANNOT_MATCH : Match::ROWS_MUST_MATCH);
			check(ExpressionType::COMPARE_EQUAL, nan,
			      string(literal) == "NaN" ? Match::ROWS_MUST_MATCH : Match::ROWS_CANNOT_MATCH);
		}
		entry.data_file.partition_info = {{1000, Value(type)}};
		check(ExpressionType::COMPARE_EQUAL, Value(1).DefaultCastAs(type), Match::ROWS_CANNOT_MATCH);
		check(ExpressionType::COMPARE_EQUAL, nan, Match::ROWS_CANNOT_MATCH);
	}
}

TEST_CASE("Iceberg strict equality recognizes single-value truncated partitions", "[iceberg_metrics]") {
	DuckDB database(nullptr);
	Connection connection(database);
	auto &context = *connection.context;
	using Match = IcebergMetricsMatch;
	IcebergTransform transform("truncate[1]");
	for (auto &type :
	     vector<LogicalType> {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::DECIMAL(4, 2),
	                          LogicalType::DECIMAL(9, 2), LogicalType::DECIMAL(18, 2), LogicalType::DECIMAL(38, 2)}) {
		INFO(type.ToString());
		bool decimal = type.id() == LogicalTypeId::DECIMAL;
		for (auto literal : {decimal ? "-0.01" : "-1", "0", "1"}) {
			auto value = Value(literal).DefaultCastAs(type);
			auto partition = transform.ApplyTransform(value);
			auto stats = MetricsBounds(partition, partition);
			CheckComparison(context, ExpressionType::COMPARE_EQUAL, value, stats, Match::ROWS_MUST_MATCH, transform);
			Value successor;
			REQUIRE(IcebergTryIncrement(value, successor));
			CheckComparison(context, ExpressionType::COMPARE_EQUAL, successor, stats, Match::ROWS_CANNOT_MATCH,
			                transform);
			stats.has_null = true;
			CheckComparison(context, ExpressionType::COMPARE_EQUAL, value, stats, Match::ROWS_MIGHT_MATCH, transform);
		}
	}
	// Missing predecessor/successor values must leave the strict projection conservative.
	for (auto &boundary :
	     vector<Value> {Value::MinimumValue(LogicalType::INTEGER), Value::MaximumValue(LogicalType::INTEGER)}) {
		CheckComparison(context, ExpressionType::COMPARE_EQUAL, boundary, MetricsBounds(boundary, boundary),
		                Match::ROWS_MIGHT_MATCH, transform);
	}
}

TEST_CASE("Iceberg truncate projections respect wrapped integer partitions", "[iceberg_metrics]") {
	DuckDB database(nullptr);
	Connection connection(database);
	auto &context = *connection.context;
	using Match = IcebergMetricsMatch;
	IcebergTransform transform("truncate[7]");
	for (auto type : {LogicalType::INTEGER, LogicalType::BIGINT}) {
		auto minimum = Value::MinimumValue(type);
		auto wrapped = transform.ApplyTransform(minimum);
		auto stats = MetricsBounds(wrapped, wrapped);
		auto zero = Value::Numeric(type, 0);
		CheckComparison(context, ExpressionType::COMPARE_GREATERTHAN, zero, stats, Match::ROWS_CANNOT_MATCH, transform);
		CheckComparison(context, ExpressionType::COMPARE_LESSTHAN, zero, stats, Match::ROWS_MUST_MATCH, transform);
		CheckComparison(context, ExpressionType::COMPARE_LESSTHAN, minimum, stats, Match::ROWS_CANNOT_MATCH, transform);

		// At width 7 an ordinary key can sort above the wrapped INTEGER key. A mixed summary can match either side.
		auto mixed = MetricsBounds(zero, MaxValue(wrapped, transform.ApplyTransform(Value::MaximumValue(type))));
		CheckComparison(context, ExpressionType::COMPARE_GREATERTHAN, zero, mixed, Match::ROWS_MIGHT_MATCH, transform);
		CheckComparison(context, ExpressionType::COMPARE_LESSTHAN, zero, mixed, Match::ROWS_MIGHT_MATCH, transform);
	}
	// A manifest rewritten after int -> long promotion can store the old wrapped int key in a long.
	auto old_min = Value::BIGINT(NumericLimits<int32_t>::Minimum());
	auto old_key = Value::BIGINT(2147483646);
	CheckComparison(context, ExpressionType::COMPARE_EQUAL, old_min, MetricsBounds(old_key, old_key),
	                Match::ROWS_MIGHT_MATCH, IcebergTransform("truncate[10]"));

	// Older int writers could even put 2147483646 in partition -2147483647 through intermediate overflow.
	auto legacy_key = Value::INTEGER(-2147483647);
	CheckComparison(context, ExpressionType::COMPARE_GREATERTHAN, Value(0), MetricsBounds(legacy_key, legacy_key),
	                Match::ROWS_MIGHT_MATCH, IcebergTransform("truncate[2147483647]"));
}

TEST_CASE("Iceberg strict partition projections respect discrete boundaries", "[iceberg_metrics]") {
	DuckDB database(nullptr);
	Connection connection(database);
	auto &context = *connection.context;
	using Match = IcebergMetricsMatch;
	for (auto &type :
	     vector<LogicalType> {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::DECIMAL(4, 2),
	                          LogicalType::DECIMAL(9, 2), LogicalType::DECIMAL(18, 2), LogicalType::DECIMAL(38, 2)}) {
		bool decimal = type.id() == LogicalTypeId::DECIMAL;
		for (bool negative : {false, true}) {
			auto start =
			    Value(negative ? (decimal ? "-1.00" : "-100") : (decimal ? "1.00" : "100")).DefaultCastAs(type);
			auto end = Value(negative ? (decimal ? "-0.01" : "-1") : (decimal ? "1.99" : "199")).DefaultCastAs(type);
			auto stats = MetricsBounds(start, start);
			IcebergTransform transform("truncate[100]");
			CheckComparison(context, ExpressionType::COMPARE_GREATERTHANOREQUALTO, start, stats, Match::ROWS_MUST_MATCH,
			                transform);
			CheckComparison(context, ExpressionType::COMPARE_GREATERTHAN, start, stats, Match::ROWS_MIGHT_MATCH,
			                transform);
			CheckComparison(context, ExpressionType::COMPARE_LESSTHANOREQUALTO, end, stats, Match::ROWS_MUST_MATCH,
			                transform);
			CheckComparison(context, ExpressionType::COMPARE_LESSTHAN, end, stats, Match::ROWS_MIGHT_MATCH, transform);
			CheckComparison(context, ExpressionType::COMPARE_EQUAL, start, stats, Match::ROWS_MIGHT_MATCH, transform);
		}
	}
	for (auto &type : vector<LogicalType> {LogicalType::DATE, LogicalType::TIMESTAMP, LogicalType::TIMESTAMP_TZ,
	                                       LogicalType::TIMESTAMP_NS, LogicalType::TIMESTAMP_TZ_NS}) {
		for (auto transform_name : {"year", "month", "day", "hour"}) {
			if (type.id() == LogicalTypeId::DATE && string(transform_name) == "hour") {
				continue;
			}
			INFO(type.ToString());
			INFO(transform_name);
			IcebergTransform transform(transform_name);
			auto first = Value("2024-01-01").DefaultCastAs(type);
			auto next = Value(string(transform_name) == "year"    ? "2025-01-01"
			                  : string(transform_name) == "month" ? "2024-02-01"
			                  : string(transform_name) == "day"   ? "2024-01-02"
			                                                      : "2024-01-01 01:00:00")
			                .DefaultCastAs(type);
			Value last;
			REQUIRE(IcebergTryDecrement(next, last));
			auto partition = transform.ApplyTransform(first);
			auto stats = MetricsBounds(partition, partition);
			CheckComparison(context, ExpressionType::COMPARE_GREATERTHANOREQUALTO, first, stats, Match::ROWS_MUST_MATCH,
			                transform);
			CheckComparison(context, ExpressionType::COMPARE_LESSTHANOREQUALTO, last, stats, Match::ROWS_MUST_MATCH,
			                transform);
			CheckComparison(context, ExpressionType::COMPARE_GREATERTHAN, first, stats, Match::ROWS_MIGHT_MATCH,
			                transform);
			auto equality = type.id() == LogicalTypeId::DATE && string(transform_name) == "day"
			                    ? Match::ROWS_MUST_MATCH
			                    : Match::ROWS_MIGHT_MATCH;
			CheckComparison(context, ExpressionType::COMPARE_EQUAL, first, stats, equality, transform);
			// A legacy writer can put a pre-epoch row in partition zero by truncating toward zero.
			auto epoch = Value("1970-01-01").DefaultCastAs(type);
			auto legacy = MetricsBounds(Value(0), Value(0));
			CheckComparison(context, ExpressionType::COMPARE_GREATERTHANOREQUALTO, epoch, legacy,
			                Match::ROWS_MIGHT_MATCH, transform);
			CheckComparison(context, ExpressionType::COMPARE_EQUAL, epoch, legacy, Match::ROWS_MIGHT_MATCH, transform);
		}
	}
	auto stats = MetricsBounds(Value("abc"), Value("abc"));
	CheckComparison(context, ExpressionType::COMPARE_LESSTHAN, Value("abd"), stats, Match::ROWS_MUST_MATCH,
	                IcebergTransform("truncate[3]"));
	CheckComparison(context, ExpressionType::COMPARE_EQUAL, Value("abcdef"), stats, Match::ROWS_MIGHT_MATCH,
	                IcebergTransform("truncate[3]"));
	auto bucket = IcebergTransform("bucket[4]");
	auto partition = bucket.ApplyTransform(Value(10));
	stats = MetricsBounds(partition, partition);
	CheckComparison(context, ExpressionType::COMPARE_EQUAL, Value(10), stats, Match::ROWS_MIGHT_MATCH, bucket);
	stats = MetricsBounds(Value(LogicalType::INTEGER), Value(LogicalType::INTEGER));
	stats.has_null = true;
	CheckComparison(context, ExpressionType::COMPARE_EQUAL, Value(10), stats, Match::ROWS_MIGHT_MATCH,
	                IcebergTransform("void"));

	// 22:30 belongs to hour -2, or -1 with the old rounding. Hour 0 is still out of range.
	auto before_epoch = Value("1969-12-31 22:30:00").DefaultCastAs(LogicalType::TIMESTAMP);
	IcebergTransform hour("hour");
	for (int period : {-2, -1, 0}) {
		auto bounds = MetricsBounds(Value(period), Value(period));
		auto expected = period == 0 ? Match::ROWS_CANNOT_MATCH : Match::ROWS_MIGHT_MATCH;
		CheckComparison(context, ExpressionType::COMPARE_EQUAL, before_epoch, bounds, expected, hour);
		CheckComparison(context, ExpressionType::COMPARE_LESSTHANOREQUALTO, before_epoch, bounds, expected, hour);
	}
	// day(DATE) never rounded: 1969-12-31 cannot occur in epoch day 0.
	CheckComparison(context, ExpressionType::COMPARE_EQUAL, Value::DATE(1969, 12, 31),
	                MetricsBounds(Value(0), Value(0)), Match::ROWS_CANNOT_MATCH, IcebergTransform("day"));
}

TEST_CASE("Iceberg strict file metrics require proof for every filter and only cover data files", "[iceberg_metrics]") {
	PlanningTest test;
	Query(test.connection, "CREATE TABLE lake.default.t (id INTEGER, other INTEGER)");
	auto bound = test.Bind();
	auto &base = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
	auto metadata = base.GetMetadata().Copy();
	auto schema = LogicalType::STRUCT({{"id", LogicalType::INTEGER}, {"other", LogicalType::INTEGER}});
	auto filters = Filters(*test.connection.context, schema, "id >= 10 AND other = 20");
	REQUIRE(filters.FilterCount() == 2);
	IcebergFilePruner pruner(*test.connection.context, metadata, base.GetSchema(), filters);
	IcebergManifest manifest(0, IcebergManifestContentType::DATA, 1);
	auto entry = MetricsEntry();
	auto id = base.GetSchema().columns[0]->id;
	auto other = base.GetSchema().columns[1]->id;
	SetIntegerMetrics(entry.data_file, id, 10, 30);
	using Match = IcebergMetricsMatch;
	REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) == Match::ROWS_MIGHT_MATCH);
	SetIntegerMetrics(entry.data_file, other, 20, 20);
	REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) == Match::ROWS_MUST_MATCH);
	REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file) == Match::ROWS_MIGHT_MATCH);
	entry.data_file.null_value_counts.erase(other);
	REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) == Match::ROWS_MIGHT_MATCH);
	SetIntegerMetrics(entry.data_file, other, 21, 21);
	REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) == Match::ROWS_CANNOT_MATCH);
	SetIntegerMetrics(entry.data_file, other, 20, 20);
	for (auto content :
	     {IcebergManifestEntryContentType::POSITION_DELETES, IcebergManifestEntryContentType::EQUALITY_DELETES}) {
		entry.data_file.content = content;
		REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) == Match::ROWS_MIGHT_MATCH);
	}
	entry.data_file.content = IcebergManifestEntryContentType::DATA;
	// Both partition fields prove the same filter; neither proves "other = 20".
	auto spec = PartitionSpec();
	spec.fields[0].source_id = id;
	auto second = spec.fields[0];
	second.partition_field_id++;
	second.transform = IcebergTransform("truncate[10]");
	spec.fields.push_back(second);
	metadata.partition_specs.emplace(spec.spec_id, spec);
	manifest.partition_spec_id = spec.spec_id;
	entry.data_file.partition_info = {{1000, Value(10)}, {1001, Value(10)}};
	entry.data_file.lower_bounds.clear();
	entry.data_file.upper_bounds.clear();
	entry.data_file.null_value_counts.clear();
	REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) == Match::ROWS_MIGHT_MATCH);
	SetIntegerMetrics(entry.data_file, other, 20, 20);
	REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) == Match::ROWS_MUST_MATCH);
}

TEST_CASE("Iceberg exclusion filters distinguish equality and position delete metrics", "[iceberg_metrics]") {
	PlanningTest test;
	Query(test.connection, "CREATE TABLE lake.default.t (k INTEGER)");
	auto bound = test.Bind();
	auto &base = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
	auto field_id = base.GetSchema().columns[0]->id;
	IcebergManifest manifest(0, IcebergManifestContentType::DELETE, 1);
	auto entry = MetricsEntry();
	entry.data_file.equality_ids = {field_id};

	// (k != 10 OR k < 5) cannot match a delete key of 10, but can match a key of 11.
	IcebergTableFilters filters;
	auto different = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_NOTEQUAL, Value(10));
	auto less = ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHAN, Value(5));
	auto either = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(different->expr),
	                                                    std::move(less->expr));
	filters.PushFilter(ColumnIndex(0), make_uniq<ExpressionFilter>(std::move(either)));
	IcebergFilePruner pruner(*test.connection.context, base.GetMetadata(), base.GetSchema(), filters);
	using Match = IcebergMetricsMatch;
	entry.data_file.content = IcebergManifestEntryContentType::EQUALITY_DELETES;
	SetIntegerMetrics(entry.data_file, field_id, 10, 11);
	REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file) == Match::ROWS_MIGHT_MATCH);
	SetIntegerMetrics(entry.data_file, field_id, 10, 10);
	REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file) == Match::ROWS_CANNOT_MATCH);
	entry.data_file.upper_bounds.clear();
	REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file) == Match::ROWS_MIGHT_MATCH);

	// Position deletes apply by path and row position, even when they carry extra row columns.
	entry.data_file.content = IcebergManifestEntryContentType::POSITION_DELETES;
	entry.data_file.equality_ids.clear();
	SetIntegerMetrics(entry.data_file, field_id, 10, 10);
	REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file) == Match::ROWS_MIGHT_MATCH);
}

TEST_CASE("Iceberg strict partition metrics cannot cover a sibling struct predicate", "[iceberg_metrics]") {
	PlanningTest test;
	Query(test.connection, "CREATE TABLE lake.default.t (s STRUCT(x INTEGER, y INTEGER))");
	auto bound = test.Bind();
	auto &base = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
	auto metadata = base.GetMetadata().Copy();
	auto nested = LogicalType::STRUCT({{"x", LogicalType::INTEGER}, {"y", LogicalType::INTEGER}});
	auto schema = LogicalType::STRUCT({{"s", nested}});
	IcebergTableFilters filters;
	auto expression = IcebergRowFilter::Bind(*test.connection.context, "s.x=10 AND s.y=20", schema);
	// The scan optimizer folds literal casts before handing filters to the pruner.
	for (auto &child : expression->Cast<BoundConjunctionExpression>().GetChildrenMutable()) {
		auto &constant = BoundComparisonExpression::RightMutable(child->Cast<BoundFunctionExpression>());
		constant =
		    make_uniq<BoundConstantExpression>(ExpressionExecutor::EvaluateScalar(*test.connection.context, *constant));
	}
	filters.PushFilter(ColumnIndex(0), make_uniq<ExpressionFilter>(std::move(expression)));
	auto spec = PartitionSpec();
	spec.fields[0].source_id = base.GetSchema().columns[0]->GetChild(0)->id;
	auto path = base.GetSchema().GetSourceIdMap().at(spec.fields[0].source_id);
	auto extracted = filters.GetFilterForColumnIndex(path);
	REQUIRE(extracted);
	INFO(extracted->ToString("x"));
	CheckMetrics(*test.connection.context, *extracted, MetricsBounds(Value(10), Value(10)),
	             IcebergMetricsMatch::ROWS_MUST_MATCH);
	metadata.partition_specs.emplace(spec.spec_id, spec);
	IcebergFilePruner pruner(*test.connection.context, metadata, base.GetSchema(), filters);
	IcebergManifest manifest(spec.spec_id, IcebergManifestContentType::DATA, 1);
	auto entry = MetricsEntry();
	entry.data_file.partition_info = {{1000, Value(10)}};
	REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) ==
	        IcebergMetricsMatch::ROWS_MIGHT_MATCH);
	entry.data_file.partition_info[0].value = Value(11);
	REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) ==
	        IcebergMetricsMatch::ROWS_CANNOT_MATCH);
}

TEST_CASE("Iceberg missing variant metrics do not hide another column's non-match", "[iceberg_metrics]") {
	// Keep the filter keys and insertion order fixed while swapping the column types. This exercises
	// the unknown variant both before and after the integer, regardless of unordered_map traversal order.
	for (bool variant_first : {false, true}) {
		PlanningTest test;
		Query(test.connection, variant_first
		                           ? "CREATE TABLE lake.default.t (a VARIANT, b INTEGER) WITH ('format-version'=3)"
		                           : "CREATE TABLE lake.default.t (a INTEGER, b VARIANT) WITH ('format-version'=3)");
		auto bound = test.Bind();
		auto &base = bound->Cast<MultiFileBindData>().file_list->Cast<IcebergMultiFileList>().GetScanPlanner();
		IcebergTableFilters filters;
		for (idx_t i = 0; i < 2; i++) {
			auto type = base.GetSchema().columns[i]->type;
			filters.PushFilter(
			    ColumnIndex(i),
			    type.id() == LogicalTypeId::VARIANT
			        ? make_uniq<ExpressionFilter>(ExpressionFilter::CreateNullCheckExpression(
			              make_uniq<BoundReferenceExpression>(type, 0ULL), ExpressionType::OPERATOR_IS_NOT_NULL))
			        : ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value(20)));
		}
		IcebergFilePruner pruner(*test.connection.context, base.GetMetadata(), base.GetSchema(), filters);
		IcebergManifest manifest(0, IcebergManifestContentType::DATA, 1);
		auto entry = MetricsEntry();
		auto integer_id = base.GetSchema().columns[variant_first ? 1 : 0]->id;
		SetIntegerMetrics(entry.data_file, integer_id, 21, 21);
		REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file) ==
		        IcebergMetricsMatch::ROWS_CANNOT_MATCH);
		REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) ==
		        IcebergMetricsMatch::ROWS_CANNOT_MATCH);
		SetIntegerMetrics(entry.data_file, integer_id, 20, 20);
		REQUIRE(pruner.FileMatchesFilter(manifest.partition_spec_id, entry.data_file, true) ==
		        IcebergMetricsMatch::ROWS_MIGHT_MATCH);
	}
}

int main(int argc, char **argv) {
	return Catch::Session().run(argc, argv);
}
