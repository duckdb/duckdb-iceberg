#include "iceberg_options.hpp"
#include "function/iceberg_functions.hpp"
#include "function/ducklake/ducklake_metadata_conversion.hpp"
#include "catalog/iceberg_catalog.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/function/table_function_input.hpp"

namespace duckdb {

namespace iceberg {

namespace ducklake {

struct IcebergToDuckLakeBindData : public TableFunctionData {
	vector<string> sql_statements;
	string ducklake_catalog;
};

static unique_ptr<FunctionData> IcebergToDuckLakeBind(ClientContext &context, TableFunctionBindInput &input,
                                                      vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto ret = make_uniq<IcebergToDuckLakeBindData>();
	auto input_string = input.inputs[0].ToString();
	ret->ducklake_catalog = input.inputs[1].ToString();

	auto &catalog = Catalog::GetCatalog(context, Identifier(input_string));
	auto catalog_type = catalog.GetCatalogType();
	if (catalog_type != "iceberg") {
		throw InvalidInputException("First parameter must be the name of an attached Iceberg catalog");
	}
	auto &iceberg_catalog = catalog.Cast<IcebergCatalog>();
	auto &schema_set = iceberg_catalog.GetSchemas();

	set<string> table_names_to_skip;
	IcebergOptions options(input.named_parameters);
	for (auto &kv : input.named_parameters) {
		auto loption = StringUtil::Lower(kv.first.GetIdentifierName());
		auto &val = kv.second;
		if (loption == "skip_tables") {
			auto &type = kv.second.type();
			if (kv.second.IsNull() || type.id() != LogicalTypeId::LIST) {
				throw InvalidInputException("'skip_tables' has to be provided as a list of strings");
			}
			auto &child_type = ListType::GetChildType(type);
			if (child_type.id() != LogicalTypeId::VARCHAR) {
				throw InvalidInputException("'skip_tables' has to be provided as a list of strings");
			}
			auto &tables = ListValue::GetChildren(kv.second);
			for (auto &table : tables) {
				table_names_to_skip.insert(table.GetValue<string>());
			}
		}
	}

	ret->sql_statements = ConvertDuckLakeMetadata(context, schema_set, options, std::move(table_names_to_skip));

	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("count");
	return std::move(ret);
}

} // namespace ducklake

} // namespace iceberg

struct IcebergToDuckLakeGlobalTableFunctionState : public GlobalTableFunctionState {
public:
	IcebergToDuckLakeGlobalTableFunctionState(unique_ptr<Connection> connection, const string &metadata_catalog)
	    : connection(std::move(connection)), metadata_catalog(metadata_catalog) {};
	virtual ~IcebergToDuckLakeGlobalTableFunctionState() {
		if (connection) {
			connection.reset();
		}
	}

public:
	void VerifyDuckLakeVersion() {
		auto version_query =
		    StringUtil::Replace("SELECT value FROM {METADATA_CATALOG}.ducklake_metadata where key = 'version'",
		                        "{METADATA_CATALOG}", metadata_catalog);
		auto result = connection->Query(version_query);
		if (result->HasError()) {
			result->ThrowError("'iceberg_to_ducklake' version verification query failed: ");
		}

		D_ASSERT(result->ColumnCount() == 1);
		auto chunk = result->Fetch();
		if (!chunk) {
			throw InvalidInputException("'iceberg_to_ducklake' version verification query failed, produced no chunks");
		}
		if (chunk->size() == 0) {
			throw InvalidInputException("Metadata catalog does not have a 'version' entry in 'ducklake_metadata'");
		}
		auto value = chunk->GetValue(0, 0);
		if (value.IsNull() || value.type().id() != LogicalTypeId::VARCHAR) {
			throw InvalidInputException(
			    "DuckLake version metadata is corrupt, the value can't be NULL and has to be of type VARCHAR");
		}
		auto version_string = value.GetValue<string>();
		if (!StringUtil::StartsWith(version_string, "0.4")) {
			throw InvalidInputException(
			    "'iceberg_to_ducklake' only support version 0.4 currently, detected '%s' instead", version_string);
		}
	}

	void VerifyEmptyCatalog() {
		auto query = StringUtil::Replace("SELECT max(snapshot_id) FROM {METADATA_CATALOG}.ducklake_snapshot;",
		                                 "{METADATA_CATALOG}", metadata_catalog);
		auto result = connection->Query(query);
		if (result->HasError()) {
			result->ThrowError("'iceberg_to_ducklake' verification query failed: ");
		}

		D_ASSERT(result->ColumnCount() == 1);
		auto chunk = result->Fetch();
		if (!chunk) {
			throw InvalidInputException("'iceberg_to_ducklake' verification query failed, produced no chunks");
		}
		if (chunk->size() == 0) {
			throw InvalidInputException("Couldn't get 'max(snapshot_id)', produced 0 rows");
		}
		auto value = chunk->GetValue(0, 0);
		if (value.IsNull() || value.type().id() != LogicalTypeId::BIGINT) {
			throw InvalidInputException(
			    "'max(snapshot_id)' did not produce a non-null value, or the value type is not BIGINT (int64)");
		}
		auto max_snapshot_id = value.GetValue<int64_t>();
		if (max_snapshot_id != 0) {
			throw InvalidInputException("'iceberg_to_ducklake' can only be used on empty catalogs currently");
		}
	}

public:
	static unique_ptr<GlobalTableFunctionState> Init(ClientContext &context, TableFunctionInitInput &input) {
		auto &bind_data = input.bind_data->Cast<iceberg::ducklake::IcebergToDuckLakeBindData>();
		auto &input_string = bind_data.ducklake_catalog;

		auto &catalog = Catalog::GetCatalog(context, Identifier(input_string));
		auto catalog_type = catalog.GetCatalogType();
		if (catalog_type != "ducklake") {
			throw InvalidInputException("Second parameter must be the name of an attached DuckLake catalog");
		}

		auto metadata_catalog = StringUtil::Format("__ducklake_metadata_%s", input_string);
		//! Verify the existence of the metadata catalog and that it's attached as well.
		(void)Catalog::GetCatalog(context, Identifier(metadata_catalog));

		auto &db = DatabaseInstance::GetDatabase(context);
		auto connection = make_uniq<Connection>(db);
		auto res = make_uniq<IcebergToDuckLakeGlobalTableFunctionState>(std::move(connection), metadata_catalog);
		res->VerifyDuckLakeVersion();
		res->VerifyEmptyCatalog();
		return std::move(res);
	}

public:
	//! Connection used to run the SQL statements
	unique_ptr<Connection> connection;
	string metadata_catalog;
};

static void IcebergToDuckLakeFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<iceberg::ducklake::IcebergToDuckLakeBindData>();
	auto &global_state = data.global_state->Cast<IcebergToDuckLakeGlobalTableFunctionState>();

	auto &connection = *global_state.connection;
	auto &statements = bind_data.sql_statements;

	auto query = StringUtil::Join(statements, "\n");
	query = StringUtil::Replace(query, "{METADATA_CATALOG}", StringUtil::Format("%s", global_state.metadata_catalog));
	auto result = connection.Query(query);
	if (result->HasError()) {
		result->ThrowError("'iceberg_to_ducklake' failed to commit to the DuckLake metadata catalog: ");
	}

	output.SetChildCardinality(0);
}

TableFunctionSet IcebergFunctions::GetIcebergToDuckLakeFunction() {
	TableFunctionSet function_set("iceberg_to_ducklake");

	auto fun = TableFunction(FunctionSignature()
	                             .AddPositionalOnly("iceberg_catalog", LogicalType::VARCHAR)
	                             .AddPositionalOnly("ducklake_catalog", LogicalType::VARCHAR),
	                         IcebergToDuckLakeFunction, iceberg::ducklake::IcebergToDuckLakeBind,
	                         IcebergToDuckLakeGlobalTableFunctionState::Init);
	fun.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("skip_tables", LogicalType::LIST(LogicalTypeId::VARCHAR));
	});
	fun.stability = FunctionStability::VOLATILE;
	function_set.AddFunction(fun);

	return function_set;
}

} // namespace duckdb
