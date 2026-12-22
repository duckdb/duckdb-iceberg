#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"

using namespace duckdb;

namespace {

//! Return the SQL that would be sent to the remote engine.
class EchoCatalog : public DuckCatalog {
public:
	using DuckCatalog::DuckCatalog;
	using DuckCatalog::RemoteExecute;

	bool Supports(RemoteCapability capability) const override {
		return capability == RemoteCapability::IS_REMOTE || capability == RemoteCapability::EXECUTE_QUERY_NODE;
	}

	unique_ptr<TableRef> RemoteExecute(ClientContext &, unique_ptr<QueryNode> node) override {
		auto result = make_uniq<ExpressionListRef>();
		result->alias = "remote_result";
		result->values.emplace_back();
		result->values.back().push_back(ConstantExpression::String(node->ToString()));
		return std::move(result);
	}
};

unique_ptr<QueryNode> ParseInsert(Connection &connection, const string &sql) {
	auto statements = connection.ExtractStatements(sql);
	REQUIRE(statements.size() == 1);
	return std::move(statements[0]->Cast<InsertStatement>().node);
}

} // namespace

TEST_CASE("Remote pushdown preserves the overwrite and its partition clause", "[iceberg_insert_overwrite]") {
	DBConfig config;
	auto storage = make_shared_ptr<StorageExtension>();
	storage->attach = [](optional_ptr<StorageExtensionInfo>, ClientContext &, AttachedDatabase &db, const string &,
	                     AttachInfo &info, AttachOptions &) -> unique_ptr<Catalog> {
		info.path = IN_MEMORY_PATH;
		return make_uniq<EchoCatalog>(db);
	};
	storage->create_transaction_manager = [](optional_ptr<StorageExtensionInfo>, AttachedDatabase &db,
	                                         Catalog &) -> unique_ptr<TransactionManager> {
		return make_uniq<DuckTransactionManager>(db);
	};
	StorageExtension::Register(config, "echo_sql", std::move(storage));
	DuckDB db(nullptr, &config);
	Connection connection(db);
	auto query = [&](const string &sql) {
		auto result = connection.Query(sql);
		if (result->HasError()) {
			FAIL(result->GetError());
		}
		return result;
	};
	query("SET active_grammar_extensions = '[iceberg_insert_overwrite]'::VARCHAR[]");
	query("ATTACH 'remote' AS dest (TYPE echo_sql)");
	query("CREATE TABLE dest.t (v INTEGER, p INTEGER)");

	auto result = query("INSERT OVERWRITE dest.t PARTITION (p = 1) BY NAME SELECT 42 AS v");
	REQUIRE(result->RowCount() == 1);
	auto received = ParseInsert(connection, result->Fetch()->GetValue(0, 0).GetValue<string>());
	auto expected = ParseInsert(connection, "INSERT OVERWRITE t PARTITION (p = 1) BY NAME SELECT 42 AS v");
	REQUIRE(expected->Equals(received.get()));
	REQUIRE(received->Copy()->Equals(expected.get()));
	for (auto sql : {"INSERT INTO t BY NAME SELECT 42 AS v", "INSERT OVERWRITE t BY NAME SELECT 42 AS v",
	                 "INSERT OVERWRITE t PARTITION (p = 2) BY NAME SELECT 42 AS v",
	                 "INSERT OVERWRITE t PARTITION (q = 1) BY NAME SELECT 42 AS v"}) {
		REQUIRE_FALSE(received->Equals(ParseInsert(connection, sql).get()));
	}
}
