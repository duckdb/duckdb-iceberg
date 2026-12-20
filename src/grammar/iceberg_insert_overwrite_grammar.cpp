#include "grammar/iceberg_insert_overwrite_grammar.hpp"
#include "grammar/iceberg_insert_overwrite_node.hpp"
#include "planning/iceberg_insert_overwrite_planner.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parser/grammar_change.hpp"
#include "duckdb/parser/grammar_extension.hpp"
#include "duckdb/parser/peg/ast/insert_values.hpp"
#include "duckdb/parser/peg/transformer/parse_result.hpp"
#include "duckdb/parser/peg/transformer/peg_transformer.hpp"
#include "duckdb/parser/statement/explain_statement.hpp"

namespace duckdb {

optional_ptr<IcebergInsertOverwriteNode> FindOverwriteNode(SQLStatement &statement) {
	if (statement.type == StatementType::EXPLAIN_STATEMENT) {
		//! EXPLAIN binds its statement with the same binder, without another round of planner hooks
		return FindOverwriteNode(*statement.Cast<ExplainStatement>().stmt);
	}
	if (statement.type != StatementType::INSERT_STATEMENT) {
		return nullptr;
	}
	return dynamic_cast<IcebergInsertOverwriteNode *>(statement.Cast<InsertStatement>().node.get());
}

namespace {

//! IcebergOverwritePartitionClause <- 'PARTITION' Parens(List(IcebergOverwritePartitionEntry))
//! IcebergOverwritePartitionEntry <- ColId IcebergOverwritePartitionValue?
//! IcebergOverwritePartitionValue <- '=' Expression
vector<IcebergOverwritePartitionEntry> TransformPartitionClause(PEGTransformer &transformer,
                                                                ParseResult &parse_result) {
	auto &clause = parse_result.Cast<ListParseResult>();
	auto entries = PEGTransformerFactory::ExtractParseResultsFromList(
	    PEGTransformerFactory::ExtractResultFromParens(clause.GetChild(1)));
	vector<IcebergOverwritePartitionEntry> result;
	case_insensitive_set_t names;
	for (auto &entry_result : entries) {
		auto &entry_list = entry_result.get().Cast<ListParseResult>();
		IcebergOverwritePartitionEntry entry;
		entry.column = transformer.Transform<Identifier>(entry_list.GetChild(0)).GetIdentifierName();
		if (!names.insert(entry.column).second) {
			throw ParserException("PARTITION clause names column \"%s\" more than once", entry.column);
		}
		auto &value = entry_list.Child<OptionalParseResult>(1);
		if (value.HasResult()) {
			auto &value_list = value.GetResult().Cast<ListParseResult>();
			entry.value = transformer.Transform<unique_ptr<ParsedExpression>>(value_list.GetChild(1));
		}
		result.push_back(std::move(entry));
	}
	return result;
}

//! IcebergInsertOverwrite <- WithClause? 'INSERT' 'OVERWRITE' 'TABLE'? BaseTableName IcebergOverwritePartitionClause?
//! ByNameOrPosition? InsertColumnList? InsertValues
arena_ptr<TransformResultValue> FinalizeInsertOverwrite(PEGTransformer &transformer, ParseResult &parse_result) {
	auto &list = parse_result.Cast<ListParseResult>();
	auto overwrite = make_uniq<IcebergInsertOverwriteNode>();
	auto &node = *overwrite;

	transformer.TransformOptional(list, 0, node.cte_map);
	auto target = transformer.Transform<unique_ptr<BaseTableRef>>(list.GetChild(4));
	node.qualified_name = target->GetQualifiedName();
	auto &partition_clause = list.Child<OptionalParseResult>(5);
	if (partition_clause.HasResult()) {
		overwrite->partition = TransformPartitionClause(transformer, partition_clause.GetResult());
	}
	auto column_order = InsertColumnOrder::INSERT_BY_POSITION;
	transformer.TransformOptional(list, 6, column_order);
	node.column_order = column_order;
	vector<string> columns;
	transformer.TransformOptional(list, 7, columns);
	node.columns = StringsToIdentifiers(columns);
	auto values = transformer.Transform<InsertValues>(list.GetChild(8));
	if (values.default_values) {
		throw ParserException("INSERT OVERWRITE needs a query, DEFAULT VALUES is not supported");
	}
	node.select_statement = std::move(values.select_statement);

	auto result = make_uniq<InsertStatement>();
	result->node = std::move(overwrite);
	unique_ptr<SQLStatement> statement = std::move(result);
	return transformer.MakeResult<unique_ptr<SQLStatement>>(std::move(statement));
}

arena_ptr<TransformProcess> StartInsertOverwriteTransform(PEGTransformer &transformer, ParseResult &parse_result) {
	return transformer.MakeProcess<FinalizeTransformProcess>(transformer, parse_result, FinalizeInsertOverwrite);
}

//! CTEDMLBody <- Parens(Statement)
//! The core transform keeps only the insert node of a statement: an INSERT OVERWRITE would run as an INSERT INTO
arena_ptr<TransformResultValue> FinalizeCTEDMLBody(PEGTransformer &transformer, ParseResult &parse_result) {
	auto &body = parse_result.Cast<ListParseResult>();
	auto statement = transformer.Transform<unique_ptr<SQLStatement>>(
	    PEGTransformerFactory::ExtractResultFromParens(body.GetChild(0)));
	if (FindOverwriteNode(*statement)) {
		throw ParserException("INSERT OVERWRITE cannot be used in a WITH clause");
	}
	auto result = PEGTransformerFactory::TransformCTEDMLBody(transformer, std::move(statement));
	return transformer.MakeResult<unique_ptr<TableRef>>(std::move(result));
}

arena_ptr<TransformProcess> StartCTEDMLBodyTransform(PEGTransformer &transformer, ParseResult &parse_result) {
	return transformer.MakeProcess<FinalizeTransformProcess>(transformer, parse_result, FinalizeCTEDMLBody);
}

class IcebergInsertOverwriteGrammar final : public GrammarExtension {
public:
	IcebergInsertOverwriteGrammar()
	    : GrammarExtension("iceberg_insert_overwrite", "INSERT OVERWRITE for Iceberg tables") {
	}

	vector<GrammarChange> GetChanges() const override {
		vector<GrammarChange> changes;
		changes.push_back(
		    GrammarChange::AddRule("IcebergInsertOverwrite <- WithClause? 'INSERT' 'OVERWRITE' 'TABLE'? BaseTableName "
		                           "IcebergOverwritePartitionClause? ByNameOrPosition? InsertColumnList? InsertValues",
		                           StartInsertOverwriteTransform));
		changes.push_back(GrammarChange::AddRule(
		    "IcebergOverwritePartitionClause <- 'PARTITION' Parens(List(IcebergOverwritePartitionEntry))"));
		changes.push_back(
		    GrammarChange::AddRule("IcebergOverwritePartitionEntry <- ColId IcebergOverwritePartitionValue?"));
		changes.push_back(GrammarChange::AddRule("IcebergOverwritePartitionValue <- '=' Expression"));
		//! Tried before the built-in INSERT, which needs INTO
		changes.push_back(GrammarChange::PrependChoice("Statement", "IcebergInsertOverwrite"));
		//! EXPLAIN lists the statements it takes in a rule of its own
		changes.push_back(GrammarChange::PrependChoice("ExplainableStatements", "IcebergInsertOverwrite"));
		//! A WITH clause takes any statement as its body and must not take this one
		changes.push_back(GrammarChange::SetTransformProcess("CTEDMLBody", StartCTEDMLBodyTransform));
		return changes;
	}
};

} // namespace

void RegisterIcebergInsertOverwrite(DatabaseInstance &db) {
	GrammarExtension::Register(db, make_shared_ptr<IcebergInsertOverwriteGrammar>());
	RegisterIcebergInsertOverwritePlanner(db);
}

} // namespace duckdb
