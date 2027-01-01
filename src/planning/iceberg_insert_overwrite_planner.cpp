#include "planning/iceberg_insert_overwrite_planner.hpp"
#include "grammar/iceberg_insert_overwrite_node.hpp"
#include "duckdb/main/context.hpp"

#include "execution/operator/iceberg_insert.hpp"
#include "execution/operator/iceberg_insert_overwrite.hpp"

#include "catalog/catalog_entry/table/iceberg_table.hpp"
#include "catalog/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "common/iceberg_utils.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/explain_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression_binder/constant_binder.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/planner_extension.hpp"

namespace duckdb {

namespace {
//! The PARTITION clause after its values were evaluated, as the pre-bind hook hands it to the insert's plan
struct IcebergBoundOverwrite {
	//! Every column the clause names
	vector<string> partition_columns;
	//! The static entries in column type. An unbound parameter has a typed NULL placeholder until EXECUTE.
	vector<std::pair<string, Value>> static_values;
	//! A value is a parameter that has no value yet: the statement is only being prepared
	bool missing_static_values = false;
};

//! The insert node of an INSERT OVERWRITE statement, if it is one

//! The insert of an INSERT OVERWRITE: plans its child, the bound INSERT, and tells its operator what it replaces
struct IcebergLogicalInsertOverwrite : public LogicalExtensionOperator {
	explicit IcebergLogicalInsertOverwrite(IcebergBoundOverwrite overwrite_p) : overwrite(std::move(overwrite_p)) {
	}

	IcebergBoundOverwrite overwrite;

	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto &insert = planner.CreatePlan(*children[0]).Cast<IcebergInsert>();
		//! Checked on the table as the transaction sees it: an earlier statement can have changed its partition spec
		auto &table = insert.table->Cast<IcebergTableSchemaVersion>();
		auto &metadata = table.table_info.GetMetadata();
		metadata.RequireWritableVersion();
		auto table_name = table.name.GetIdentifierName();
		IcebergOverwriteSpec spec;
		for (auto &column : overwrite.partition_columns) {
			IcebergInsertOverwrite::ResolvePartitionColumn(metadata, table_name, column);
		}
		for (auto &static_value : overwrite.static_values) {
			IcebergOverwriteStaticValue resolved;
			resolved.column_index =
			    IcebergInsertOverwrite::ResolvePartitionColumn(metadata, table_name, static_value.first);
			resolved.value = static_value.second;
			spec.static_values.push_back(std::move(resolved));
		}
		spec.missing_static_values = overwrite.missing_static_values;
		IcebergInsertOverwrite::PlanStaticOverwrite(context, table.table_info, spec);
		insert.overwrite = std::move(spec);
		return insert;
	}

	vector<ColumnBinding> GetColumnBindings() override {
		return children[0]->GetColumnBindings();
	}

	string GetName() const override {
		return "ICEBERG_INSERT_OVERWRITE";
	}

	string GetExtensionName() const override {
		return "iceberg";
	}

	bool SupportSerialization() const override {
		return false;
	}

protected:
	void ResolveTypes() override {
		types = children[0]->types;
	}
};

//! Carries the overwrite of the statement a binder is about to bind from the pre-bind hook to the post-bind hook
struct IcebergOverwritePlannerState : public ClientContextState {
	static constexpr const char *NAME = "iceberg_insert_overwrite";

	struct PendingOverwrite {
		IcebergBoundOverwrite bound;
		//! For BY NAME the binder fills node.columns with the original query's output names.
		optional_ptr<const vector<Identifier>> by_name_columns;
	};
	reference_map_t<const Binder, PendingOverwrite> pending;

	void QueryEnd(ClientContext &context, optional_ptr<ErrorData> error) override {
		//! A bind that failed never reached the post-bind hook
		pending.clear();
	}
};

void VerifyIcebergTable(TableCatalogEntry &table) {
	if (!IcebergUtils::IsIcebergCatalog(table.ParentCatalog())) {
		throw BinderException("INSERT OVERWRITE is only supported for Iceberg tables");
	}
}

//! Binds the static PARTITION values. Positional inserts supply them as extra source columns.
void BindStaticValues(PlannerExtensionInput &input, IcebergInsertOverwriteNode &node, IcebergBoundOverwrite &result) {
	//! The table, found as the binder will find it. A missing table is the binder's error to report
	auto table_name = input.binder.BindTableName(node.qualified_name);
	EntryLookupInfo table_lookup(CatalogType::TABLE_ENTRY, table_name);
	auto table_entry = input.binder.EntryRetriever().GetEntry(table_lookup, OnEntryNotFound::RETURN_NULL);
	if (!table_entry || table_entry->type != CatalogType::TABLE_ENTRY) {
		return;
	}
	auto &table = table_entry->Cast<TableCatalogEntry>();
	if (!IcebergUtils::IsIcebergCatalog(table.ParentCatalog()) &&
	    table.ParentCatalog().Supports(RemoteCapability::EXECUTE_QUERY_NODE)) {
		//! The binder can push the statement as written to the remote catalog. If it binds the insert locally
		//! instead, the post-bind hook rejects it
		return;
	}
	VerifyIcebergTable(table);
	auto &table_columns = table.GetColumns();

	//! A value can depend on when the statement runs (a parameter, the current date): bind again for every run
	input.binder.SetAlwaysRequireRebind();

	case_insensitive_set_t static_columns;
	vector<Identifier> static_column_names;
	vector<unique_ptr<ParsedExpression>> static_expressions;
	for (auto &entry : node.partition) {
		if (!entry.value) {
			continue;
		}
		if (!table_columns.ColumnExists(Identifier(entry.column))) {
			throw BinderException(
			    "PARTITION clause names \"%s\", which is not an identity partition column of table \"%s\"",
			    entry.column, table.name.GetIdentifierName());
		}
		auto &column = table_columns.GetColumn(Identifier(entry.column));
		auto column_name = column.Name().GetIdentifierName();
		for (auto &listed : node.columns) {
			if (StringUtil::CIEquals(listed.GetIdentifierName(), entry.column)) {
				throw BinderException("Static partition column \"%s\" is also specified in the column list",
				                      entry.column);
			}
		}

		ConstantBinder value_binder(input.binder, input.context, "PARTITION values");
		auto bound = value_binder.Bind(*entry.value);
		const auto has_parameter = bound->HasParameter();
		Value value(column.Type());
		if (has_parameter) {
			//! PREPARE: the value comes with EXECUTE, which binds the statement again
			result.missing_static_values = true;
		} else {
			if (!bound->IsFoldable()) {
				throw BinderException("PARTITION value %s of column \"%s\" is not a constant", entry.value->ToString(),
				                      entry.column);
			}
			value = IcebergInsertOverwrite::CastPartitionValue(
			    input.context, ExpressionExecutor::EvaluateScalar(input.context, *bound), column.Type(), column_name);
		}
		if (node.column_order == InsertColumnOrder::INSERT_BY_POSITION) {
			static_columns.insert(column_name);
			static_column_names.emplace_back(column_name);
			static_expressions.push_back(has_parameter ? entry.value->Copy() : ConstantExpression::FromValue(value));
		}
		result.static_values.emplace_back(column_name, std::move(value));
	}

	if (node.column_order == InsertColumnOrder::INSERT_BY_NAME) {
		//! Wrapping the query in SELECT * would disambiguate duplicate names before the INSERT binder sees them.
		return;
	}
	if (node.columns.empty()) {
		//! The query supplies the columns that have no static value, in table order
		for (auto &column : table_columns.Physical()) {
			if (!static_columns.count(column.Name().GetIdentifierName())) {
				node.columns.push_back(column.Name());
			}
		}
	}
	for (auto &name : static_column_names) {
		node.columns.push_back(name);
	}
	auto values_list = node.GetValuesList();
	if (values_list) {
		//! A VALUES list stays the source of the INSERT, which binds DEFAULT and the type of each column for it
		for (auto &row : values_list->values) {
			for (auto &expression : static_expressions) {
				row.push_back(expression->Copy());
			}
		}
		return;
	}
	//! SELECT *, <static values> FROM (<query>)
	auto select_node = make_uniq<SelectNode>();
	select_node->select_list.push_back(make_uniq<StarExpression>());
	for (auto &expression : static_expressions) {
		select_node->select_list.push_back(std::move(expression));
	}
	select_node->from_table = make_uniq<SubqueryRef>(std::move(node.select_statement));
	auto select_statement = make_uniq<SelectStatement>();
	select_statement->node = std::move(select_node);
	node.select_statement = std::move(select_statement);
}

//! A data-modifying statement in the WITH clause would leave more than one insert in the plan
void VerifyNoDataModifyingCTE(const InsertQueryNode &node) {
	for (auto &cte : node.cte_map.map) {
		switch (cte.second->query_node->type) {
		case QueryNodeType::INSERT_QUERY_NODE:
		case QueryNodeType::UPDATE_QUERY_NODE:
		case QueryNodeType::DELETE_QUERY_NODE:
		case QueryNodeType::MERGE_QUERY_NODE:
		case QueryNodeType::COPY_QUERY_NODE:
			throw BinderException(
			    "INSERT OVERWRITE cannot be combined with a data-modifying statement in its WITH clause");
		default:
			break;
		}
	}
}

void PreBindInsertOverwrite(PlannerExtensionInput &input, SQLStatement &statement) {
	auto overwrite = FindOverwriteNode(statement);
	if (!overwrite) {
		//! Whatever an earlier bind left behind for a binder at this address does not belong to this statement
		auto state = input.context.GetContext().GetRegisteredState().Get<IcebergOverwritePlannerState>(
		    IcebergOverwritePlannerState::NAME);
		if (state) {
			state->pending.erase(input.binder);
		}
		return;
	}
	VerifyNoDataModifyingCTE(*overwrite);

	IcebergBoundOverwrite bound;
	bool has_static_values = false;
	for (auto &entry : overwrite->partition) {
		bound.partition_columns.push_back(entry.column);
		has_static_values |= entry.value != nullptr;
	}
	if (has_static_values) {
		BindStaticValues(input, *overwrite, bound);
	}
	auto state = input.context.GetContext().GetRegisteredState().GetOrCreate<IcebergOverwritePlannerState>(
	    IcebergOverwritePlannerState::NAME);
	auto &pending = state->pending[input.binder];
	pending.bound = std::move(bound);
	pending.by_name_columns = has_static_values && overwrite->column_order == InsertColumnOrder::INSERT_BY_NAME
	                              ? &overwrite->columns
	                              : nullptr;
}

void FindInserts(unique_ptr<LogicalOperator> &op, vector<reference<unique_ptr<LogicalOperator>>> &inserts) {
	if (op->type == LogicalOperatorType::LOGICAL_INSERT) {
		inserts.push_back(op);
	}
	for (auto &child : op->children) {
		FindInserts(child, inserts);
	}
}

//! Bind BY NAME against the query as written, then fill the omitted static columns in table order.
void ApplyStaticValuesByName(Binder &binder, LogicalInsert &insert, const vector<Identifier> &columns,
                             const IcebergBoundOverwrite &overwrite) {
	identifier_set_t source_names(columns.begin(), columns.end());
	auto &source = insert.children[0];
	auto projection = LogicalProjection::CreateIdentity(binder.GenerateTableIndex(), std::move(source));
	for (auto &entry : overwrite.static_values) {
		Identifier name(entry.first);
		if (source_names.count(name)) {
			throw BinderException("Duplicate column name %s in INSERT", name);
		}
		auto &column = insert.table.GetColumns().GetColumn(name);
		projection->expressions[column.Physical().index] = make_uniq<BoundConstantExpression>(entry.second);
	}
	source = std::move(projection);
}

void PostBindInsertOverwrite(PlannerExtensionInput &input, BoundStatement &statement) {
	auto state = input.context.GetContext().GetRegisteredState().Get<IcebergOverwritePlannerState>(
	    IcebergOverwritePlannerState::NAME);
	if (!state) {
		return;
	}
	auto entry = state->pending.find(input.binder);
	if (entry == state->pending.end()) {
		return;
	}
	auto pending = std::move(entry->second);
	state->pending.erase(entry);

	vector<reference<unique_ptr<LogicalOperator>>> inserts;
	if (statement.plan) {
		FindInserts(statement.plan, inserts);
	}
	//! A trigger on a table of another catalog adds inserts of its own
	for (auto &bound_insert : inserts) {
		VerifyIcebergTable(bound_insert.get()->Cast<LogicalInsert>().table);
	}
	if (inserts.empty()) {
		//! The binder pushed the whole statement, overwrite included, to a remote catalog that executes it
		return;
	}
	//! An Iceberg table has no triggers and the statement no other data-modifying part: the insert is its own
	if (inserts.size() != 1) {
		throw InternalException("INSERT OVERWRITE was bound to %d inserts", inserts.size());
	}
	auto &insert = inserts[0].get();
	if (pending.by_name_columns) {
		ApplyStaticValuesByName(input.binder, insert->Cast<LogicalInsert>(), *pending.by_name_columns, pending.bound);
	}
	auto wrapper = make_uniq<IcebergLogicalInsertOverwrite>(std::move(pending.bound));
	wrapper->children.push_back(std::move(insert));
	insert = std::move(wrapper);
}

} // namespace

void RegisterIcebergInsertOverwritePlanner(DatabaseInstance &db) {
	PlannerExtension planner_extension;
	planner_extension.pre_bind_function = PreBindInsertOverwrite;
	planner_extension.post_bind_function = PostBindInsertOverwrite;
	PlannerExtension::Register(DBConfig::GetConfig(db), std::move(planner_extension));
}

} // namespace duckdb
