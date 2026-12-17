#include "planning/iceberg_planner.hpp"

#include "planning/iceberg_optimizer.hpp"
#include "catalog/rest/iceberg_table_prefetch.hpp"

#include "iceberg_logging.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "core/metadata/schema/iceberg_column_definition.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "planning/iceberg_multi_file_list.hpp"
#include "planning/iceberg_multi_file_reader.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_merge_into.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "duckdb/planner/expression/bound_subquery_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "common/iceberg_fixed_type.hpp"

namespace duckdb {

//! A merge-on-read write replaces the deletion vector of each data file it touches, so the scan it reads its target
//! rows from needs every earlier delete of those files, not only the ones matching its predicate. V4 writes are
//! always merge-on-read; a V3 table can choose copy-on-write per operation, which needs no complete delete files.
static bool WritesMergeOnRead(TableCatalogEntry &table, const string &write_mode) {
	if (table.ParentCatalog().GetCatalogType() != "iceberg") {
		return false;
	}
	auto &metadata = table.Cast<IcebergTableSchemaVersion>().table_info.GetMetadata();
	return metadata.iceberg_version >= 4 || metadata.AllowsMergeOnRead(write_mode);
}

//! The target GET of a write, from the row-ID column reference the binder added for it
static TableIndex RowIdTarget(const unique_ptr<Expression> &row_id) {
	if (row_id->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return TableIndex();
	}
	return row_id->Cast<BoundColumnRefExpression>().Binding().table_index;
}

void IcebergPlannerRoutine::VisitOperator(ClientContext &context, LogicalOperator &op, TableIndex delete_target) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		VisitScan(op, delete_target);
	} else if (op.type == LogicalOperatorType::LOGICAL_DELETE && !op.expressions.empty()) {
		if (WritesMergeOnRead(op.Cast<LogicalDelete>().table, WRITE_DELETE_MODE)) {
			delete_target = RowIdTarget(op.expressions.front());
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_MERGE_INTO && !op.children.empty() &&
	           !op.children[0]->expressions.empty()) {
		//! An insert-only MERGE is an append. The UPDATE and DELETE actions of any other MERGE read their row IDs
		//! from the target GET through the input projection, where BindRowIdColumns appended them last.
		auto &merge = op.Cast<LogicalMergeInto>();
		if (WritesMergeOnRead(merge.table, WRITE_MERGE_MODE) && IcebergCatalog::CountUpdateDeleteActions(merge)) {
			delete_target = RowIdTarget(op.children[0]->expressions.back());
		}
	}
	// UPDATE marks its target GET at bind time (IcebergTableSchemaVersion::BindUpdateConstraints).
	// Post-bind runs before subqueries are lowered into operator children.
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expression) {
		ExpressionIterator::VisitExpression<BoundSubqueryExpression>(
		    **expression, [&](const BoundSubqueryExpression &subquery) {
			    if (subquery.Subquery().plan) {
				    VisitOperator(context, *subquery.Subquery().plan);
			    }
		    });
	});
	for (auto &child : op.children) {
		VisitOperator(context, *child, delete_target);
	}
	// Finalize scan restrictions before cardinality estimates can freeze the configuration.
	IcebergOptimizer::TryEnableLateMaterialization(context, op);
}

void IcebergPlannerRoutine::VisitScan(LogicalOperator &op, TableIndex delete_target) {
	auto &get = op.Cast<LogicalGet>();
	// Identify our iceberg scan by the multi file reader it installs, not by
	// function name alone. Other extensions might create their own
	// iceberg_scan function or overload ours, so we cannot just depend on
	// the name. We avoid dynamic_cast here because it does not behave
	// reliably across the extension linking boundary; instead the function
	// pointer uniquely identifies our scan, which guarantees the bind data
	// and file list are the iceberg types we expect.
	if (get.function.GetName() != "iceberg_scan" ||
	    get.function.get_multi_file_reader != IcebergMultiFileReader::CreateInstance || !get.bind_data) {
		return;
	}
	auto &mfbd = get.bind_data->Cast<MultiFileBindData>();
	if (!mfbd.file_list) {
		return;
	}
	auto &iceberg_list = mfbd.file_list->Cast<IcebergMultiFileList>();
	auto &planner = iceberg_list.GetScanPlanner();
	const auto format_version = planner.GetMetadata().iceberg_version;
	if (format_version >= 3) {
		planner.GetSchema().VerifyRowLineageRead(get.GetColumnIds());
	}
	if (get.table_index == delete_target && format_version >= 3) {
		planner.RequireCompleteDeleteFiles();
	}
	// Server scan tasks provide the partition and delete-file metadata needed by writes.
	// Real inherited sequence numbers still require manifest-based planning.
	for (auto &column_id : get.GetColumnIds()) {
		if (column_id.IsVirtualColumn() && column_id.GetPrimaryIndex() == COLUMN_IDENTIFIER_ROW_ID) {
			planner.RequireRowIds();
		}
		if (column_id.IsVirtualColumn() &&
		    column_id.GetPrimaryIndex() == IcebergMultiFileReader::COLUMN_IDENTIFIER_LAST_SEQUENCE_NUMBER) {
			planner.DisableServerSidePlanning();
			break;
		}
	}
}

void IcebergPlanner::PostBind(PlannerExtensionInput &input, BoundStatement &statement) {
	if (statement.plan) {
		IcebergPlannerRoutine routine;
		routine.VisitOperator(input.context, *statement.plan);
		IcebergFixedType::RejectOutsideIceberg(input.context, *statement.plan);
	}
}

void IcebergPlanner::PreBind(PlannerExtensionInput &input, SQLStatement &statement) {
	IcebergTablePrefetch::PrefetchStatementTables(input.context, statement);
}

PlannerExtension IcebergPlanner::Create() {
	PlannerExtension ext;
	// Start loading the Iceberg tables a statement references before the binder looks them up one at a time
	ext.pre_bind_function = IcebergPlanner::PreBind;
	// Apply scan safety restrictions and late-materialization setup without invalidating
	// the correlation-domain metadata that DuckDB generates after binding.
	ext.post_bind_function = IcebergPlanner::PostBind;
	return ext;
}

} // namespace duckdb
