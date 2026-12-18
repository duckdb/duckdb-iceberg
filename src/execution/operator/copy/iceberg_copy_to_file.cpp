#include "execution/operator/copy/iceberg_copy_to_file.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/execution/operator/order/physical_order.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

#include "catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "common/iceberg_fixed_type.hpp"

namespace duckdb {

IcebergCopyToFile::IcebergCopyToFile(PhysicalPlan &physical_plan, vector<LogicalType> types, CopyFunction function,
                                     unique_ptr<FunctionData> bind_data, idx_t estimated_cardinality,
                                     unique_ptr<BoundCreateTableInfo> ctas_info_p)
    : PhysicalCopyToFile(physical_plan, std::move(types), std::move(function), std::move(bind_data),
                         estimated_cardinality),
      ctas_info(std::move(ctas_info_p)) {
	// constant for every Iceberg write path; not derived from IcebergCopyOptions
	use_tmp_file = false;
	parallel = true;
}

void IcebergCopyToFile::ApplyCopyOptions(IcebergCopyOptions &copy_options) {
	bind_data = std::move(copy_options.bind_data);
	file_path = std::move(copy_options.file_path);
	filename_pattern = std::move(copy_options.filename_pattern);
	file_extension = std::move(copy_options.file_extension);
	overwrite_mode = copy_options.overwrite_mode;
	per_thread_output = copy_options.per_thread_output;
	file_size_bytes = copy_options.file_size_bytes;
	batch_size = copy_options.batch_size;
	batch_size_bytes = copy_options.batch_size_bytes;
	return_type = copy_options.return_type;

	partition_output = copy_options.partition_output;
	write_partition_columns = copy_options.write_partition_columns;
	write_empty_file = copy_options.write_empty_file;
	partition_columns = std::move(copy_options.partition_columns);
	names = std::move(copy_options.names);
	expected_types = std::move(copy_options.expected_types);
	hive_file_pattern = copy_options.partitioned_paths;
	partition_path_expression = std::move(copy_options.partition_path_expression);
	// Plan moves these out into a PhysicalOrder when the write is not partitioned, leaving an
	// empty vector here; for a partitioned write the copy operator sorts within each partition itself.
	order_columns = std::move(copy_options.order_columns);
}

unique_ptr<GlobalSinkState> IcebergCopyToFile::GetGlobalSinkState(ClientContext &context) const {
	// PhysicalCopyToFile reads file_path here to schedule the output directory setup, so for a CTAS the
	// table has to exist - and its copy options have to be installed - before we hand over to the base class.
	EnsureTableCreated(context);
	auto &fs = FileSystem::GetFileSystem(context);
	if (!file_path.empty() && !fs.IsRemoteFile(file_path)) {
		// COPY creates the output directory, but its parents may not exist yet.
		try {
			fs.CreateDirectoriesRecursive(file_path);
		} catch (...) {
			// Let COPY report failures when it opens the destination.
		}
	}
	return PhysicalCopyToFile::GetGlobalSinkState(context);
}

void IcebergCopyToFile::EnsureTableCreated(ClientContext &context) const {
	if (!ctas_info) {
		// If there is no ctas_info, the table already exists.
		return;
	}

	annotated_lock_guard<annotated_mutex> guard(create_lock);
	if (created_table) {
		return;
	}

	// GetGlobalSinkState is const, but the physical plan owns this operator mutably - creating the table
	// and rebinding the copy options is the same work the planner does, only postponed until now.
	auto &op = const_cast<IcebergCopyToFile &>(*this);
	auto &schema_entry = op.ctas_info->schema.Cast<IcebergSchemaEntry>();
	auto &catalog = schema_entry.catalog;
	auto transaction = catalog.GetCatalogTransaction(context);

	optional_ptr<CatalogEntry> table;
	{
		//! The table is created while the statement runs: another operator or table function of the statement may
		//! change tables of this transaction at the same time
		lock_guard<mutex> table_update_guard(IcebergTransaction::Get(context, catalog).table_update_lock);
		table = schema_entry.CreateTable(transaction, context, *op.ctas_info);
	}
	if (!table) {
		throw InternalException("Iceberg CTAS: CreateTable request failed");
	}
	auto &ic_table = table->Cast<IcebergTableSchemaVersion>();
	// The table config from the create response is only known now, before any file is written.
	ic_table.table_info.VerifyWriteSupported(MAX_ICEBERG_APPEND_VERSION);
	// Load any per-table credentials (e.g. SigV4 for the data location).
	ic_table.PrepareIcebergScanFromEntry(context);

	auto &table_metadata = ic_table.table_info.GetMetadata();
	auto &table_schema = table_metadata.GetLatestSchema();

	// Replace the plan-time options, which were derived from placeholder metadata without a location.
	IcebergCopyInput copy_input(context, table_metadata, table_schema);
	auto copy_options = IcebergCopyOptions::Bind(context, copy_input);
	op.ApplyCopyOptions(copy_options);

	created_table = &ic_table;
}

optional_ptr<IcebergTableSchemaVersion> IcebergCopyToFile::GetCreatedTable() const {
	annotated_lock_guard<annotated_mutex> guard(create_lock);
	return created_table;
}

string IcebergCopyToFile::GetName() const {
	if (IsCTAS()) {
		return "CREATE TABLE & COPY TO FILE";
	}
	return PhysicalCopyToFile::GetName();
}

InsertionOrderPreservingMap<string> IcebergCopyToFile::ParamsToString() const {
	auto result = PhysicalCopyToFile::ParamsToString();
	if (ctas_info) {
		result["Table Name"] = ctas_info->Base().GetTableName().GetIdentifierName();
	}
	return result;
}

static void GenerateProjection(ClientContext &context, PhysicalPlanGenerator &planner,
                               vector<unique_ptr<Expression>> &expressions, optional_ptr<PhysicalOperator> &plan) {
	// push the projection
	vector<LogicalType> types;
	for (auto &expr : expressions) {
		auto &type = expr->GetReturnType();
		if (type.id() == LogicalTypeId::HUGEINT) {
			expr->SetReturnType(LogicalType::DECIMAL(38, 0));
			types.push_back(expr->GetReturnType());
		} else {
			types.push_back(type);
		}
	}
	auto &proj =
	    planner.Make<PhysicalProjection>(std::move(types), std::move(expressions), plan->estimated_cardinality);
	proj.children.push_back(*plan);
	plan = proj;
}

static void GeneratePhysicalOrder(PhysicalPlanGenerator &planner, vector<BoundOrderByNode> &orders,
                                  optional_ptr<PhysicalOperator> &plan) {
	D_ASSERT(plan);
	vector<idx_t> projections;
	projections.reserve(plan->GetTypes().size());
	for (idx_t i = 0; i < plan->GetTypes().size(); i++) {
		projections.push_back(i);
	}
	auto &order = planner.Make<PhysicalOrder>(plan->GetTypes(), std::move(orders), std::move(projections),
	                                          plan->estimated_cardinality);
	order.children.push_back(*plan);
	plan = order;
}

// Every write must produce the schema's storage types before sorting, partitioning or writing to Parquet.
// CTAS can widen integers, and INSERT/UPDATE/MERGE can retain aliases such as AGGREGATE_STATE on LISTs.
static PhysicalOperator &CastToIcebergStorageTypes(ClientContext &context, PhysicalPlanGenerator &planner,
                                                   const IcebergTableSchema &schema, PhysicalOperator &plan) {
	auto &src_types = plan.GetTypes();
	D_ASSERT(src_types.size() >= schema.columns.size());

	// Virtual columns (e.g. _row_id on v3 updates) follow the schema columns and pass through unchanged.
	vector<LogicalType> target_types = src_types;
	vector<LogicalType> validation_types = src_types;
	bool needs_cast = false;
	for (idx_t i = 0; i < schema.columns.size(); i++) {
		target_types[i] = schema.columns[i]->type;
		validation_types[i] = target_types[i];
		if (TypeVisitor::Contains(target_types[i], IcebergFixedType::IsFixed)) {
			validation_types[i] = TypeVisitor::VisitReplace(target_types[i], [](const LogicalType &type) {
				return IcebergFixedType::IsFixed(type) ? LogicalType::BLOB : type;
			});
			needs_cast = true;
		}
		needs_cast |= target_types[i] != src_types[i];
	}
	if (!needs_cast) {
		return plan;
	}

	auto &cast_functions = CastFunctionSet::Get(context);
	GetCastFunctionInput cast_input(context);
	vector<unique_ptr<Expression>> expressions;
	expressions.reserve(src_types.size());
	for (idx_t i = 0; i < src_types.size(); i++) {
		unique_ptr<Expression> expr = make_uniq<BoundReferenceExpression>(src_types[i], i);
		if (target_types[i] != src_types[i]) {
			// AddCastToType can elide LIST casts when only the outer alias differs. Build the cast
			// explicitly: the copy pipeline requires the exact storage type, including nested types.
			auto bound_cast = cast_functions.GetCastFunction(src_types[i], target_types[i], cast_input);
			expr = BoundCastExpression::Create(std::move(expr), target_types[i], std::move(bound_cast));
		}
		if (validation_types[i] != target_types[i]) {
			// Nested JSON conversions can construct fixed-typed values without invoking the leaf casts.
			// Strip the fixed aliases and cast back so every write validates the actual byte lengths,
			// even when its input already has the declared storage type.
			expr = BoundCastExpression::AddCastToType(context, std::move(expr), validation_types[i]);
			expr = BoundCastExpression::AddCastToType(context, std::move(expr), target_types[i]);
		}
		expressions.push_back(std::move(expr));
	}
	auto &proj =
	    planner.Make<PhysicalProjection>(std::move(target_types), std::move(expressions), plan.estimated_cardinality);
	proj.children.push_back(plan);
	return proj;
}

IcebergCopyToFile &IcebergCopyToFile::Plan(ClientContext &context, PhysicalPlanGenerator &planner,
                                           IcebergCopyInput &copy_input, optional_ptr<PhysicalOperator> plan) {
	D_ASSERT(!plan || plan->GetTypes().size() == copy_input.ChildColumnCount());
	if (plan) {
		plan = CastToIcebergStorageTypes(context, planner, copy_input.schema, *plan);
	}
	auto copy_options = IcebergCopyOptions::Bind(context, copy_input);

	// Sort expressions reference the child plan output, so order before the projection changes the layout.
	// Partitioned writes are sorted per partition by the copy operator itself.
	if (!copy_input.partition_spec && !copy_options.order_columns.empty() && plan) {
		GeneratePhysicalOrder(planner, copy_options.order_columns, plan);
	}

	// Produce the data file layout: drops columns that are not written (unknown) and computes
	// non-identity partition transforms.
	if (!copy_options.projection_list.empty() && plan) {
		GenerateProjection(context, planner, copy_options.projection_list, plan);
	}

	auto copy_return_types = GetCopyFunctionReturnLogicalTypes(CopyFunctionReturnType::WRITTEN_FILE_STATISTICS);
	// For CTAS the table does not exist yet, so the options resolved above are based on placeholder metadata
	// without a location. The copy creates the table and re-resolves them before it needs a path.
	auto &physical_copy = planner
	                          .Make<IcebergCopyToFile>(copy_return_types, std::move(copy_options.copy_function),
	                                                   nullptr, 1, std::move(copy_input.ctas_info))
	                          .Cast<IcebergCopyToFile>();

	physical_copy.ApplyCopyOptions(copy_options);
	if (plan) {
		physical_copy.children.push_back(*plan);
	}

	return physical_copy;
}

} // namespace duckdb
