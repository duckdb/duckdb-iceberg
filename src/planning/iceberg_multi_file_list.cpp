#include "planning/iceberg_multi_file_list.hpp"
#include "planning/iceberg_multi_file_reader.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/optimizer/filter_combiner.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/storage/table/row_group_reorderer.hpp"

#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"

#include <algorithm>

namespace duckdb {

IcebergMultiFileList::IcebergMultiFileList(ClientContext &context, shared_ptr<IcebergScanInfo> scan_info,
                                           const string &path, const IcebergOptions &options)
    : planner(make_uniq<IcebergScanPlanner>(context, std::move(scan_info), path, options)),
      delete_execution(make_shared_ptr<IcebergDeleteExecutionState>()) {
}

IcebergMultiFileList::IcebergMultiFileList(unique_ptr<IcebergScanPlanner> planner_p,
                                           shared_ptr<IcebergDeleteExecutionState> delete_execution_p)
    : planner(std::move(planner_p)), delete_execution(std::move(delete_execution_p)) {
}

IcebergMultiFileList::~IcebergMultiFileList() {
}

IcebergScanPlanner &IcebergMultiFileList::GetScanPlanner() {
	return *planner;
}

const IcebergScanPlanner &IcebergMultiFileList::GetScanPlanner() const {
	return *planner;
}

bool IcebergMultiFileList::SupportsLateMaterialization() const {
	const auto version = planner->GetMetadata().iceberg_version;
	return version == 2 || version == 3;
}

unique_ptr<MultiFileList> IcebergMultiFileList::Copy() const {
	// The view already shares the table and snapshot in its immutable configuration.
	auto result = unique_ptr<IcebergMultiFileList>(
	    new IcebergMultiFileList(planner->CreateView(IcebergTableFilters()), delete_execution));
	result->have_bound = have_bound;
	result->names = names;
	result->types = types;
	return std::move(result);
}

IcebergDeleteExecutionState &IcebergMultiFileList::GetDeleteReader() const {
	return *delete_execution;
}

void IcebergMultiFileList::SetTable(IcebergTableSchemaVersion &table) {
	planner->SetTable(table);
}

optional_ptr<IcebergTableSchemaVersion> IcebergMultiFileList::GetTable() const {
	return planner->GetTable();
}

void IcebergMultiFileList::Bind(vector<LogicalType> &return_types, vector<Identifier> &names) {
	if (have_bound) {
		names = StringsToIdentifiers(this->names);
		return_types = types;
		return;
	}
	if (!planner->HasScanInfo()) {
		D_ASSERT(!planner->GetPath().empty());
		auto resolved_metadata =
		    IcebergUtils::ResolveTableMetadata(planner->GetContext(), planner->GetPath(), planner->GetOptions());
		auto &metadata = *resolved_metadata.metadata;
		auto snapshot_info = metadata.GetSnapshot(*planner->GetOptions().snapshot_lookup);
		auto &schema = metadata.GetSchemaFromId(snapshot_info.schema_id);
		planner->SetScanInfo(make_shared_ptr<IcebergScanInfo>(resolved_metadata.table_location,
		                                                      std::move(resolved_metadata.metadata), snapshot_info,
		                                                      schema, std::move(resolved_metadata.file_secret)));
	}
	for (auto &schema_entry : planner->GetSchema().columns) {
		names.push_back(Identifier(schema_entry->name));
		return_types.push_back(schema_entry->type);
	}
	QueryResult::DeduplicateColumns(names);
	have_bound = true;
	this->names = IdentifiersToStrings(names);
	types = return_types;
}

shared_ptr<IcebergDeleteData> IcebergMultiFileList::GetExistingPositionalDeleteData(const string &file_path) const {
	return delete_execution->GetExistingPositionalDeleteData(file_path);
}

IcebergDeletePlan IcebergMultiFileList::ProcessDeletes(const IcebergFileScanTask &task) const {
	IcebergDeleteExecutionContext execution {planner->GetContext(),  FileSystem::GetFileSystem(planner->GetContext()),
	                                         planner->GetPath(),     planner->GetOptions(),
	                                         planner->GetMetadata(), planner->GetFileSecret()};
	return delete_execution->ProcessDeletes(execution, task.original_file_path, task.delete_files);
}

unique_ptr<IcebergMultiFileList>
IcebergMultiFileList::PushdownInternal(TableFilterSet &new_filters, const vector<ColumnIndex> &column_indexes) const {
	IcebergTableFilters result_filter_set;
	for (auto &entry : new_filters) {
		auto projection_index = ProjectionIndex(entry.GetIndex().GetIndex());
		auto &column_index = column_indexes[projection_index];
		auto primary_index = column_index.GetPrimaryIndex();
		if (primary_index >= names.size()) {
			continue;
		}
		auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "IcebergMultiFileList::PushdownInternal");
		result_filter_set.PushFilter(column_index, filter.Copy());
	}
	return WithPlannerFilters(std::move(result_filter_set));
}

unique_ptr<IcebergMultiFileList> IcebergMultiFileList::WithPlannerFilters(IcebergTableFilters filters) const {
	auto result = unique_ptr<IcebergMultiFileList>(
	    new IcebergMultiFileList(planner->CreateView(std::move(filters)), delete_execution));
	result->have_bound = true;
	result->names = names;
	result->types = types;
	return result;
}

unique_ptr<MultiFileList>
IcebergMultiFileList::DynamicFilterPushdown(MultiFileDynamicPushdownInfo &pushdown_info) const {
	auto &column_indexes = pushdown_info.column_indexes;
	auto &filters = pushdown_info.filters;
	if (!filters.HasFilters()) {
		return nullptr;
	}

	auto filters_copy = filters.Copy();
	D_ASSERT(filters_copy->FilterCount() >= planner->Filters().FilterCount());
	bool filters_changed = false;
	for (auto &entry : filters) {
		auto &filter =
		    ExpressionFilter::GetExpressionFilter(entry.Filter(), "IcebergMultiFileList::DynamicFilterPushdown");
		auto column_id = column_indexes[entry.GetIndex().GetIndex()];
		auto previous = planner->Filters().TryGetFilterByColumnIndex(column_id);
		if (!previous || !IcebergTableFilters::FiltersEqual(filter, *previous)) {
			filters_changed = true;
		}
	}
	return filters_changed ? PushdownInternal(*filters_copy, column_indexes) : nullptr;
}

// Statistics propagation runs after pushdown. Remove impossible IS NULL arms while the scan can still prune files.
static void SimplifyNullDisjunction(unique_ptr<Expression> &filter, const MultiFilePushdownInfo &info,
                                    const IcebergScanPlanner &planner) {
	if (filter->GetExpressionType() != ExpressionType::CONJUNCTION_OR) {
		return;
	}
	auto impossible = [&](const unique_ptr<Expression> &arm) {
		if (arm->GetExpressionType() != ExpressionType::OPERATOR_IS_NULL) {
			return false;
		}
		auto &child = *arm->Cast<BoundOperatorExpression>().GetChildren()[0];
		if (child.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return false;
		}
		auto &ref = child.Cast<BoundColumnRefExpression>();
		auto &binding = ref.Binding();
		if (ref.Depth() != 0 || binding.table_index != info.table_index ||
		    binding.column_index >= info.column_indexes.size()) {
			return false;
		}
		auto stats = planner.GetColumnStatistics(info.column_indexes[binding.column_index]);
		return stats && !stats->CanHaveNull();
	};
	auto &arms = filter->Cast<BoundConjunctionExpression>().GetChildrenMutable();
	arms.erase(std::remove_if(arms.begin(), arms.end(), impossible), arms.end());
	if (arms.empty()) {
		filter = make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
	} else if (arms.size() == 1) {
		auto remaining = std::move(arms.front());
		filter = std::move(remaining);
	}
}

unique_ptr<MultiFileList> IcebergMultiFileList::ComplexFilterPushdown(ClientContext &context, const MultiFileOptions &,
                                                                      MultiFilePushdownInfo &info,
                                                                      vector<unique_ptr<Expression>> &filters) const {
	if (filters.empty()) {
		return nullptr;
	}
	FilterCombiner combiner(context);
	for (auto &filter : filters) {
		SimplifyNullDisjunction(filter, info, *planner);
		combiner.AddFilter(filter->Copy());
	}
	vector<FilterPushdownResult> unused;
	auto filter_set = combiner.GenerateTableScanFilters(info.column_indexes, unused);
	if (!filter_set.HasFilters()) {
		return nullptr;
	}
	return PushdownInternal(filter_set, info.column_indexes);
}

OpenFileInfo IcebergMultiFileList::GetFileInternal(idx_t file_id) const {
	auto task = planner->GetDataFileDescriptor(file_id);
	if (!task) {
		return OpenFileInfo();
	}
	auto file = IcebergMultiFileReader::FileInfo(*task);
	planner->GetFileSecret().Apply(file);
	return file;
}

vector<OpenFileInfo> IcebergMultiFileList::GetAllFiles() const {
	vector<OpenFileInfo> result;
	for (idx_t i = 0;; i++) {
		auto file = GetFileInternal(i);
		if (file.path.empty()) {
			break;
		}
		result.push_back(std::move(file));
	}
	return result;
}

FileExpandResult IcebergMultiFileList::GetExpandResult() const {
	if (have_bound) {
		GetFileInternal(1);
	}
	return FileExpandResult::MULTIPLE_FILES;
}

idx_t IcebergMultiFileList::GetTotalFileCount() const {
	return planner->GetTotalFileCount();
}

unique_ptr<NodeStatistics> IcebergMultiFileList::GetCardinality(ClientContext &) const {
	return planner->GetCardinality();
}

OpenFileInfo IcebergMultiFileList::GetFile(idx_t file_id) const {
	return GetFileInternal(file_id);
}

} // namespace duckdb
