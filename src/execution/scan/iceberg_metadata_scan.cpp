#include "execution/scan/iceberg_metadata_scan.hpp"

#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/schema/iceberg_table_schema.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"

namespace duckdb {

bool IcebergMetadataScan::IsEmptyColumn(const ColumnIndex &column) {
	return column.IsEmptyColumn();
}

static optional_ptr<const IcebergColumnDefinition> TryGetSupportedColumn(const IcebergTableSchema &schema,
                                                                         const ColumnIndex &column) {
	if (!column.HasPrimaryIndex() || column.IsVirtualColumn() || column.HasChildren() || column.IsPushdownExtract() ||
	    column.GetPrimaryIndex() >= schema.columns.size()) {
		return nullptr;
	}
	auto &definition = IcebergTableSchema::GetFromColumnIndex(schema.columns, column, 0);
	auto type_id = definition.type.id();
	//! Keep these types on Parquet to match the scan-task optimization carried by DuckScales. UUID partition
	//! constants have historically differed across Iceberg revisions, and floating-point equality distinguishes
	//! values such as signed zero that partition metadata can collapse.
	if (type_id == LogicalTypeId::UUID || type_id == LogicalTypeId::FLOAT || type_id == LogicalTypeId::DOUBLE) {
		return nullptr;
	}
	return &definition;
}

const Value *IcebergMetadataScan::TryGetConstant(const IcebergTableMetadata &metadata, const IcebergTableSchema &schema,
                                                 const IcebergFileScanTask &task, const ColumnIndex &column) {
	auto definition = TryGetSupportedColumn(schema, column);
	if (!definition) {
		return nullptr;
	}
	auto &partition_specs = metadata.GetPartitionSpecs();
	auto spec_entry = partition_specs.find(task.partition_spec_id);
	if (spec_entry == partition_specs.end()) {
		return nullptr;
	}
	auto partition_field = spec_entry->second.TryGetFieldBySourceId(definition->id);
	if (!partition_field || partition_field->transform != IcebergTransformType::IDENTITY) {
		return nullptr;
	}
	auto constant = task.partition_constants.find(definition->id);
	if (constant == task.partition_constants.end() || constant->second.type() != definition->type) {
		return nullptr;
	}
	return &constant->second;
}

bool IcebergMetadataScan::ColumnsMayUseMetadata(const IcebergTableMetadata &metadata, const IcebergTableSchema &schema,
                                                const vector<ColumnIndex> &columns) {
	for (auto &column : columns) {
		if (IsEmptyColumn(column)) {
			continue;
		}
		auto definition = TryGetSupportedColumn(schema, column);
		if (!definition) {
			return false;
		}
		bool identity_source = false;
		for (auto &spec : metadata.GetPartitionSpecs()) {
			auto field = spec.second.TryGetFieldBySourceId(definition->id);
			if (field && field->transform == IcebergTransformType::IDENTITY) {
				identity_source = true;
				break;
			}
		}
		if (!identity_source) {
			return false;
		}
	}
	return true;
}

bool IcebergMetadataScan::FiltersEligible(const TableFilterSet &filters, const vector<ColumnIndex> &columns) {
	if (filters.HasMultiColumnFilters()) {
		return false;
	}
	for (auto &entry : filters) {
		if (entry.GetIndex().GetIndex() >= columns.size() || IsEmptyColumn(columns[entry.GetIndex().GetIndex()]) ||
		    entry.Filter().filter_type != TableFilterType::EXPRESSION_FILTER) {
			return false;
		}
		auto &filter = entry.Filter().Cast<ExpressionFilter>();
		if (!filter.expr || !filter.column_indexes.empty() || !filter.expr->IsConsistent() || filter.expr->CanThrow()) {
			return false;
		}
	}
	return true;
}

bool IcebergMetadataScan::ColumnsEligible(const IcebergTableMetadata &metadata, const IcebergTableSchema &schema,
                                          const IcebergFileScanTask &task, const vector<ColumnIndex> &columns) {
	for (auto &column : columns) {
		if (!IsEmptyColumn(column) && !TryGetConstant(metadata, schema, task, column)) {
			return false;
		}
	}
	return true;
}

IcebergMetadataFileReader::IcebergMetadataFileReader(OpenFileInfo file) : BaseFileReader(std::move(file)) {
}

void IcebergMetadataFileReader::SetRecordCount(int64_t record_count) {
	if (record_count < 0) {
		throw InvalidInputException("Iceberg metadata-only scan requires a nonnegative record count");
	}
	row_count = NumericCast<idx_t>(record_count);
	configured = true;
}

bool IcebergMetadataFileReader::TryInitializeScan(ClientContext &, GlobalTableFunctionState &,
                                                  LocalTableFunctionState &) {
	if (!configured) {
		throw InternalException("Iceberg metadata-only reader was not configured");
	}
	if (claimed || row_count == 0) {
		return false;
	}
	claimed = true;
	return true;
}

AsyncResult IcebergMetadataFileReader::Scan(ClientContext &context, GlobalTableFunctionState &,
                                            LocalTableFunctionState &, DataChunk &output) {
	context.InterruptCheck();
	if (emitted >= row_count) {
		return AsyncResult(SourceResultType::FINISHED);
	}
	auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, row_count - emitted);
	output.SetChildCardinality(count);
	emitted += count;
	return AsyncResult(SourceResultType::HAVE_MORE_OUTPUT);
}

double IcebergMetadataFileReader::GetProgressInFile(ClientContext &) {
	if (!row_count) {
		return 100.0;
	}
	return 100.0 * static_cast<double>(emitted) / static_cast<double>(row_count);
}

} // namespace duckdb
