#include "storage/metadata/iceberg_table_metadata_io.hpp"
#include "execution/operator/copy/iceberg_copy_options.hpp"

#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/operator/string_cast.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/geometry_crs.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/scalar/string_functions.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

#include "common/iceberg_constants.hpp"
#include "common/iceberg_math.hpp"
#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"

namespace duckdb {

static bool WriteRowId(IcebergCopyVirtualColumns virtual_columns) {
	return virtual_columns == IcebergCopyVirtualColumns::WRITE_ROW_ID ||
	       virtual_columns == IcebergCopyVirtualColumns::WRITE_ROW_ID_AND_SEQUENCE_NUMBER;
}

static bool WriteSequenceNumber(IcebergCopyVirtualColumns virtual_columns) {
	return virtual_columns == IcebergCopyVirtualColumns::WRITE_SEQUENCE_NUMBER ||
	       virtual_columns == IcebergCopyVirtualColumns::WRITE_ROW_ID_AND_SEQUENCE_NUMBER;
}

IcebergCopyOptions::IcebergCopyOptions(unique_ptr<CopyInfo> info_p, CopyFunction copy_function_p)
    : info(std::move(info_p)), copy_function(std::move(copy_function_p)) {
}

IcebergCopyInput::IcebergCopyInput(ClientContext &context, const IcebergTableMetadata &table_metadata,
                                   const IcebergTableSchema &schema, unique_ptr<BoundCreateTableInfo> ctas_info_p)
    : table_metadata(table_metadata), schema(schema), ctas_info(std::move(ctas_info_p)) {
	if (!ctas_info) {
		auto &fs = FileSystem::GetFileSystem(context);
		data_path = IcebergTableMetadataIO::GetDataPath(table_metadata, fs);
	}

	// Get partition spec if the table is partitioned
	if (table_metadata.GetLatestPartitionSpec().IsPartitioned()) {
		partition_spec = table_metadata.FindPartitionSpecById(table_metadata.default_spec_id);
	}
}

static void StripTrailingSeparator(FileSystem &fs, string &path) {
	auto sep = fs.PathSeparator(path);
	if (!StringUtil::EndsWith(path, sep)) {
		return;
	}
	path = path.substr(0, path.size() - sep.size());
}

static vector<idx_t> GetColumnPath(const ColumnIndex &column_index) {
	vector<idx_t> path;
	path.reserve(column_index.ChildIndexCount());
	for (auto &child_index : column_index.GetChildIndexes()) {
		path.push_back(child_index.GetPrimaryIndex());
	}
	return path;
}

static ColumnIndex GetColumnIndexBySourceId(const IcebergTableSchema &schema, idx_t source_id) {
	auto column_index = schema.TryGetColumnIndexByFieldId(source_id);
	if (!column_index) {
		throw InvalidConfigurationException("Partition/sort source column with id %d not found in schema", source_id);
	}
	const auto *column = schema.columns[column_index->GetPrimaryIndex()].get();
	for (auto &child_index : column_index->GetChildIndexes()) {
		if (column->type.id() != LogicalTypeId::STRUCT) {
			throw InvalidConfigurationException("Partition/sort source id %d is nested inside a list or map",
			                                    source_id);
		}
		column = column->GetChild(child_index.GetPrimaryIndex()).get();
	}
	if (column->type.IsNested()) {
		throw InvalidConfigurationException("Partition/sort source id %d must refer to a primitive column", source_id);
	}
	return *column_index;
}

static bool IsTopLevelColumnSourceId(const IcebergTableSchema &schema, idx_t source_id) {
	auto column_index = GetColumnIndexBySourceId(schema, source_id);
	return column_index.ChildIndexCount() == 0;
}

//! SPEC (Appendix A): `unknown` has no physical Parquet type and must be omitted from data files.
static bool IsWrittenToDataFile(const LogicalType &type) {
	return type.id() != LogicalTypeId::SQLNULL;
}

//! The type used to write a column, with the omitted fields left out. Parquet keeps nullness in the definition
//! levels of a value's leaves, so a container left without any leaf cannot be written. `path` names the position
//! of `type` in the column, so that an error points at the container that has no leaf left.
static LogicalType GetWrittenType(const LogicalType &type, const string &path) {
	D_ASSERT(IsWrittenToDataFile(type));
	switch (type.id()) {
	case LogicalTypeId::GEOGRAPHY:
		// Parquet defines an omitted CRS as OGC:CRS84. Iceberg Java compares explicit CRS strings, so an
		// expanded PROJJSON definition of CRS84 would fail to match the identifier in the Iceberg schema.
		if (GeoType::HasCRS(type) &&
		    StringUtil::CIEquals(GeoType::GetCRS(type).GetIdentifier(), IcebergConstants::DefaultGeometryCRS)) {
			return LogicalType::GEOGRAPHY();
		}
		return type;
	case LogicalTypeId::STRUCT: {
		child_list_t<LogicalType> children;
		for (auto &child : StructType::GetChildTypes(type)) {
			if (!IsWrittenToDataFile(child.second)) {
				continue;
			}
			children.emplace_back(child.first, GetWrittenType(child.second, path + "." + child.first));
		}
		if (children.empty()) {
			throw NotImplementedException(
			    "Cannot write \"%s\": a struct whose fields are all of type unknown has no data file representation",
			    path);
		}
		return LogicalType::STRUCT(std::move(children));
	}
	case LogicalTypeId::LIST: {
		auto &element = ListType::GetChildType(type);
		if (!IsWrittenToDataFile(element)) {
			throw NotImplementedException(
			    "Cannot write \"%s\": a list element of type unknown has no data file representation", path);
		}
		return LogicalType::LIST(GetWrittenType(element, path + ".element"));
	}
	case LogicalTypeId::MAP: {
		auto &key = MapType::KeyType(type);
		auto &value = MapType::ValueType(type);
		if (!IsWrittenToDataFile(key) || !IsWrittenToDataFile(value)) {
			throw NotImplementedException(
			    "Cannot write \"%s\": a map key or value of type unknown has no data file representation", path);
		}
		return LogicalType::MAP(GetWrittenType(key, path + ".key"), GetWrittenType(value, path + ".value"));
	}
	default:
		return type;
	}
}

//! FIELD_IDS entry for a written column: its field id, or the ids of the fields it is written with.
static Value GetWrittenFieldIdValue(const IcebergColumnDefinition &column) {
	auto column_value = Value::BIGINT(column.id);
	if (!column.GetChildCount()) {
		return column_value;
	}
	child_list_t<Value> values;
	values.emplace_back("__duckdb_field_id", std::move(column_value));
	for (auto &child : column.GetChildren()) {
		if (!IsWrittenToDataFile(child->type)) {
			continue;
		}
		values.emplace_back(child->name, GetWrittenFieldIdValue(*child));
	}
	return Value::STRUCT(std::move(values));
}

//! Whether every partition value is a top-level written column, so the copy operator can partition on the
//! columns themselves. Transforms, nested sources and columns absent from the data file (unknown) need a
//! computed partition value instead. Floating-point identity fields need a key that distinguishes signed zeros.
bool IcebergCopyOptions::CanWriteIdentityPartitionsDirectly(const IcebergPartitionSpec &spec,
                                                            const IcebergTableSchema &schema) {
	for (auto &field : spec.fields) {
		if (field.transform.Type() == IcebergTransformType::VOID_TRANSFORM) {
			continue;
		}
		if (field.transform.Type() != IcebergTransformType::IDENTITY) {
			return false;
		}
		if (!IsTopLevelColumnSourceId(schema, field.source_id)) {
			return false;
		}
		auto &type = schema.GetColumnByFieldId(field.source_id).type;
		if (!IsWrittenToDataFile(type) || type.IsFloating()) {
			return false;
		}
	}
	return true;
}

//===--------------------------------------------------------------------===//
// Partition Expression Generation
//===--------------------------------------------------------------------===//

static unique_ptr<Expression> CreateSourceColumnReference(ClientContext &context, const IcebergCopyInput &copy_input,
                                                          uint64_t source_id) {
	auto column_index = GetColumnIndexBySourceId(copy_input.schema, source_id);
	auto primary_index = column_index.GetPrimaryIndex();
	auto &root_column = *copy_input.schema.columns[primary_index];
	auto result = make_uniq<BoundReferenceExpression>(root_column.type, primary_index);
	return IcebergUtils::ExtractStructField(context, std::move(result), GetColumnPath(column_index));
}

static unique_ptr<Expression> BindTransformFunction(ClientContext &context, const string &name,
                                                    vector<unique_ptr<Expression>> children) {
	ErrorData error;
	FunctionBinder binder(context);
	auto function =
	    binder.BindScalarFunction(Identifier::DefaultSchema(), Identifier(name), std::move(children), error, false);
	if (!function) {
		error.Throw();
	}
	return function;
}

//! Convert TIMESTAMP_NS to TIMESTAMP by rounding down
static bool CastTimestampNsToTimestampFloor(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	UnaryExecutor::Execute<timestamp_ns_t, timestamp_t>(source, result, count, [](timestamp_ns_t input) {
		if (!input.IsFinite()) {
			return timestamp_t(input.value);
		}
		return timestamp_t(IcebergNanosToMicrosFloor(input.value));
	});
	return true;
}

template <class T>
static bool CastFloatingPartitionKey(Vector &source, Vector &result, idx_t count, CastParameters &) {
	auto &heap = StringVector::GetStringHeap(result);
	UnaryExecutor::Execute<T, string_t>(source, result, count, [&](T value) {
		return Value::IsNan(value) ? string_t("nan") : StringCast::Operation(value, heap);
	});
	return true;
}

//! Iceberg partition/sort transforms for year/month/day/hour are defined as:
//! - years: date_diff('year', DATE '1970-01-01', source_column)
//! - months: date_diff('month', DATE '1970-01-01', source_column)
//! - days: date_diff('day', DATE '1970-01-01', source_column)
//! - hours: date_diff('hour', TIMESTAMP '1970-01-01', source_column)
static unique_ptr<Expression> GetDateDiffFunction(ClientContext &context, const IcebergCopyInput &copy_input,
                                                  const string &date_part, uint64_t source_id) {
	vector<unique_ptr<Expression>> children;
	children.push_back(make_uniq<BoundConstantExpression>(Value(date_part)));
	if (date_part == "hour") {
		children.push_back(make_uniq<BoundConstantExpression>(Value::TIMESTAMP(Timestamp::FromEpochSeconds(0))));
	} else {
		children.push_back(make_uniq<BoundConstantExpression>(Value::DATE(Date::FromDate(Date::EPOCH_YEAR, 1, 1))));
	}

	auto source = CreateSourceColumnReference(context, copy_input, source_id);
	auto source_type = source->GetReturnType().id();
	auto target_type = source->GetReturnType();
	if (source_type == LogicalTypeId::TIMESTAMP_TZ) {
		target_type = LogicalType::TIMESTAMP;
	}
	if (source_type == LogicalTypeId::TIMESTAMP_TZ_NS) {
		target_type = LogicalType::TIMESTAMP_NS;
	}
	if (source->GetReturnType() != target_type) {
		// the built-in TIMESTAMPTZ -> TIMESTAMP cast keeps the UTC value, independent of the session time zone
		CastFunctionSet default_casts;
		auto get_input = GetCastFunctionInput::Default();
		auto bound_cast = default_casts.GetCastFunction(source->GetReturnType(), target_type, get_input);
		source = BoundCastExpression::Create(std::move(source), target_type, std::move(bound_cast));
	}
	if (target_type.id() == LogicalTypeId::TIMESTAMP_NS) {
		source = BoundCastExpression::Create(std::move(source), LogicalType::TIMESTAMP,
		                                     BoundCastInfo(CastTimestampNsToTimestampFloor));
	}
	children.push_back(std::move(source));
	return BindTransformFunction(context, "date_diff", std::move(children));
}

static unique_ptr<Expression> GetBucketExpression(ClientContext &context, const IcebergCopyInput &copy_input,
                                                  uint64_t source_id, const IcebergTransform &transform) {
	vector<unique_ptr<Expression>> children;
	children.push_back(
	    make_uniq<BoundConstantExpression>(Value::INTEGER(static_cast<int32_t>(transform.GetBucketModulo()))));
	children.push_back(CreateSourceColumnReference(context, copy_input, source_id));
	return BindTransformFunction(context, "iceberg_bucket", std::move(children));
}

static unique_ptr<Expression> GetTruncateExpression(ClientContext &context, const IcebergCopyInput &copy_input,
                                                    uint64_t source_id, const IcebergTransform &transform) {
	vector<unique_ptr<Expression>> children;
	children.push_back(
	    make_uniq<BoundConstantExpression>(Value::INTEGER(static_cast<int32_t>(transform.GetTruncateWidth()))));
	children.push_back(CreateSourceColumnReference(context, copy_input, source_id));
	return BindTransformFunction(context, "iceberg_truncate", std::move(children));
}

static unique_ptr<Expression> GetTransformExpression(ClientContext &context, const IcebergCopyInput &copy_input,
                                                     uint64_t source_id, const IcebergTransform &transform,
                                                     const char *usage) {
	switch (transform.Type()) {
	case IcebergTransformType::IDENTITY: {
		return CreateSourceColumnReference(context, copy_input, source_id);
	}
	case IcebergTransformType::YEAR:
		return GetDateDiffFunction(context, copy_input, "year", source_id);
	case IcebergTransformType::MONTH:
		return GetDateDiffFunction(context, copy_input, "month", source_id);
	case IcebergTransformType::DAY:
		return GetDateDiffFunction(context, copy_input, "day", source_id);
	case IcebergTransformType::HOUR:
		return GetDateDiffFunction(context, copy_input, "hour", source_id);
	case IcebergTransformType::BUCKET:
		return GetBucketExpression(context, copy_input, source_id, transform);
	case IcebergTransformType::TRUNCATE:
		return GetTruncateExpression(context, copy_input, source_id, transform);
	case IcebergTransformType::VOID_TRANSFORM:
		throw InvalidInputException("VOID partition transform should not be used for %s", usage);
	default:
		throw NotImplementedException("Unsupported %s transform type", usage);
	}
}

//===--------------------------------------------------------------------===//
// Partition directories
//===--------------------------------------------------------------------===//

//! Division rounding towards negative infinity, e.g. FloorDivide(-1, 12) = -1 where -1 / 12 = 0
static int64_t FloorDivide(int64_t value, int64_t divisor) {
	D_ASSERT(divisor != 0);
	auto quotient = value / divisor;
	auto remainder = value % divisor;
	// C++ rounds towards zero, which rounds up when the exact result is negative
	if (remainder != 0 && (remainder < 0) != (divisor < 0)) {
		quotient--;
	}
	return quotient;
}

//! e.g. PadNumber(5, 2) = "05", PadNumber(-5, 4) = "-005", like printf's "%0*d"
//! The width is a minimum: longer numbers are not cut, e.g. PadNumber(12345, 4) = "12345"
static string PadNumber(int64_t value, idx_t width) {
	// unsigned, so that negating the minimum int64_t does not overflow
	uint64_t magnitude = value < 0 ? 0 - static_cast<uint64_t>(value) : static_cast<uint64_t>(value);
	auto digits = std::to_string(magnitude);
	idx_t sign_width = value < 0 ? 1 : 0;
	if (digits.size() + sign_width < width) {
		digits.insert(0, width - sign_width - digits.size(), '0');
	}
	return value < 0 ? "-" + digits : digits;
}

//! yyyy-MM-dd of a day ordinal (days since 1970-01-01)
static bool TryFormatDay(int64_t days, string &result) {
	if (days < NumericLimits<int32_t>::Minimum() || days > NumericLimits<int32_t>::Maximum()) {
		return false;
	}
	date_t date(static_cast<int32_t>(days));
	if (!date.IsFinite()) {
		return false;
	}
	int32_t year, month, day;
	Date::Convert(date, year, month, day);
	result = PadNumber(year, 4) + "-" + PadNumber(month, 2) + "-" + PadNumber(day, 2);
	return true;
}

//! The human readable form of a temporal partition value, as Iceberg's Transform::toHumanString writes it into
//! partition paths: year "2026", month "2026-11", day "2026-11-12", hour "2026-11-12-10".
static string TemporalPartitionValueToString(IcebergTransformType transform, int64_t value) {
	string result;
	switch (transform) {
	case IcebergTransformType::YEAR:
		return PadNumber(Date::EPOCH_YEAR + value, 4);
	case IcebergTransformType::MONTH:
		return PadNumber(Date::EPOCH_YEAR + FloorDivide(value, 12), 4) + "-" +
		       PadNumber(value - FloorDivide(value, 12) * 12 + 1, 2);
	case IcebergTransformType::DAY: {
		auto formatted = TryFormatDay(value, result);
		// date_diff on a finite DATE or TIMESTAMP always gives a day within the date range
		D_ASSERT(formatted);
		if (formatted) {
			return result;
		}
		break;
	}
	case IcebergTransformType::HOUR: {
		auto days = FloorDivide(value, 24);
		auto formatted = TryFormatDay(days, result);
		D_ASSERT(formatted);
		if (formatted) {
			return result + "-" + PadNumber(value - days * 24, 2);
		}
		break;
	}
	default:
		throw InternalException("Partition transform has no temporal partition value");
	}
	// out of the date range: fall back to the ordinal, the path is only for humans
	return std::to_string(value);
}

template <IcebergTransformType TRANSFORM>
static void TemporalPartitionValueFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	UnaryExecutor::Execute<int64_t, string_t>(args.data[0], result, args.size(), [&](int64_t value) {
		return StringVector::AddString(result, TemporalPartitionValueToString(TRANSFORM, value));
	});
}

static bool IsTemporalTransform(IcebergTransformType transform) {
	switch (transform) {
	case IcebergTransformType::YEAR:
	case IcebergTransformType::MONTH:
	case IcebergTransformType::DAY:
	case IcebergTransformType::HOUR:
		return true;
	default:
		return false;
	}
}

static ScalarFunction GetTemporalPartitionValueFunction(IcebergTransformType transform) {
	scalar_function_t function;
	switch (transform) {
	case IcebergTransformType::YEAR:
		function = TemporalPartitionValueFunction<IcebergTransformType::YEAR>;
		break;
	case IcebergTransformType::MONTH:
		function = TemporalPartitionValueFunction<IcebergTransformType::MONTH>;
		break;
	case IcebergTransformType::DAY:
		function = TemporalPartitionValueFunction<IcebergTransformType::DAY>;
		break;
	case IcebergTransformType::HOUR:
		function = TemporalPartitionValueFunction<IcebergTransformType::HOUR>;
		break;
	default:
		throw InternalException("Partition transform has no temporal partition value");
	}
	return ScalarFunction("iceberg_temporal_partition_value", {LogicalType::BIGINT}, LogicalType::VARCHAR, function);
}

static OrderType GetDuckDBOrderType(const string &direction) {
	if (StringUtil::CIEquals(direction, "asc")) {
		return OrderType::ASCENDING;
	}
	if (StringUtil::CIEquals(direction, "desc")) {
		return OrderType::DESCENDING;
	}
	throw NotImplementedException("Unsupported Iceberg sort direction '%s'", direction);
}

static OrderByNullType GetDuckDBNullOrder(const string &null_order) {
	if (StringUtil::CIEquals(null_order, "nulls-first")) {
		return OrderByNullType::NULLS_FIRST;
	}
	if (StringUtil::CIEquals(null_order, "nulls-last")) {
		return OrderByNullType::NULLS_LAST;
	}
	throw NotImplementedException("Unsupported Iceberg null order '%s'", null_order);
}

template <class FLOAT, class UINT>
static bool CastFloatingSortKey(Vector &source, Vector &result, idx_t count, CastParameters &) {
	static_assert(sizeof(FLOAT) == sizeof(UINT), "Floating-point sort keys must match the input width");
	UnaryExecutor::Execute<FLOAT, UINT>(source, result, count, [](FLOAT value) {
		constexpr auto sign_bit = UINT(1) << (sizeof(UINT) * 8 - 1);
		auto bits = Load<UINT>(const_data_ptr_cast(&value));
		bool negative = (bits & sign_bit) != 0;
		if (Value::IsNan(value)) {
			// NaNs of each sign tie, beyond their respective infinity.
			return negative ? NumericLimits<UINT>::Minimum() : NumericLimits<UINT>::Maximum();
		}
		// Reverse the negative bit patterns and move nonnegative ones above them, putting -0 just before +0.
		return negative ? ~bits : (bits ^ sign_bit);
	});
	return true;
}

static void GenerateSortOrderExpressions(ClientContext &context, const IcebergCopyInput &copy_input,
                                         IcebergCopyOptions &result) {
	if (!copy_input.table_metadata.HasSortOrder()) {
		return;
	}
	auto &sort_order = copy_input.table_metadata.GetLatestSortOrder();
	if (!sort_order.IsSorted()) {
		return;
	}
	for (auto &field : sort_order.fields) {
		auto expr = GetTransformExpression(context, copy_input, field.source_id, field.transform, "sorting");
		if (expr->GetReturnType().id() == LogicalTypeId::FLOAT) {
			expr = BoundCastExpression::Create(std::move(expr), LogicalType::UINTEGER,
			                                   BoundCastInfo(CastFloatingSortKey<float, uint32_t>));
		} else if (expr->GetReturnType().id() == LogicalTypeId::DOUBLE) {
			expr = BoundCastExpression::Create(std::move(expr), LogicalType::UBIGINT,
			                                   BoundCastInfo(CastFloatingSortKey<double, uint64_t>));
		}
		result.order_columns.emplace_back(GetDuckDBOrderType(field.direction), GetDuckDBNullOrder(field.null_order),
		                                  std::move(expr));
	}
}

//===--------------------------------------------------------------------===//
// Data file write layout
//===--------------------------------------------------------------------===//

namespace {

//! One column of the chunk handed to the copy operator, and how to produce it from the child plan.
struct IcebergWriteColumn {
	string name;
	LogicalType type;
	//! Expression over the child plan output (a plain column reference, or a partition transform). Used as the
	//! projection expression when one is needed, and to tell where the column comes from when it is not.
	unique_ptr<Expression> source;
	//! FIELD_IDS entry for the parquet writer; unset for columns that are not written to the file.
	optional<Value> field_id;
	//! Added only to route rows by a transformed partition value (e.g. day(ts)); not written to the file.
	bool is_computed_partition_value = false;
	//! The transform producing a computed partition value.
	IcebergTransformType transform = IcebergTransformType::INVALID;
};

//! The layout of the chunk that reaches the copy operator. Built once, so that the copy bind
//! (names/types/FIELD_IDS), the projection and the partition column positions cannot disagree.
struct IcebergWriteLayout {
	vector<IcebergWriteColumn> columns;
	//! Positions in `columns` used to partition the output.
	vector<idx_t> partition_columns;

	//! Identity partitioning routes by written columns, which stay in the file; transformed partition values
	//! are computed columns that are stripped. PhysicalCopyToFile has a single flag, so they never mix.
	bool WritePartitionColumns() const {
		return partition_columns.empty() || !columns[partition_columns[0]].is_computed_partition_value;
	}
};

} // namespace

//! The child plan column a layout column passes through unchanged, if it is a plain reference.
static optional_idx PassThroughIndex(const IcebergWriteColumn &column) {
	if (column.source->GetExpressionType() != ExpressionType::BOUND_REF) {
		return optional_idx();
	}
	return column.source->Cast<BoundReferenceExpression>().Index();
}

//! Position in the layout of the written column that passes through the given child plan column.
static idx_t FindWrittenColumn(const IcebergWriteLayout &layout, idx_t child_idx) {
	for (idx_t i = 0; i < layout.columns.size(); i++) {
		auto &column = layout.columns[i];
		if (!column.is_computed_partition_value && PassThroughIndex(column) == child_idx) {
			return i;
		}
	}
	throw InternalException("Child plan column %d is not written to the data file", child_idx);
}

//! Number of columns the child plan produces: the schema columns followed by the virtual columns.
idx_t IcebergCopyInput::ChildColumnCount() const {
	idx_t count = schema.columns.size();
	if (WriteRowId(virtual_columns)) {
		count++;
	}
	if (WriteSequenceNumber(virtual_columns)) {
		count++;
	}
	return count;
}

//! A projection is needed unless every column of the child plan output passes through unchanged.
static bool NeedsProjection(const IcebergWriteLayout &layout, const IcebergCopyInput &copy_input) {
	if (layout.columns.size() != copy_input.ChildColumnCount()) {
		return true;
	}
	for (idx_t i = 0; i < layout.columns.size(); i++) {
		if (PassThroughIndex(layout.columns[i]) != i) {
			return true;
		}
	}
	return false;
}

static IcebergWriteLayout BuildWriteLayout(ClientContext &context, const IcebergCopyInput &copy_input) {
	IcebergWriteLayout layout;
	auto &schema = copy_input.schema;
	// Parquet field IDs and file statistics both use column names. Even an omitted column can claim lineage statistics.
	schema.VerifyRowLineageWrite(WriteRowId(copy_input.virtual_columns),
	                             WriteSequenceNumber(copy_input.virtual_columns));
	// A data file holds every field, so a field DuckDB can't write blocks every write to the table
	for (auto &column : schema.columns) {
		string path;
		auto unsupported = column->FindUnsupported(path);
		if (unsupported) {
			throw NotImplementedException("Writing to a table with field \"%s\" is not supported: %s", path,
			                              *unsupported->unsupported);
		}
	}

	// Physical columns, in schema order. The child plan produces every schema column, so the source
	// index is the schema index even when earlier columns are omitted.
	for (idx_t schema_idx = 0; schema_idx < schema.columns.size(); schema_idx++) {
		auto &column = *schema.columns[schema_idx];
		if (!IsWrittenToDataFile(column.type)) {
			// e.g. unknown: the column stays in the schema but has no data file representation
			continue;
		}
		IcebergWriteColumn write_column;
		write_column.name = column.name;
		write_column.type = GetWrittenType(column.type, column.name);
		write_column.source = make_uniq<BoundReferenceExpression>(column.type, schema_idx);
		if (write_column.type != column.type) {
			// casting to the written type drops the omitted fields from the value
			write_column.source =
			    BoundCastExpression::AddCastToType(context, std::move(write_column.source), write_column.type);
		}
		write_column.field_id = GetWrittenFieldIdValue(column);
		layout.columns.push_back(std::move(write_column));
	}

	// Virtual columns follow the schema columns in the child plan output.
	idx_t child_idx = schema.columns.size();
	if (WriteRowId(copy_input.virtual_columns)) {
		IcebergWriteColumn write_column;
		write_column.name = "_row_id";
		write_column.type = LogicalType::BIGINT;
		write_column.source = make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, child_idx++);
		write_column.field_id = Value::BIGINT(MultiFileReader::ROW_ID_FIELD_ID);
		layout.columns.push_back(std::move(write_column));
	}
	if (WriteSequenceNumber(copy_input.virtual_columns)) {
		IcebergWriteColumn write_column;
		write_column.name = "_last_updated_sequence_number";
		write_column.type = LogicalType::BIGINT;
		write_column.source = make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, child_idx++);
		write_column.field_id = Value::BIGINT(MultiFileReader::LAST_UPDATED_SEQUENCE_NUMBER_ID);
		layout.columns.push_back(std::move(write_column));
	}
	D_ASSERT(child_idx == copy_input.ChildColumnCount());

	if (!copy_input.partition_spec) {
		return layout;
	}
	auto &spec = *copy_input.partition_spec;

	if (IcebergCopyOptions::CanWriteIdentityPartitionsDirectly(spec, schema)) {
		// All transforms are identity: partition on the written columns themselves.
		for (auto &field : spec.fields) {
			if (field.transform.Type() == IcebergTransformType::VOID_TRANSFORM) {
				continue;
			}
			auto schema_idx = GetColumnIndexBySourceId(schema, field.source_id).GetPrimaryIndex();
			layout.partition_columns.push_back(FindWrittenColumn(layout, schema_idx));
		}
		return layout;
	}

	// Otherwise every field, identity included, becomes a computed column at the end of the chunk: the copy
	// operator routes rows by it and strips it before writing.
	for (auto &field : spec.fields) {
		if (field.transform.Type() == IcebergTransformType::VOID_TRANSFORM) {
			continue;
		}
		IcebergWriteColumn write_column;
		write_column.name = field.GetPartitionSpecFieldName();
		write_column.source =
		    GetTransformExpression(context, copy_input, field.source_id, field.transform, "partitioning");
		if (write_column.source->GetReturnType().IsFloating()) {
			// COPY groups floating keys using SQL equality. Route by round-trip text with a single NaN spelling;
			// the Parquet column stays numeric.
			auto cast = write_column.source->GetReturnType().id() == LogicalTypeId::FLOAT
			                ? CastFloatingPartitionKey<float>
			                : CastFloatingPartitionKey<double>;
			write_column.source =
			    BoundCastExpression::Create(std::move(write_column.source), LogicalType::VARCHAR, BoundCastInfo(cast));
		}
		write_column.type = write_column.source->GetReturnType();
		write_column.is_computed_partition_value = true;
		write_column.transform = field.transform.Type();
		layout.partition_columns.push_back(layout.columns.size());
		layout.columns.push_back(std::move(write_column));
	}
	return layout;
}

//! The hive layout of the partition directories, with temporal values in their human readable form as other Iceberg
//! writers name them, e.g. year_ts=2026 instead of year_ts=56. Null when the default hive layout already matches.
static unique_ptr<Expression> GetPartitionPathExpression(ClientContext &context, const IcebergWriteLayout &layout) {
	bool has_temporal_transform = false;
	for (auto &col_idx : layout.partition_columns) {
		has_temporal_transform |= IsTemporalTransform(layout.columns[col_idx].transform);
	}
	if (!has_temporal_transform) {
		return nullptr;
	}
	FunctionBinder function_binder(context);
	vector<unique_ptr<Expression>> components;
	for (idx_t i = 0; i < layout.partition_columns.size(); i++) {
		auto &column = layout.columns[layout.partition_columns[i]];
		// the path is evaluated over a chunk holding only the partition values, in partition column order
		unique_ptr<Expression> value = make_uniq<BoundReferenceExpression>(column.type, i);
		if (IsTemporalTransform(column.transform)) {
			value = BoundCastExpression::AddCastToType(context, std::move(value), LogicalType::BIGINT);
			vector<unique_ptr<Expression>> children;
			children.push_back(std::move(value));
			value = function_binder.BindScalarFunction(GetTemporalPartitionValueFunction(column.transform),
			                                           std::move(children));
		}
		vector<unique_ptr<Expression>> children;
		children.push_back(make_uniq<BoundConstantExpression>(Value(column.name)));
		children.push_back(std::move(value));
		components.push_back(
		    function_binder.BindScalarFunction(HivePartitionComponentFun::GetFunction(), std::move(children)));
	}
	return function_binder.BindScalarFunction(PathJoinFun::GetFunction(), std::move(components));
}

namespace {

struct IcebergParquetOptionMapping {
	const char *iceberg_option;
	const char *parquet_option;
};

// Maps from
// https://iceberg.apache.org/docs/1.10.0/configuration/#write-properties
// to
// https://github.com/duckdb/duckdb/blob/9cbb0656cd34fa3eb890963b9f961bbc8a221fa9/extension/parquet/parquet_extension.cpp#L121
static const IcebergParquetOptionMapping ICEBERG_TABLE_PROPERTY_MAPPING[] = {
    {"write.parquet.compression-codec", "codec"},
    {"write.parquet.compression-level", "compression_level"},
    {"write.parquet.dict-size-bytes", "string_dictionary_page_size_limit"},
    {"write.parquet.page-size-bytes", "data_page_size_limit"},
    {"write.parquet.row-group-size-bytes", "row_group_size_bytes"},
    {"write.parquet.row-group-size", "row_group_size"},
    {"write.parquet.row-groups-per-file", "row_groups_per_file"}};

static const idx_t ICEBERG_TABLE_PROPERTY_MAPPING_SIZE =
    sizeof(ICEBERG_TABLE_PROPERTY_MAPPING) / sizeof(IcebergParquetOptionMapping);

} // namespace

IcebergCopyOptions IcebergCopyOptions::Bind(ClientContext &context, const IcebergCopyInput &copy_input) {
	copy_input.table_metadata.VerifyDataFileFormat();

	auto info = make_uniq<CopyInfo>();
	info->file_path = copy_input.data_path;

	auto file_format = "parquet";
	info->format = file_format;
	info->is_from = false;

	// Everything the copy operator is told about its input (bind names/types, FIELD_IDS, projection,
	// partition column positions) is derived from this single layout so that they cannot disagree.
	auto layout = BuildWriteLayout(context, copy_input);

	child_list_t<Value> field_id_values;
	for (auto &column : layout.columns) {
		if (column.field_id) {
			field_id_values.emplace_back(column.name, *column.field_id);
		}
	}
	vector<Value> field_input;
	field_input.push_back(Value::STRUCT(std::move(field_id_values)));
	info->options["field_ids"] = std::move(field_input);
	for (auto &option : copy_input.options) {
		info->options[option.first] = option.second;
	}

	const auto &table_properties = copy_input.table_metadata.GetTableProperties();
	// Map Iceberg write properties to DuckDB parquet copy options
	optional_idx batch_size;
	optional_idx batch_size_bytes;
	// TODO: Iceberg properties for bloom filter are per column, duckdb's seems to be per table.
	// write.parquet.bloom-filter-fpp.column.<col> -> bloom_filter_false_positive_ratio
	// write.parquet.bloom-filter-enabled.column.<col> -> write_bloom_filter
	for (idx_t i = 0; i < ICEBERG_TABLE_PROPERTY_MAPPING_SIZE; i++) {
		auto &mapping = ICEBERG_TABLE_PROPERTY_MAPPING[i];
		auto it = table_properties.find(mapping.iceberg_option);
		if (it == table_properties.end()) {
			continue;
		}
		// DuckDB's parquet copy_to_bind ignores row_group_size(_bytes); the COPY binder resolves them into
		// batch_size(_bytes) on the copy operator instead. Do the same here, since we bypass that binder.
		if (StringUtil::CIEquals(mapping.parquet_option, "row_group_size_bytes")) {
			batch_size_bytes = IcebergUtils::ParseByteSizeOptionallyFormatted(it->second);
			continue;
		}
		if (StringUtil::CIEquals(mapping.parquet_option, "row_group_size")) {
			batch_size = StringUtil::ToUnsigned(it->second);
			continue;
		}
		info->options[mapping.parquet_option].emplace_back(it->second);
	}

	auto shred_variants = table_properties.find("write.parquet.shred-variants");
	// Iceberg defaults to no shredding when the property is absent.
	if (shred_variants == table_properties.end() ||
	    !Value(shred_variants->second).DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>()) {
		child_list_t<Value> shredding_types;
		for (auto &column : layout.columns) {
			if (column.type.id() == LogicalTypeId::VARIANT) {
				shredding_types.emplace_back(column.name, Value("VARIANT"));
			}
		}
		if (!shredding_types.empty()) {
			info->options["shredding"] = {Value::STRUCT(std::move(shredding_types))};
		}
	}

	// Always use native parquet geometry for writing
	info->options["geoparquet_version"].emplace_back("NONE");

	// Bind Copy Function
	CopyFunctionBindInput bind_input(*info);

	// copy_to_bind receives only the columns that end up in the file. Computed partition values are
	// stripped by PhysicalCopyToFile before writing, so including them would cause a type mismatch.
	vector<string> names_to_write;
	vector<LogicalType> types_to_write;
	for (auto &column : layout.columns) {
		if (column.is_computed_partition_value) {
			continue;
		}
		names_to_write.push_back(column.name);
		types_to_write.push_back(column.type);
	}

	if (names_to_write.empty()) {
		throw NotImplementedException("Cannot write to a table where every column is of type unknown: unknown "
		                              "columns are omitted from data files, leaving no columns to write");
	}

	// Get Parquet Copy function
	auto &copy_fun = IcebergUtils::GetCopyFunction(context, Identifier(file_format));
	IcebergCopyOptions result(std::move(info), copy_fun.function);
	GenerateSortOrderExpressions(context, copy_input, result);

	result.filename_pattern.SetFilenamePattern("{uuidv7}");
	auto write_target_file_size = table_properties.find("write.target-file-size-bytes");
	if (write_target_file_size != table_properties.end()) {
		result.file_size_bytes = IcebergUtils::ParseByteSizeOptionallyFormatted(write_target_file_size->second);
	}
	if (copy_input.partition_spec) {
		result.partition_output = true;
		result.write_empty_file = true;
	} else {
		result.partition_output = false;
		result.write_empty_file = false;
	}

	result.file_path = copy_input.data_path;
	// A filesystem can throw if it has been disabled, so skip if the path is empty (namely for CTAS)
	if (!result.file_path.empty()) {
		auto &fs = FileSystem::GetFileSystem(context);
		StripTrailingSeparator(fs, result.file_path);
	}
	result.file_extension = file_format;
	result.overwrite_mode = CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE;
	result.per_thread_output = false;
	result.write_partition_columns = layout.WritePartitionColumns();
	result.partition_columns = layout.partition_columns;
	result.return_type = CopyFunctionReturnType::WRITTEN_FILE_STATISTICS;

	auto partitioned_paths = table_properties.find("write.object-storage.partitioned-paths");
	if (partitioned_paths != table_properties.end()) {
		result.partitioned_paths =
		    Value(partitioned_paths->second).DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
	}
	if (result.partition_output && result.partitioned_paths) {
		result.partition_path_expression = GetPartitionPathExpression(context, layout);
	}

	auto function_data =
	    copy_fun.function.copy_to_bind(context, bind_input, StringsToIdentifiers(names_to_write), types_to_write);
	result.bind_data = std::move(function_data);

	// Mirrors Binder::BindCopyTo: without any batch size the copy operator flushes every chunk, producing
	// one row group per vector (2048 rows). Table properties override the Iceberg defaults.
	if (batch_size.IsValid()) {
		result.batch_size = batch_size;
	}
	if (batch_size_bytes.IsValid()) {
		result.batch_size_bytes = batch_size_bytes;
	}
	if (!result.batch_size.IsValid() && !result.batch_size_bytes.IsValid() && copy_fun.function.desired_batch_size) {
		result.batch_size = copy_fun.function.desired_batch_size(context, *result.bind_data);
	}

	// A file can never be smaller than a single row group, and rotation to honor
	// write.target-file-size-bytes only happens at row-group boundaries. If the row-group size exceeds the
	// target file size, rotation can never split the output, so cap it to the target file size.
	if (result.batch_size_bytes.IsValid() && result.batch_size_bytes.GetIndex() > result.file_size_bytes) {
		result.batch_size_bytes = result.file_size_bytes;
	}

	// The chunk that reaches the copy operator: written columns followed by any computed partition values.
	const bool needs_projection = NeedsProjection(layout, copy_input);
	for (auto &column : layout.columns) {
		result.names.emplace_back(column.name);
		result.expected_types.push_back(column.type);
		if (needs_projection) {
			result.projection_list.push_back(std::move(column.source));
		}
	}

	return result;
}

} // namespace duckdb
