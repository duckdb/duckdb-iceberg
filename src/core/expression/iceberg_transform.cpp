#include "core/expression/iceberg_transform.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"

#include "utf8proc_wrapper.hpp"
#include "common/iceberg_type.hpp"
#include "common/iceberg_fixed_type.hpp"
#include "common/iceberg_hash.hpp"
#include "core/metadata/schema/iceberg_table_schema.hpp"
#include "core/metadata/schema/iceberg_column_definition.hpp"

namespace duckdb {

IcebergTransform::IcebergTransform() : raw_transform() {
	type = IcebergTransformType::INVALID;
}

bool IcebergTransform::TransformFunctionSupported(const string &transform_name) {
	if (transform_name == "day" || transform_name == "month" || transform_name == "year" || transform_name == "hour" ||
	    transform_name == "truncate" || transform_name == "bucket") {
		return true;
	}
	return false;
}

static int32_t ParseTransformParameter(const string &transform, const string &name) {
	const auto prefix = name + "[";
	if (!StringUtil::StartsWith(transform, prefix) || transform.size() <= prefix.size() + 1 ||
	    transform.back() != ']') {
		throw InvalidConfigurationException("Invalid Iceberg transform: %s", transform);
	}
	auto digits = transform.substr(prefix.size(), transform.size() - prefix.size() - 1);
	int32_t value;
	if (!TryCast::Operation<string_t, int32_t>(string_t(digits), value, true) || value <= 0) {
		throw InvalidConfigurationException("Invalid Iceberg transform: %s (expected a positive 32-bit integer)",
		                                    transform);
	}
	return value;
}

IcebergTransform::IcebergTransform(const string &transform) : raw_transform(transform) {
	if (transform == "identity") {
		type = IcebergTransformType::IDENTITY;
	} else if (StringUtil::StartsWith(transform, "bucket")) {
		type = IcebergTransformType::BUCKET;
		modulo = ParseTransformParameter(transform, "bucket");
	} else if (StringUtil::StartsWith(transform, "truncate")) {
		type = IcebergTransformType::TRUNCATE;
		width = ParseTransformParameter(transform, "truncate");
	} else if (transform == "year") {
		type = IcebergTransformType::YEAR;
	} else if (transform == "month") {
		type = IcebergTransformType::MONTH;
	} else if (transform == "day") {
		type = IcebergTransformType::DAY;
	} else if (transform == "hour") {
		type = IcebergTransformType::HOUR;
	} else if (transform == "void") {
		type = IcebergTransformType::VOID_TRANSFORM;
	} else {
		throw NotImplementedException("Unrecognized transform ('%s')", transform);
	}
}

//! The source types each transform accepts, as listed in the spec's partition transforms table
bool IcebergTransform::CanTransform(const LogicalType &source) const {
	switch (type) {
	case IcebergTransformType::IDENTITY:
		return !source.IsNested() && !IcebergTypeHelper::IsSpatial(source);
	case IcebergTransformType::BUCKET:
		switch (source.id()) {
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
		case LogicalTypeId::DECIMAL:
		case LogicalTypeId::DATE:
		case LogicalTypeId::TIME:
		case LogicalTypeId::TIMESTAMP:
		case LogicalTypeId::TIMESTAMP_TZ:
		case LogicalTypeId::TIMESTAMP_NS:
		case LogicalTypeId::TIMESTAMP_TZ_NS:
		case LogicalTypeId::VARCHAR:
		case LogicalTypeId::UUID:
		case LogicalTypeId::BLOB:
			return true;
		default:
			return false;
		}
	case IcebergTransformType::TRUNCATE:
		switch (source.id()) {
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
		case LogicalTypeId::DECIMAL:
		case LogicalTypeId::VARCHAR:
			return true;
		case LogicalTypeId::BLOB:
			// binary only
			return !IcebergFixedType::IsFixed(source);
		default:
			return false;
		}
	case IcebergTransformType::YEAR:
	case IcebergTransformType::MONTH:
	case IcebergTransformType::DAY:
		switch (source.id()) {
		case LogicalTypeId::DATE:
		case LogicalTypeId::TIMESTAMP:
		case LogicalTypeId::TIMESTAMP_TZ:
		case LogicalTypeId::TIMESTAMP_NS:
		case LogicalTypeId::TIMESTAMP_TZ_NS:
			return true;
		default:
			return false;
		}
	case IcebergTransformType::HOUR:
		switch (source.id()) {
		case LogicalTypeId::TIMESTAMP:
		case LogicalTypeId::TIMESTAMP_TZ:
		case LogicalTypeId::TIMESTAMP_NS:
		case LogicalTypeId::TIMESTAMP_TZ_NS:
			return true;
		default:
			return false;
		}
	case IcebergTransformType::VOID_TRANSFORM:
		return true;
	default:
		return false;
	}
}

LogicalType IcebergTransform::GetBoundsType(const LogicalType &input) const {
	switch (type) {
	case IcebergTransformType::IDENTITY: {
		//! Appendix A: Avro Data Type Mappings
		//! The avro reader return will return the correct identity types now
		return input;
	}
	case IcebergTransformType::BUCKET:
		return LogicalType::INTEGER;
	case IcebergTransformType::TRUNCATE:
		return input;
	case IcebergTransformType::DAY:
	case IcebergTransformType::YEAR:
	case IcebergTransformType::MONTH:
	case IcebergTransformType::HOUR:
		return LogicalType::INTEGER;
	case IcebergTransformType::VOID_TRANSFORM:
		return input;
	default:
		throw InvalidConfigurationException("Can't produce a result type for transform %s and input type %s",
		                                    raw_transform, input.ToString());
	}
}

LogicalType IcebergTransform::GetResultType(const LogicalType &input) const {
	//! The day transform produces a date
	if (type == IcebergTransformType::DAY) {
		return LogicalType::DATE;
	}
	return GetBoundsType(input);
}

LogicalType IcebergTransform::GetSerializedType(const LogicalType &input) const {
	switch (type) {
	case IcebergTransformType::IDENTITY:
		return input;
	case IcebergTransformType::TRUNCATE:
		return input;
	case IcebergTransformType::BUCKET:
	case IcebergTransformType::YEAR:
	case IcebergTransformType::MONTH:
	case IcebergTransformType::HOUR:
	case IcebergTransformType::DAY:
		return LogicalType::INTEGER;
	case IcebergTransformType::VOID_TRANSFORM:
		return input;
	default:
		throw InvalidConfigurationException("Can't produce a result type for transform %s and input type %s",
		                                    raw_transform, input.ToString());
	}
}

Value IcebergTransform::ApplyTransform(const Value &value) const {
	if (value.IsNull()) {
		return Value(GetSerializedType(value.type()));
	}

	switch (type) {
	case IcebergTransformType::IDENTITY:
		return IdentityTransform::ApplyTransform(value, *this);
	case IcebergTransformType::BUCKET:
		return BucketTransform::ApplyTransform(value, *this);
	case IcebergTransformType::TRUNCATE:
		return TruncateTransform::ApplyTransform(value, *this);
	case IcebergTransformType::YEAR:
		return YearTransform::ApplyTransform(value, *this);
	case IcebergTransformType::MONTH:
		return MonthTransform::ApplyTransform(value, *this);
	case IcebergTransformType::DAY:
		return DayTransform::ApplyTransform(value, *this);
	case IcebergTransformType::HOUR:
		return HourTransform::ApplyTransform(value, *this);
	case IcebergTransformType::VOID_TRANSFORM:
		return Value(GetSerializedType(value.type()));
	default:
		throw InvalidConfigurationException("Transform '%s' not implemented", RawType());
	}
}

string IcebergTransform::PartitionValueToString(const Value &partition_value) const {
	if (partition_value.IsNull()) {
		return "NULL";
	}
	switch (type) {
	case IcebergTransformType::DAY: {
		date_t d;
		d.days = partition_value.GetValue<int32_t>();
		return Date::ToString(d);
	}
	case IcebergTransformType::MONTH: {
		int32_t m = partition_value.GetValue<int32_t>();
		// Floor-divide to correctly handle months before 1970
		int32_t year = Date::EPOCH_YEAR + (m >= 0 ? m : m - 11) / 12;
		int32_t month = ((m % 12) + 12) % 12 + 1;
		return StringUtil::Format("%04d-%02d", year, month);
	}
	case IcebergTransformType::YEAR: {
		return std::to_string(Date::EPOCH_YEAR + partition_value.GetValue<int32_t>());
	}
	case IcebergTransformType::HOUR: {
		int64_t hours = partition_value.GetValue<int32_t>();
		timestamp_t ts(hours * Interval::MICROS_PER_HOUR);
		return Timestamp::ToString(ts);
	}
	default:
		return partition_value.ToString();
	}
}

void IcebergTransform::SetBucketOrTruncateValue(idx_t value) {
	switch (type) {
	case IcebergTransformType::BUCKET:
		modulo = value;
		return;
	case IcebergTransformType::TRUNCATE:
		width = value;
		return;
	default:
		throw InvalidInputException("Cannot set bucket or modulo value for transform '%s'", raw_transform);
	}
}

Value BucketTransform::ApplyTransform(const Value &constant, const IcebergTransform &transform) {
	return IcebergHash::BucketValue(constant, static_cast<int32_t>(transform.GetBucketModulo()));
}

Value TruncateTransform::ApplyTransform(const Value &constant, const IcebergTransform &transform) {
	if (constant.IsNull()) {
		// Iceberg spec: "All transforms must return null for a null input value"
		return Value(constant.type());
	}
	return IcebergHash::TruncateValue(constant, transform.GetTruncateWidth());
}
} // namespace duckdb
