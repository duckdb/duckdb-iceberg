#pragma once

#include "common/iceberg_math.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/types/timestamp.hpp"

namespace duckdb {

class IcebergTableSchema;
struct IcebergColumnDefinition;

enum class IcebergTransformType : uint8_t {
	IDENTITY,
	BUCKET,
	TRUNCATE,
	YEAR,
	MONTH,
	DAY,
	HOUR,
	VOID_TRANSFORM,
	INVALID
};

struct IcebergTransform {
public:
	IcebergTransform();
	IcebergTransform(const string &transform);

public:
	operator IcebergTransformType() const {
		return Type();
	}

public:
	//! Singleton iceberg transform, used as stand-in when there is no partition field
	static const IcebergTransform &Identity() {
		static auto identity = IcebergTransform("identity");
		return identity;
	}
	idx_t GetBucketModulo() const {
		D_ASSERT(type == IcebergTransformType::BUCKET);
		return modulo;
	}
	idx_t GetTruncateWidth() const {
		D_ASSERT(type == IcebergTransformType::TRUNCATE);
		return width;
	}
	IcebergTransformType Type() const {
		D_ASSERT(type != IcebergTransformType::INVALID);
		return type;
	}
	const string &RawType() const {
		return raw_transform;
	}

	static bool TransformFunctionSupported(const string &transform_name);
	bool CanTransform(const LogicalType &source) const;
	LogicalType GetSerializedType(const LogicalType &input) const;
	LogicalType GetBoundsType(const LogicalType &input) const;
	LogicalType GetResultType(const LogicalType &input) const;
	Value ApplyTransform(const Value &value) const;
	string PartitionValueToString(const Value &partition_value) const;
	void SetBucketOrTruncateValue(idx_t value);

private:
	//! Preserve the input for debugging
	string raw_transform;
	IcebergTransformType type;
	idx_t modulo;
	idx_t width;
};

struct IdentityTransform {
	static Value ApplyTransform(const Value &constant, const IcebergTransform &transform) {
		return constant;
	}
};

struct TruncateTransform {
	static Value ApplyTransform(const Value &constant, const IcebergTransform &transform);
};

struct YearTransform {
	static Value ApplyTransform(const Value &constant, const IcebergTransform &transform) {
		switch (constant.type().id()) {
		case LogicalTypeId::TIMESTAMP: {
			auto val = constant.GetValue<timestamp_t>();
			auto components = Timestamp::GetComponents(val);
			return Value::INTEGER(components.year - Date::EPOCH_YEAR);
		}
		case LogicalTypeId::TIMESTAMP_TZ: {
			timestamp_t val(constant.GetValue<timestamp_tz_t>());
			auto components = Timestamp::GetComponents(val);
			return Value::INTEGER(components.year - Date::EPOCH_YEAR);
		}
		case LogicalTypeId::TIMESTAMP_NS: {
			auto val = constant.GetValue<timestamp_ns_t>();
			auto micros = IcebergNanosToMicrosFloor(val.value);
			auto components = Timestamp::GetComponents(timestamp_t(micros));
			return Value::INTEGER(components.year - Date::EPOCH_YEAR);
		}
		case LogicalTypeId::TIMESTAMP_TZ_NS: {
			auto val = constant.GetValue<timestamp_tz_ns_t>();
			auto micros = IcebergNanosToMicrosFloor(val.value);
			auto components = Timestamp::GetComponents(timestamp_t(micros));
			return Value::INTEGER(components.year - Date::EPOCH_YEAR);
		}
		case LogicalTypeId::DATE: {
			int32_t year;
			int32_t month;
			int32_t day;
			Date::Convert(constant.GetValue<date_t>(), year, month, day);
			return Value::INTEGER(year - Date::EPOCH_YEAR);
		}
		default:
			throw NotImplementedException("'year' transform for type %s", constant.type().ToString());
		}
		return constant;
	}
};

struct MonthTransform {
	static Value ApplyTransform(const Value &constant, const IcebergTransform &transform) {
		switch (constant.type().id()) {
		case LogicalTypeId::TIMESTAMP: {
			auto val = constant.GetValue<timestamp_t>();
			auto components = Timestamp::GetComponents(val);
			return Value::INTEGER((components.year - Date::EPOCH_YEAR) * 12 + (components.month - 1));
		}
		case LogicalTypeId::TIMESTAMP_TZ: {
			timestamp_t val(constant.GetValue<timestamp_tz_t>());
			auto components = Timestamp::GetComponents(val);
			return Value::INTEGER((components.year - Date::EPOCH_YEAR) * 12 + (components.month - 1));
		}
		case LogicalTypeId::TIMESTAMP_NS: {
			auto val = constant.GetValue<timestamp_ns_t>();
			auto micros = IcebergNanosToMicrosFloor(val.value);
			auto components = Timestamp::GetComponents(timestamp_t(micros));
			return Value::INTEGER((components.year - Date::EPOCH_YEAR) * 12 + (components.month - 1));
		}
		case LogicalTypeId::TIMESTAMP_TZ_NS: {
			auto val = constant.GetValue<timestamp_tz_ns_t>();
			auto micros = IcebergNanosToMicrosFloor(val.value);
			auto components = Timestamp::GetComponents(timestamp_t(micros));
			return Value::INTEGER((components.year - Date::EPOCH_YEAR) * 12 + (components.month - 1));
		}
		case LogicalTypeId::DATE: {
			int32_t year, month, day;
			Date::Convert(constant.GetValue<date_t>(), year, month, day);
			return Value::INTEGER((year - Date::EPOCH_YEAR) * 12 + (month - 1));
		}
		default:
			throw NotImplementedException("'month' transform for type %s", constant.type().ToString());
		}
		return constant;
	}
};

struct DayTransform {
	static Value ApplyTransform(const Value &constant, const IcebergTransform &transform) {
		switch (constant.type().id()) {
		case LogicalTypeId::TIMESTAMP: {
			auto val = constant.GetValue<timestamp_t>();
			return Value::INTEGER(static_cast<int32_t>(IcebergFloorDiv(val.value, Interval::MICROS_PER_DAY)));
		}
		case LogicalTypeId::TIMESTAMP_TZ: {
			auto val = constant.GetValue<timestamp_tz_t>();
			return Value::INTEGER(static_cast<int32_t>(IcebergFloorDiv(val.value, Interval::MICROS_PER_DAY)));
		}
		case LogicalTypeId::TIMESTAMP_NS: {
			auto val = constant.GetValue<timestamp_ns_t>();
			return Value::INTEGER(static_cast<int32_t>(IcebergFloorDiv(val.value, Interval::NANOS_PER_DAY)));
		}
		case LogicalTypeId::TIMESTAMP_TZ_NS: {
			auto val = constant.GetValue<timestamp_tz_ns_t>();
			return Value::INTEGER(static_cast<int32_t>(IcebergFloorDiv(val.value, Interval::NANOS_PER_DAY)));
		}
		case LogicalTypeId::DATE: {
			auto val = constant.GetValue<date_t>();
			return Value::INTEGER(val.days);
		}
		default:
			throw NotImplementedException("'day' transform for type %s", constant.type().ToString());
		}
		return constant;
	}
};

struct HourTransform {
	static Value ApplyTransform(const Value &constant, const IcebergTransform &transform) {
		switch (constant.type().id()) {
		case LogicalTypeId::TIMESTAMP: {
			auto val = constant.GetValue<timestamp_t>();
			return Value::INTEGER(static_cast<int32_t>(
			    // Negative timestamps (time before epoch) must round towards negative infinity, but C++ `/`
			    // truncates toward zero, so we use floor division here to ensure the correct behavior.
			    IcebergFloorDiv(val.value, Interval::MICROS_PER_HOUR)));
		}
		case LogicalTypeId::TIMESTAMP_TZ: {
			auto val = constant.GetValue<timestamp_tz_t>();
			return Value::INTEGER(static_cast<int32_t>(IcebergFloorDiv(val.value, Interval::MICROS_PER_HOUR)));
		}
		case LogicalTypeId::TIMESTAMP_NS: {
			auto val = constant.GetValue<timestamp_ns_t>();
			return Value::INTEGER(static_cast<int32_t>(IcebergFloorDiv(val.value, Interval::NANOS_PER_HOUR)));
		}
		case LogicalTypeId::TIMESTAMP_TZ_NS: {
			auto val = constant.GetValue<timestamp_tz_ns_t>();
			return Value::INTEGER(static_cast<int32_t>(IcebergFloorDiv(val.value, Interval::NANOS_PER_HOUR)));
		}
		default:
			throw NotImplementedException("'hour' transform for type %s", constant.type().ToString());
		}
		return constant;
	}
};

struct BucketTransform {
	static Value ApplyTransform(const Value &constant, const IcebergTransform &transform);
};

} // namespace duckdb
