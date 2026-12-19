#include "common/iceberg_value.hpp"
#include "common/iceberg_decimal.hpp"
#include "common/iceberg_fixed_type.hpp"

#include "duckdb/common/helper.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/bswap.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/geometry.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "utf8proc_wrapper.hpp"

#include <limits>

namespace duckdb {

optional<Value> IcebergValue::TryCastExact(ClientContext &context, const Value &value, const LogicalType &type) {
	if (value.type() == type) {
		return value;
	}
	if (value.IsNull()) {
		return Value(type);
	}
	Vector source(value, count_t(1));
	Vector result(type, 1);
	if (!TryCastExact(context, source, result, 1)) {
		return nullopt;
	}
	return result.GetValue(0);
}

bool IcebergValue::TryCastExact(ClientContext &context, Vector &source, Vector &result, idx_t count) {
	string error;
	if (!VectorOperations::TryCast(context, source, result, count, &error, true)) {
		return false;
	}
	Vector restored(source.GetType(), count);
	return VectorOperations::TryCast(context, result, restored, count, &error, true) &&
	       VectorOperations::NotDistinctFrom(source, restored, nullptr, count, nullptr, nullptr) == count;
}

Value IcebergValue::NormalizePartitionNaN(Value value) {
	if (!value.IsNull() && value.type().IsFloating() && Value::IsNan(value.GetValue<double>())) {
		return value.type().id() == LogicalTypeId::FLOAT ? Value::FLOAT(std::numeric_limits<float>::quiet_NaN())
		                                                 : Value::DOUBLE(std::numeric_limits<double>::quiet_NaN());
	}
	return value;
}

static Value TransformPartitionValueFromBlob(const string_t &blob, const LogicalType &type) {
	auto result = IcebergValue::DeserializeValue(blob, type);
	if (result.HasError()) {
		throw InvalidConfigurationException(result.GetError());
	}
	return result.GetValue();
}

template <class T>
static Value TransformPartitionValueTemplated(const Value &value, const LogicalType &type) {
	T val = value.GetValue<T>();
	string_t blob((const char *)&val, sizeof(T));
	return TransformPartitionValueFromBlob(blob, type);
}

Value IcebergValue::TransformPartitionValue(ClientContext &context, const Value &value, const LogicalType &type) {
	D_ASSERT(!value.type().IsNested());
	// COPY's partition map contains textual values. VARCHAR and BLOB share a physical
	// type, but only BLOB contains bytes that should be decoded as Iceberg values.
	if (value.type().id() == LogicalTypeId::VARCHAR) {
		if (IcebergFixedType::IsFixed(type)) {
			auto blob = value.DefaultCastAs(LogicalType::BLOB);
			return TransformPartitionValueFromBlob(blob.GetValueUnsafe<string_t>(), type);
		}
		return value.CastAs(context, type);
	}
	// DECIMAL and UUID partition values are already decoded. Their internal values
	// have a different byte order from the Iceberg encoding used by the blob path below.
	if (value.type().id() == LogicalTypeId::DECIMAL || value.type().id() == LogicalTypeId::UUID) {
		if (value.type() == type) {
			return value;
		}
		return value.CastAs(context, type);
	}
	switch (value.type().InternalType()) {
	case PhysicalType::BOOL:
		return TransformPartitionValueTemplated<bool>(value, type);
	case PhysicalType::INT8:
		return TransformPartitionValueTemplated<int8_t>(value, type);
	case PhysicalType::INT16:
		return TransformPartitionValueTemplated<int16_t>(value, type);
	case PhysicalType::INT32:
		return TransformPartitionValueTemplated<int32_t>(value, type);
	case PhysicalType::INT64:
		return TransformPartitionValueTemplated<int64_t>(value, type);
	case PhysicalType::INT128:
		return TransformPartitionValueTemplated<hugeint_t>(value, type);
	case PhysicalType::FLOAT:
		return TransformPartitionValueTemplated<float>(value, type);
	case PhysicalType::DOUBLE:
		return TransformPartitionValueTemplated<double>(value, type);
	case PhysicalType::VARCHAR: {
		return TransformPartitionValueFromBlob(value.GetValueUnsafe<string_t>(), type);
	}
	default:
		throw NotImplementedException("TransformPartitionValue: Value: '%s' -> '%s'", value.ToString(),
		                              type.ToString());
	}
}

static DeserializeResult DeserializeError(const string_t &blob, const LogicalType &type) {
	return DeserializeResult(
	    StringUtil::Format("Failed to deserialize blob '%s' of size %d, attempting to produce value of type '%s'",
	                       blob.GetString(), blob.GetSize(), type.ToString()));
}

template <class VALUE_TYPE>
static Value DeserializeDecimalTemplated(const string_t &blob, const LogicalType &type) {
	VALUE_TYPE ret = 0;
	//! The blob has to be smaller or equal to the size of the type
	D_ASSERT(blob.GetSize() <= sizeof(VALUE_TYPE));

	// Convert from big-endian to host byte order
	const uint8_t *src = reinterpret_cast<const uint8_t *>(blob.GetData());
	for (idx_t i = 0; i < blob.GetSize(); i++) {
		ret = (ret << 8) | src[i];
	}

	// Handle sign extension for negative numbers (if high bit is set)
	if (blob.GetSize() > 0 && (src[0] & 0x80)) {
		// Fill remaining bytes with 1s for negative numbers
		idx_t shift_amount = (sizeof(VALUE_TYPE) - blob.GetSize()) * 8;
		if (shift_amount > 0) {
			// Create a mask with 1s in the upper bits that need to be filled
			VALUE_TYPE mask = ((VALUE_TYPE)1 << shift_amount) - 1;
			mask = mask << (blob.GetSize() * 8);
			ret |= mask;
		}
	}

	return Value::DECIMAL(ret, DecimalType::GetWidth(type), DecimalType::GetScale(type));
}

static Value DeserializeHugeintDecimal(const string_t &blob, const LogicalType &type) {
	//! The blob has to be smaller or equal to the size of the type
	D_ASSERT(blob.GetSize() <= sizeof(hugeint_t));

	const uint8_t *src = reinterpret_cast<const uint8_t *>(blob.GetData());
	bool is_negative = blob.GetSize() > 0 && (src[0] & 0x80);

	// use unsigned integers for shifting
	uint64_t upper_val = is_negative ? ~uint64_t(0) : 0;
	uint64_t lower_val = is_negative ? ~uint64_t(0) : 0;

	for (idx_t i = 0; i < blob.GetSize(); i++) {
		upper_val = (upper_val << 8) | (lower_val >> 56);
		lower_val = (lower_val << 8) | src[i];
	}

	hugeint_t ret(static_cast<int64_t>(upper_val), lower_val);
	return Value::DECIMAL(ret, DecimalType::GetWidth(type), DecimalType::GetScale(type));
}

static DeserializeResult DeserializeDecimal(const string_t &blob, const LogicalType &type) {
	D_ASSERT(type.id() == LogicalTypeId::DECIMAL);

	if (!IcebergDecimal::IsSupported(type)) {
		return DeserializeError(blob, type);
	}

	auto physical_type = type.InternalType();
	if (blob.GetSize() == 0 || blob.GetSize() > GetTypeIdSize(physical_type)) {
		return DeserializeError(blob, type);
	}
	switch (physical_type) {
	case PhysicalType::INT16: {
		return DeserializeDecimalTemplated<int16_t>(blob, type);
	}
	case PhysicalType::INT32: {
		return DeserializeDecimalTemplated<int32_t>(blob, type);
	}
	case PhysicalType::INT64: {
		return DeserializeDecimalTemplated<int64_t>(blob, type);
	}
	case PhysicalType::INT128: {
		return DeserializeHugeintDecimal(blob, type);
	}
	default:
		throw InternalException("DeserializeDecimal not implemented for physical type '%s'",
		                        TypeIdToString(physical_type));
	}
}

static DeserializeResult DeserializeUUID(const string_t &blob, const LogicalType &type) {
	D_ASSERT(type.id() == LogicalTypeId::UUID);

	if (blob.GetSize() != sizeof(uhugeint_t)) {
		return DeserializeError(blob, type);
	}

	// Convert from big-endian to host byte order
	auto src = reinterpret_cast<const_data_ptr_t>(blob.GetData());
	uhugeint_t ret;
	ret.upper = BSwap(Load<uint64_t>(src));
	ret.lower = BSwap(Load<uint64_t>(src + sizeof(uint64_t)));
	return Value::UUID(UUID::FromUHugeint(ret));
}

//! FIXME: because of schema evolution, there are rules for inferring the correct type that we need to apply:
//! See https://iceberg.apache.org/spec/#schema-evolution
DeserializeResult IcebergValue::DeserializeValue(const string_t &blob, const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::INTEGER: {
		if (blob.GetSize() != sizeof(int32_t)) {
			return DeserializeError(blob, type);
		}
		int32_t val;
		std::memcpy(&val, blob.GetData(), sizeof(int32_t));
		return Value::INTEGER(val);
	}
	case LogicalTypeId::BIGINT: {
		if (blob.GetSize() == sizeof(int32_t)) {
			//! Schema evolution happened: Infer the type as INTEGER
			return DeserializeValue(blob, LogicalType::INTEGER);
		} else if (blob.GetSize() == sizeof(int64_t)) {
			int64_t val;
			std::memcpy(&val, blob.GetData(), sizeof(int64_t));
			return Value::BIGINT(val);
		} else {
			return DeserializeError(blob, type);
		}
	}
	case LogicalTypeId::DATE: {
		if (blob.GetSize() != sizeof(int32_t)) { // Dates are typically stored as int32 (days since epoch)
			return DeserializeError(blob, type);
		}
		int32_t days_since_epoch;
		std::memcpy(&days_since_epoch, blob.GetData(), sizeof(int32_t));
		// Convert to DuckDB date
		date_t date = Date::EpochDaysToDate(days_since_epoch);
		return Value::DATE(date);
	}
	case LogicalTypeId::TIMESTAMP: {
		if (blob.GetSize() == sizeof(int32_t)) {
			//! Schema evolution happened: Infer the type as DATE
			return DeserializeValue(blob, LogicalType::DATE);
		} else if (blob.GetSize() ==
		           sizeof(int64_t)) { // Timestamps are typically stored as int64 (microseconds since epoch)
			int64_t micros_since_epoch;
			std::memcpy(&micros_since_epoch, blob.GetData(), sizeof(int64_t));
			// Convert to DuckDB timestamp using microseconds
			timestamp_t timestamp = Timestamp::FromEpochMicroSeconds(micros_since_epoch);
			return Value::TIMESTAMP(timestamp);
		} else {
			return DeserializeError(blob, type);
		}
	}
	case LogicalTypeId::TIMESTAMP_TZ: {
		if (blob.GetSize() != sizeof(int64_t)) { // Assuming stored as int64 (microseconds since epoch)
			return DeserializeError(blob, type);
		}
		int64_t micros_since_epoch;
		std::memcpy(&micros_since_epoch, blob.GetData(), sizeof(int64_t));
		// Convert to DuckDB timestamp using microseconds
		timestamp_t timestamp = Timestamp::FromEpochMicroSeconds(micros_since_epoch);
		// Create a TIMESTAMPTZ Value
		return Value::TIMESTAMPTZ(timestamp_tz_t(timestamp));
	}
	case LogicalTypeId::DOUBLE: {
		if (blob.GetSize() == sizeof(float)) {
			//! Schema evolution happened: Infer the type as FLOAT
			return DeserializeValue(blob, LogicalType::FLOAT);
		} else if (blob.GetSize() == sizeof(double)) {
			double val;
			std::memcpy(&val, blob.GetData(), sizeof(double));
			return Value::DOUBLE(val);
		} else {
			return DeserializeError(blob, type);
		}
	}
	case LogicalTypeId::BLOB: {
		if (IcebergFixedType::IsFixed(type) &&
		    blob.GetSize() != NumericCast<idx_t>(IcebergFixedType::GetLength(type))) {
			return DeserializeError(blob, type);
		}
		return Value::BLOB((data_ptr_t)blob.GetData(), blob.GetSize()).WithType(type);
	}
	case LogicalTypeId::VARCHAR: {
		auto data = blob.GetData();
		auto size = blob.GetSize();
		if (Utf8Proc::IsValid(data, size)) {
			return Value(string(data, size));
		}
		return DeserializeError(blob, type);
	}
	case LogicalTypeId::DECIMAL: {
		return DeserializeDecimal(blob, type);
	}
	case LogicalTypeId::BOOLEAN: {
		if (blob.GetSize() != 1) {
			return DeserializeError(blob, type);
		}
		const bool val = blob.GetData()[0] != '\0';
		return Value::BOOLEAN(val);
	}
	case LogicalTypeId::FLOAT: {
		if (blob.GetSize() != sizeof(float)) {
			return DeserializeError(blob, type);
		}
		float val;
		std::memcpy(&val, blob.GetData(), sizeof(float));
		return Value::FLOAT(val);
	}
	case LogicalTypeId::TIME: {
		if (blob.GetSize() != sizeof(int64_t)) {
			return DeserializeError(blob, type);
		}
		//! bound stores microseconds since midnight
		dtime_t val;
		std::memcpy(&val.value, blob.GetData(), sizeof(int64_t));
		return Value::TIME(val);
	}
	case LogicalTypeId::TIMESTAMP_NS:
		if (blob.GetSize() == sizeof(int32_t)) {
			//! Schema evolution happened: Infer the type as DATE
			return DeserializeValue(blob, LogicalType::DATE);
		} else if (blob.GetSize() ==
		           sizeof(int64_t)) { // Timestamps are typically stored as int64 (microseconds since epoch)
			int64_t nanos_since_epoch;
			std::memcpy(&nanos_since_epoch, blob.GetData(), sizeof(int64_t));
			// Convert to DuckDB timestamp using nanoseconds
			timestamp_ns_t timestamp(nanos_since_epoch);
			return Value::TIMESTAMPNS(timestamp);
		} else {
			return DeserializeError(blob, type);
		}
	case LogicalTypeId::TIMESTAMP_TZ_NS: {
		if (blob.GetSize() != sizeof(int64_t)) {
			return DeserializeError(blob, type);
		}
		int64_t nanos_since_epoch;
		std::memcpy(&nanos_since_epoch, blob.GetData(), sizeof(int64_t));
		return Value::TIMESTAMPTZNS(timestamp_tz_ns_t(nanos_since_epoch));
	}
	case LogicalTypeId::UUID:
		return DeserializeUUID(blob, type);
	default:
		break;
	}
	return DeserializeError(blob, type);
}

} // namespace duckdb
