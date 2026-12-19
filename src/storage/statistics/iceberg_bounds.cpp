#include "duckdb/storage/statistics/base_statistics.hpp"
#include "storage/statistics/iceberg_bounds.hpp"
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
#include "common/iceberg_type.hpp"
#include "duckdb/logging/logger.hpp"
#include "iceberg_logging.hpp"
#include "duckdb/storage/statistics/geometry_stats.hpp"

namespace duckdb {

const idx_t IcebergBounds::MAX_STRING_UPPERBOUND_LENGTH;

// Largest length <= max_length that doesn't split a multi-byte UTF-8 character
// (INVALID_INDEX = no truncation), so a truncated bound stays valid UTF-8.
static idx_t TruncateToCodePointBoundary(const string &input, idx_t max_length) {
	if (max_length >= input.size()) {
		return input.size();
	}
	idx_t len = max_length;
	while (len < input.size() && (static_cast<unsigned char>(input[len]) & 0xC0) == 0x80) {
		len--;
	}
	return len;
}

string IcebergBounds::TruncateString(const string &input, idx_t max_length) {
	// A prefix truncated on a code-point boundary is a valid lower bound (<= input).
	return input.substr(0, TruncateToCodePointBoundary(input, max_length));
}

bool IcebergBounds::TruncateAndIncrementString(const string &input, string &result, idx_t max_length) {
	// If the whole value fits within the bound length it is itself a valid
	// (exact) upper bound; nothing to truncate or increment.
	if (input.size() <= max_length) {
		result = input;
		return true;
	}

	// Truncate to a code-point boundary, then round up to a valid upper bound by
	// incrementing the last code point below.
	idx_t len = TruncateToCodePointBoundary(input, max_length);

	// Round the truncated prefix up to a valid upper bound by incrementing the
	// last code point to the next scalar value (skipping the UTF-16 surrogate
	// range). This works on whole code points rather than raw bytes, so it is
	// correct for multi-byte UTF-8 (e.g. full-width or Turkish titles). If the
	// last code point is already the maximum, drop it and carry the increment to
	// the previous one. If every code point is the maximum, no representable
	// upper bound exists and the caller should omit it (it is optional).
	while (len > 0) {
		// find the start of the last code point in input[0, len)
		idx_t last_start = len - 1;
		while (last_start > 0 && (static_cast<unsigned char>(input[last_start]) & 0xC0) == 0x80) {
			last_start--;
		}
		int cp_size;
		int32_t codepoint = Utf8Proc::UTF8ToCodepoint(input.c_str() + last_start, cp_size, input.size()) + 1;
		if (codepoint >= 0xD800 && codepoint <= 0xDFFF) {
			// skip the surrogate range to the next valid scalar value
			codepoint = 0xE000;
		}
		char encoded[4];
		int encoded_size;
		if (Utf8Proc::CodepointToUtf8(codepoint, encoded_size, encoded)) {
			result = input.substr(0, last_start) + string(encoded, static_cast<size_t>(encoded_size));
			return true;
		}
		// the last code point was U+10FFFF and cannot be incremented; drop it and
		// carry the increment to the preceding code point.
		len = last_start;
	}
	return false;
}

std::vector<uint8_t> HexStringToBytes(const std::string &hex) {
	std::vector<uint8_t> bytes;
	D_ASSERT(hex.size() % 2 == 0);
	bytes.reserve(hex.size() / 2);

	for (size_t i = 0; i < hex.size(); i += 2) {
		uint8_t byte = std::stoi(hex.substr(i, 2), nullptr, 16);
		bytes.push_back(byte);
	}
	return bytes;
}

SerializeResult IcebergBounds::SerializeFileBound(Value value, const LogicalType &type, SerializeBound bound,
                                                  const IcebergMetricsConfig &metrics) {
	if (type.IsFloating()) {
		value = value.DefaultCastAs(type);
		if (value.GetValue<double>() == 0) {
			value = Value::DOUBLE(bound == SerializeBound::LOWER_BOUND ? -0.0 : 0.0);
		}
	}
	return SerializeValue(std::move(value), type, bound, metrics);
}

SerializeResult IcebergBounds::SerializeValue(Value input_value, const LogicalType &column_type,
                                              SerializeBound bound_type, const IcebergMetricsConfig &metrics_config) {
	switch (column_type.id()) {
	case LogicalTypeId::INTEGER: {
		int32_t val = input_value.GetValue<int32_t>();
		auto serialized_const_data_ptr = const_data_ptr_cast<int32_t>(&val);
		// create blob value of int32
		auto serialized_val = Value::BLOB(serialized_const_data_ptr, sizeof(int32_t));
		auto ret = SerializeResult(column_type, serialized_val);
		return ret;
	}
	case LogicalTypeId::BIGINT: {
		int64_t val = input_value.GetValue<int64_t>();
		auto serialized_const_data_ptr = const_data_ptr_cast<int64_t>(&val);
		// create blob value of int32
		auto serialized_val = Value::BLOB(serialized_const_data_ptr, sizeof(int64_t));
		auto ret = SerializeResult(column_type, serialized_val);
		return ret;
	}
	case LogicalTypeId::VARCHAR: {
		auto input = input_value.GetValue<string>();
		string val;
		if (bound_type == SerializeBound::UPPER_BOUND) {
			// an upper bound must be truncated and rounded up to stay >= every value
			if (!TruncateAndIncrementString(input, val, metrics_config.truncate_length)) {
				// No representable upper bound could be produced; omit it (optional per spec).
				return SerializeResult();
			}
		} else {
			// a truncated prefix is already a valid lower bound (<= every value)
			val = TruncateString(input, metrics_config.truncate_length);
		}
		auto serialized_val = Value::BLOB(reinterpret_cast<const_data_ptr_t>(val.data()), val.size());
		return SerializeResult(column_type, serialized_val);
	}
	case LogicalTypeId::FLOAT: {
		float val = input_value.GetValue<float>();
		auto serialized_const_data_ptr = const_data_ptr_cast<float>(&val);
		// create blob value of int32
		auto serialized_val = Value::BLOB(serialized_const_data_ptr, sizeof(float));
		auto ret = SerializeResult(column_type, serialized_val);
		return ret;
	}
	case LogicalTypeId::DOUBLE: {
		double val = input_value.GetValue<double>();
		auto serialized_const_data_ptr = const_data_ptr_cast<double>(&val);
		// create blob value of int32
		auto serialized_val = Value::BLOB(serialized_const_data_ptr, sizeof(double));
		auto ret = SerializeResult(column_type, serialized_val);
		return ret;
	}
	case LogicalTypeId::DATE: {
		date_t val = input_value.GetValue<date_t>();
		if (val == date_t::infinity() || val == date_t::ninfinity()) {
			throw ConversionException("Cannot write infinity/-infinity for date type");
		}
		int32_t epoch_days = Date::EpochDays(val);
		auto serialized_const_data_ptr = const_data_ptr_cast<int32_t>(&epoch_days);
		// create blob value of int32
		auto serialized_val = Value::BLOB(serialized_const_data_ptr, sizeof(int32_t));
		auto ret = SerializeResult(column_type, serialized_val);
		return ret;
	}
	case LogicalTypeId::TIMESTAMP: {
		timestamp_t val = input_value.GetValue<timestamp_t>();
		if (val == timestamp_t::infinity() || val == timestamp_t::ninfinity()) {
			throw ConversionException("Cannot write infinity/-infinity for timestamp type");
		}
		int64_t micros_since_epoch = val.value;
		auto serialized_const_data_ptr = const_data_ptr_cast<int64_t>(&micros_since_epoch);
		// create blob value of int32
		auto serialized_val = Value::BLOB(serialized_const_data_ptr, sizeof(int64_t));
		auto ret = SerializeResult(column_type, serialized_val);
		return ret;
	}
	case LogicalTypeId::TIMESTAMP_TZ: {
		timestamp_tz_t val = input_value.GetValue<timestamp_tz_t>();
		if (val == timestamp_tz_t::infinity() || val == timestamp_tz_t::ninfinity()) {
			throw ConversionException("Cannot write infinity/-infinity for date type");
		}
		// Get the timestamp component (microseconds since epoch in UTC)
		int64_t micros_since_epoch = val.value;
		auto serialized_const_data_ptr = const_data_ptr_cast<int64_t>(&micros_since_epoch);
		// create blob value of int32
		auto serialized_val = Value::BLOB(serialized_const_data_ptr, sizeof(int64_t));
		auto ret = SerializeResult(column_type, serialized_val);
		return ret;
	}
	case LogicalTypeId::TIMESTAMP_NS: {
		timestamp_ns_t val = input_value.GetValue<timestamp_ns_t>();
		if (!Value::IsFinite(val)) {
			throw ConversionException("Cannot write infinity/-infinity for timestamp_ns type");
		}
		int64_t nanos_since_epoch = val.value;
		auto serialized_const_data_ptr = const_data_ptr_cast<int64_t>(&nanos_since_epoch);
		auto serialized_val = Value::BLOB(serialized_const_data_ptr, sizeof(int64_t));
		return SerializeResult(column_type, serialized_val);
	}
	case LogicalTypeId::TIMESTAMP_TZ_NS: {
		timestamp_tz_ns_t val = input_value.GetValue<timestamp_tz_ns_t>();
		if (!Value::IsFinite(val)) {
			throw ConversionException("Cannot write infinity/-infinity for timestamptz_ns type");
		}
		int64_t nanos_since_epoch = val.value;
		auto serialized_const_data_ptr = const_data_ptr_cast<int64_t>(&nanos_since_epoch);
		auto serialized_val = Value::BLOB(serialized_const_data_ptr, sizeof(int64_t));
		return SerializeResult(column_type, serialized_val);
	}
	case LogicalTypeId::TIME: {
		//! Microseconds from midnight in an 8-byte little-endian long
		int64_t micros_from_midnight = input_value.GetValue<dtime_t>().value;
		auto serialized_val = Value::BLOB(const_data_ptr_cast<int64_t>(&micros_from_midnight), sizeof(int64_t));
		return SerializeResult(column_type, serialized_val);
	}
	case LogicalTypeId::DECIMAL: {
		// the unscaled value is serialized through a HUGEINT below
		IcebergDecimal::Verify(column_type);
		auto decimal_as_string = input_value.GetValue<string>();
		auto dec_pos = decimal_as_string.find(".");
		// remove the decimal point if found (when scale is 0 there is no decimal point)
		if (dec_pos != string::npos) {
			decimal_as_string.erase(dec_pos, 1);
		}
		auto unscaled = Value(decimal_as_string).DefaultCastAs(LogicalType::HUGEINT);
		auto unscaled_hugeint = unscaled.GetValue<hugeint_t>();
		vector<uint8_t> big_endian_bytes;
		bool needs_positive_padding = false;
		bool needs_negative_padding = false;
		auto huge_int_bytes = sizeof(hugeint_t);
		bool first_val = false;
		bool is_negative = unscaled_hugeint < 0;
		for (int i = 0; i < huge_int_bytes; i++) {
			uint8_t get_8 =
			    static_cast<uint8_t>(static_cast<uhugeint_t>(unscaled_hugeint >> ((huge_int_bytes - i - 1) * 8)));
			if (is_negative && (get_8 == 0xFF) && !first_val) {
				// number is negative, these are sign-extending bytes that are not important
				continue;
			}
			if (!is_negative && (get_8 == 0x00) && !first_val) {
				// number is positive and these sign-extending bytes that are not important
				continue;
			}
			if (!first_val) {
				// check if we need padding
				if (is_negative && ((get_8 & 0x80) != 0x80)) {
					// negative padding is needed. the number is negative
					// but the most significant byte is not 1
					needs_negative_padding = true;
				} else if (!is_negative && ((get_8 & 0x80) == 0x80)) {
					// yes padding needed, number is positive but most significant byte is 1,
					// sign extend with one byte of 0x00
					needs_positive_padding = true;
				}
				first_val = true;
			}
			big_endian_bytes.push_back(get_8);
		}
		if (!first_val) {
			// value is 0 or -1
			big_endian_bytes.push_back(is_negative ? (uint8_t)0xFF : (uint8_t)0x00);
		} else {
			// insert padding at the beginning so big endian encoding is unambiguous
			if (needs_negative_padding) {
				big_endian_bytes.insert(big_endian_bytes.begin(), 0xFF);
			}
			if (needs_positive_padding) {
				big_endian_bytes.insert(big_endian_bytes.begin(), 0x00);
			}
		}

		// use big_endian_bytes directly as it is already in big endian order
		auto ret_val = Value::BLOB(const_data_ptr_cast<uint8_t>(big_endian_bytes.data()), big_endian_bytes.size());
		auto ret = SerializeResult(column_type, ret_val);
		return ret;
	}
	case LogicalTypeId::BLOB: {
		// do not double serialize blob values.
		if (input_value.type() != LogicalType::VARCHAR) {
			return SerializeResult(column_type, input_value.WithType(LogicalType::BLOB));
		}
		// get const data ptr for the string value
		auto val = input_value.GetValue<string>();
		auto bytes = HexStringToBytes(val);
		auto serialized_const_data_ptr = const_data_ptr_cast<uint8_t>(bytes.data());
		// create blob value of int32
		auto ret_val = Value::BLOB(serialized_const_data_ptr, bytes.size());
		auto ret = SerializeResult(column_type, ret_val);
		return ret;
	}
	case LogicalTypeId::BOOLEAN: {
		//! Iceberg serializes boolean bounds as a single byte: 0x00 = false, 0x01 = true.
		//! The value arrives as a string ("0"/"1" from parquet RETURN_STATS column stats —
		//! proper since duckdb#20222 — or "true"/"false" from the partition-value VARCHAR
		//! cast in the manifest-list writer); the BOOLEAN cast accepts both forms.
		const uint8_t val = input_value.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>() ? 1 : 0;
		auto serialized_val = Value::BLOB(const_data_ptr_cast(&val), sizeof(uint8_t));
		auto ret = SerializeResult(column_type, serialized_val);
		return ret;
	}
		// GEOMETRY, GEOGRAPHY and VARIANT bounds are not produced via this string-Value path;
		// they require multi-double / variant-binary encodings built inline at the
		// stats-collection site (see IcebergCopyResultState::AddFiles).
	case LogicalTypeId::GEOMETRY:
	case LogicalTypeId::GEOGRAPHY:
	case LogicalTypeId::VARIANT:
	default:
		break;
	}
	// return no serialized value, also no error.
	return SerializeResult();
}

static shared_ptr<BaseStatistics> BuildGeometryStats(const Value &lower_bound, const Value &upper_bound,
                                                     const LogicalType &type) {
	if (lower_bound.IsNull() || upper_bound.IsNull()) {
		return nullptr;
	}
	auto lower_blob = lower_bound.GetValueUnsafe<string_t>();
	auto upper_blob = upper_bound.GetValueUnsafe<string_t>();
	const auto lower_coordinate_card = lower_blob.GetSize() / sizeof(double);
	const auto upper_coordinate_card = upper_blob.GetSize() / sizeof(double);
	if (lower_coordinate_card < 2 || upper_coordinate_card < 2) {
		return nullptr;
	}
	const auto *lo = reinterpret_cast<const double *>(lower_blob.GetData());
	const auto *hi = reinterpret_cast<const double *>(upper_blob.GetData());

	auto stats = make_shared_ptr<BaseStatistics>(GeometryStats::CreateUnknown(type));
	auto &extent = GeometryStats::GetExtent(*stats);
	extent.x_min = lo[0];
	extent.y_min = lo[1];
	extent.x_max = hi[0];
	extent.y_max = hi[1];
	if (lower_coordinate_card >= 3 && upper_coordinate_card >= 3) {
		extent.z_min = lo[2];
		extent.z_max = hi[2];
	}
	if (lower_coordinate_card >= 4 && upper_coordinate_card >= 4) {
		extent.m_min = lo[3];
		extent.m_max = hi[3];
	}
	return stats;
}

static DeserializeResult DecodeBound(const string_t &blob, const LogicalType &type, SerializeBound bound) {
	if (type.id() == LogicalTypeId::BLOB) {
		return Value::BLOB(const_data_ptr_cast(blob.GetData()), blob.GetSize()).WithType(type);
	}
	auto decoded = IcebergValue::DeserializeValue(blob, type);
	if (!decoded.HasError() || type.id() != LogicalTypeId::VARCHAR) {
		return decoded;
	}
	auto data = blob.GetData();
	auto size = blob.GetSize();
	// Previous versions of DuckDB-Iceberg truncated string metrics to N bytes,
	// which could split a multi-byte character and produce invalid UTF-8.
	// Repair the bound from its longest valid UTF-8 prefix.
	idx_t len = size;
	while (len > 0 && !Utf8Proc::IsValid(data, len)) {
		len--;
	}
	if (len == 0) {
		return decoded;
	}
	if (bound == SerializeBound::LOWER_BOUND) {
		return Value(string(data, len));
	}
	// The stored bytes continue past the prefix, so the prefix itself is too small.
	string rounded;
	if (!IcebergBounds::TruncateAndIncrementString(string(data, size), rounded, len)) {
		return decoded;
	}
	return Value(std::move(rounded));
}

IcebergDecodedBounds IcebergBounds::DeserializeBounds(ClientContext &context, const Value &lower_bound,
                                                      const Value &upper_bound, const string &name,
                                                      const LogicalType &type) {
	IcebergDecodedBounds result;
	if (IcebergTypeHelper::IsSpatial(type)) {
		result.geometry_stats = BuildGeometryStats(lower_bound, upper_bound, type);
		return result;
	}

	if (!lower_bound.IsNull()) {
		D_ASSERT(lower_bound.type().id() == LogicalTypeId::BLOB);
		auto deserialized = DecodeBound(lower_bound.GetValueUnsafe<string_t>(), type, SerializeBound::LOWER_BOUND);
		if (deserialized.HasError()) {
			// Bounds are optional, so omit one that cannot be deserialized rather than failing the scan.
			DUCKDB_LOG(context, IcebergLogType, "Omitting invalid lower bound for column '%s' of type %s", name,
			           type.ToString());
		} else {
			result.lower_bound = deserialized.GetValue();
		}
	}
	if (!upper_bound.IsNull()) {
		D_ASSERT(upper_bound.type().id() == LogicalTypeId::BLOB);
		auto deserialized = DecodeBound(upper_bound.GetValueUnsafe<string_t>(), type, SerializeBound::UPPER_BOUND);
		if (deserialized.HasError()) {
			// Bounds are optional, so omit one that cannot be deserialized rather than failing the scan.
			DUCKDB_LOG(context, IcebergLogType, "Omitting invalid upper bound for column '%s' of type %s", name,
			           type.ToString());
		} else {
			result.upper_bound = deserialized.GetValue();
		}
	}
	return result;
}

} // namespace duckdb
