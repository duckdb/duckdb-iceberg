
#include "rest_catalog/objects/field_statistics.hpp"

#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "rest_catalog/objects/json_utils.hpp"
#include "rest_catalog/objects/list.hpp"

namespace duckdb {
namespace rest_api_objects {

FieldStatistics::FieldStatistics() {
}

FieldStatistics FieldStatistics::FromJSON(JSONValue obj) {
	FieldStatistics res;
	auto error = res.TryFromJSON(obj);
	if (!error.empty()) {
		throw InvalidInputException(error);
	}
	return res;
}

FieldStatistics FieldStatistics::Copy() const {
	FieldStatistics res;
	if (total_bytes.has_value()) {
		res.total_bytes.emplace();
		(*res.total_bytes) = (*total_bytes);
	}
	return res;
}

string FieldStatistics::TryFromJSON(JSONValue obj) {
	string error;
	auto total_bytes_val = obj.GetMember("total-bytes");
	if (total_bytes_val.IsValid()) {
		int64_t total_bytes_tmp;
		if (json_utils::IsInteger(total_bytes_val)) {
			total_bytes_tmp = json_utils::GetSignedInteger(total_bytes_val);
		} else if (json_utils::IsUnsignedInteger(total_bytes_val)) {
			total_bytes_tmp = json_utils::GetUnsignedInteger(total_bytes_val);
		} else {
			return StringUtil::Format(
			    "FieldStatistics property 'total_bytes_tmp' is not of type 'integer', found %s instead",
			    json_utils::GetTypeDescription(total_bytes_val).c_str());
		}
		total_bytes = std::move(total_bytes_tmp);
	}
	return "";
}

void FieldStatistics::PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const {
	// Serialize: total-bytes
	if (total_bytes.has_value()) {
		auto &total_bytes_value = *total_bytes;
		auto total_bytes_json = writer.CreateSignedInteger(total_bytes_value);
		obj.Add("total-bytes", total_bytes_json);
	}
}

JSONMutableValue FieldStatistics::ToJSON(JSONWriter &writer) const {
	auto obj = writer.CreateObject();
	PopulateJSON(writer, obj);
	return obj;
}

} // namespace rest_api_objects
} // namespace duckdb
