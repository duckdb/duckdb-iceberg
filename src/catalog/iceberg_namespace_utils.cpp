#include "catalog/iceberg_namespace_utils.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

vector<string> IcebergNamespaceUtils::ParseSchemaName(const string &namespace_name) {
	idx_t start = 0;
	idx_t end = namespace_name.find(".", start);
	vector<string> ret;
	while (end != std::string::npos) {
		auto nested_identifier = namespace_name.substr(start, end - start);
		ret.push_back(nested_identifier);
		start = end + 1;
		end = namespace_name.find(".", start);
	}
	auto last_identifier = namespace_name.substr(start, end - start);
	ret.push_back(last_identifier);
	return ret;
}

void IcebergNamespaceUtils::ValidateNamespaceLevels(const vector<string> &namespace_items, const string &separator) {
	if (separator.empty()) {
		throw InvalidConfigurationException("'namespace_separator' cannot be empty");
	}
	for (const auto &level : namespace_items) {
		if (level.empty()) {
			throw InvalidInputException("Namespace level cannot be empty");
		}
		if (level.find(separator) != string::npos) {
			throw InvalidInputException(
			    "Namespace level '%s' cannot contain the configured NAMESPACE_SEPARATOR '%s'. Choose a different "
			    "namespace name or configure a different NAMESPACE_SEPARATOR on ATTACH.",
			    level, separator);
		}
	}
}

string IcebergNamespaceUtils::JoinNamespace(const vector<string> &namespace_items, const string &separator) {
	ValidateNamespaceLevels(namespace_items, separator);
	return StringUtil::Join(namespace_items, separator);
}

vector<string> IcebergNamespaceUtils::SplitNamespace(const string &joined, const string &separator) {
	if (separator.empty()) {
		throw InvalidConfigurationException("'namespace_separator' cannot be empty");
	}
	vector<string> result;
	if (joined.empty()) {
		return result;
	}
	idx_t start = 0;
	idx_t pos = joined.find(separator, start);
	while (pos != string::npos) {
		result.push_back(joined.substr(start, pos - start));
		start = pos + separator.size();
		pos = joined.find(separator, start);
	}
	result.push_back(joined.substr(start));
	return result;
}

} // namespace duckdb
