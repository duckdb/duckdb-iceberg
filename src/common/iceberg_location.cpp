#include "common/iceberg_location.hpp"
#include "duckdb/common/string_util.hpp"

#include <algorithm>

namespace duckdb {

string IcebergLocation::ResolveTableRelativeLocation(const string &table_location, const string &location) {
	if (location.empty()) {
		throw InvalidConfigurationException("Empty file location in Iceberg V4 metadata");
	}
	if (StringUtil::CharacterIsAlpha(location.front())) {
		auto end = location.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+-.");
		if (end != string::npos && location[end] == ':') {
			return location;
		}
	}
	// Iceberg does not support '..' in relative paths.
	if (HasParentDirectoryReference(location)) {
		throw InvalidConfigurationException("Iceberg V4 relative location '%s' contains a '..' path component",
		                                    location);
	}
	// Iceberg specifies a literal URI separator, including when either side already contains one.
	return table_location + "/" + location;
}

string IcebergLocation::RelativizeLocation(const string &table_location, const string &path) {
	auto prefix = DeletePathKey(table_location) + "/";
	auto qualified = DeletePathKey(path);
	return StringUtil::StartsWith(qualified, prefix) ? qualified.substr(prefix.size()) : qualified;
}

string IcebergLocation::DeletePathKey(string path, bool qualify) {
	if (!qualify || path.empty()) {
		return path;
	}
#ifdef _WIN32
	if (path.size() >= 3 && StringUtil::CharacterIsAlpha(path[0]) && path[1] == ':' &&
	    (path[2] == '\\' || (path[2] == '/' && path.compare(1, 3, "://") != 0))) {
		std::replace(path.begin(), path.end(), '\\', '/');
		return "file:///" + path;
	}
	if (StringUtil::StartsWith(path, "\\\\")) {
		std::replace(path.begin(), path.end(), '\\', '/');
		return "file:" + path;
	}
#endif
	// DuckDB opens a bare absolute path on its local filesystem. Keep every byte of the path, including
	// repeated separators in a V4 object key. Explicit URIs already identify their scheme and authority.
	if (path.front() == '/') {
		return "file://" + path;
	}
	return path;
}

static bool HasUriScheme(const string &path) {
	auto colon = path.find("://");
	if (colon == string::npos || colon == 0 || !StringUtil::CharacterIsAlpha(path[0])) {
		return false;
	}
	for (idx_t i = 1; i < colon; ++i) {
		auto c = path[i];
		if (!StringUtil::CharacterIsAlpha(c) && !StringUtil::CharacterIsDigit(c) && c != '+' && c != '-' && c != '.') {
			return false;
		}
	}
	return true;
}

bool IcebergLocation::IsLocalPath(const string &path) {
#ifdef _WIN32
	if (path.size() >= 2 && StringUtil::CharacterIsAlpha(path[0]) && path[1] == ':') {
		return true;
	}
#endif
	return !HasUriScheme(path);
}

idx_t IcebergLocation::PathStart(const string &path) {
	if (IcebergLocation::IsLocalPath(path)) {
		return 0;
	}
	return MinValue(path.find('/', path.find("://") + 3), path.size());
}

bool IcebergLocation::HasParentDirectoryReference(const string &path) {
#ifdef _WIN32
	auto key = IcebergLocation::IsLocalPath(path) ? StringUtil::Replace(path, "\\", "/") : path;
#else
	const auto &key = path;
#endif
	const auto path_start = IcebergLocation::PathStart(key);
	for (auto pos = key.find("..", path_start); pos != string::npos; pos = key.find("..", pos + 2)) {
		if ((pos == path_start || key[pos - 1] == '/') && (pos + 2 == key.size() || key[pos + 2] == '/')) {
			return true;
		}
	}
	return false;
}

} // namespace duckdb
