#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

class IcebergNamespaceUtils {
public:
	//! Split a dot-separated namespace key into its component levels.
	static vector<string> ParseSchemaName(const string &namespace_name);

	//! Validate that no individual namespace level contains the configured separator
	//! (prevents ambiguity when joining/splitting multi-level namespaces in flat storage).
	static void ValidateNamespaceLevels(const vector<string> &namespace_items, const string &separator);

	//! Join namespace levels with the configured separator after validating levels.
	static string JoinNamespace(const vector<string> &namespace_items, const string &separator);

	//! Split a joined namespace string on separator.
	static vector<string> SplitNamespace(const string &joined, const string &separator);
};

} // namespace duckdb
