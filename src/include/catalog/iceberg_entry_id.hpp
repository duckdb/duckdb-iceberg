#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

//! Identifies a table or view within one catalog.
struct IcebergEntryId {
	IcebergEntryId(vector<string> namespace_items, string name)
	    : namespace_items(std::move(namespace_items)), name(std::move(name)) {
	}

	bool operator==(const IcebergEntryId &other) const {
		return namespace_items == other.namespace_items && name == other.name;
	}
	bool operator!=(const IcebergEntryId &other) const {
		return !(*this == other);
	}
	//! Qualified name for diagnostics.
	string ToString() const;

	vector<string> namespace_items;
	string name;
};

struct IcebergEntryIdHash {
	size_t operator()(const IcebergEntryId &id) const;
};

} // namespace duckdb
