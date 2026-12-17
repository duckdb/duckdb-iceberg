#pragma once

#include "duckdb/common/optional.hpp"
#include "duckdb/common/string.hpp"
#include "planning/snapshot/iceberg_snapshot_lookup.hpp"

namespace duckdb {

//! Spark's selectors, the last part of a table name such as 'ns.t.branch_x', when 'ns.t.branch_x' isn't a table
enum class IcebergTableSelectorType : uint8_t {
	//! 'branch_x': branch 'x', read and written
	BRANCH,
	//! 'tag_x': VERSION AS OF 'x', a tag or, if 'x' is a number, a snapshot id
	TAG
};

struct IcebergTableSelector {
	IcebergTableSelectorType type;
	//! The 'x' of the selector
	string value;

	//! The selector 'name' spells, if any
	static optional<IcebergTableSelector> Parse(const string &name);
	//! The selector as written, such as 'branch_x'
	string ToString() const;
	//! The snapshot the selector reads
	IcebergSnapshotLookup ToLookup() const;
	bool IsBranch() const {
		return type == IcebergTableSelectorType::BRANCH;
	}
};

} // namespace duckdb
