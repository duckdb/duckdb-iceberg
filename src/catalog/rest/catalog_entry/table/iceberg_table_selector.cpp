#include "catalog/rest/catalog_entry/table/iceberg_table_selector.hpp"

#include "common/iceberg_constants.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"

namespace duckdb {

namespace {

struct SelectorPrefix {
	IcebergTableSelectorType type;
	const char *prefix;
};

//! Spark's selectors also include 'snapshot_id_N' and 'at_timestamp_N', which only repeat AT (VERSION => N) and
//! AT (TIMESTAMP => ...) for reads
const SelectorPrefix SELECTOR_PREFIXES[] = {
    {IcebergTableSelectorType::BRANCH, IcebergConstants::BranchSelectorPrefix},
    {IcebergTableSelectorType::TAG, IcebergConstants::TagSelectorPrefix},
};

} // namespace

optional<IcebergTableSelector> IcebergTableSelector::Parse(const string &name) {
	for (auto &entry : SELECTOR_PREFIXES) {
		if (!StringUtil::StartsWith(name, entry.prefix)) {
			continue;
		}
		auto value = name.substr(strlen(entry.prefix));
		if (value.empty()) {
			return nullopt;
		}
		return IcebergTableSelector {entry.type, std::move(value)};
	}
	return nullopt;
}

string IcebergTableSelector::ToString() const {
	for (auto &entry : SELECTOR_PREFIXES) {
		if (entry.type == type) {
			return entry.prefix + value;
		}
	}
	throw InternalException("Unknown table selector type");
}

IcebergSnapshotLookup IcebergTableSelector::ToLookup() const {
	switch (type) {
	case IcebergTableSelectorType::BRANCH:
		return IcebergSnapshotLookup::FromRef(value);
	case IcebergTableSelectorType::TAG: {
		Value version(value);
		BoundAtClause at(Identifier("version"), version);
		return IcebergSnapshotLookup::FromAtClause(&at);
	}
	}
	throw InternalException("Unknown table selector type");
}

} // namespace duckdb
