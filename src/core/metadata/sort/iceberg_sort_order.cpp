#include "core/metadata/sort/iceberg_sort_order.hpp"
#include "catalog/rest/api/catalog_utils.hpp"

namespace duckdb {

bool IcebergSortOrder::Equals(const IcebergSortOrder &other) const {
	if (other.fields.size() != fields.size()) {
		return false;
	}
	for (idx_t i = 0; i < other.fields.size(); i++) {
		//! Compare source ids
		if (other.fields[i].source_id != fields[i].source_id) {
			return false;
		}
		//! Compare transforms
		if (other.fields[i].transform.RawType() != fields[i].transform.RawType()) {
			return false;
		}
		//! Compare transforms
		if (other.fields[i].direction != fields[i].direction) {
			return false;
		}
		if (other.fields[i].null_order != fields[i].null_order) {
			return false;
		}
	}
	return true;
}

bool IcebergSortOrder::IsSorted() const {
	return !fields.empty();
}

} // namespace duckdb
