#pragma once

#include <roaring/roaring.hh>

#include "duckdb/common/types.hpp"
#include "duckdb/common/unordered_map.hpp"

namespace duckdb {

struct IcebergDeletionVectorCodec {
	static unordered_map<int32_t, roaring::Roaring> FromBlob(data_ptr_t blob_start, idx_t length);
	static vector<data_t> ToBlob(const unordered_map<int32_t, roaring::Roaring> &bitmaps);
};

} // namespace duckdb
