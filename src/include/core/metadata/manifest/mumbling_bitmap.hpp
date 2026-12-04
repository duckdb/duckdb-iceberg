#pragma once

#include "duckdb/common/string.hpp"

#include <roaring/roaring.hh>

namespace duckdb {

//! Decode one inline Iceberg manifest bitmap (https://iceberg.apache.org/mumbling-spec/).
roaring::Roaring DecodeMumblingBitmap(const string &bytes);

} // namespace duckdb
