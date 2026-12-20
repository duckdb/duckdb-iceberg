#pragma once

#include "common/iceberg_constants.hpp"
#include "duckdb/common/string.hpp"

#include <roaring/roaring.hh>

namespace duckdb {

//! Decode one inline Iceberg manifest bitmap (https://iceberg.apache.org/mumbling-spec/).
roaring::Roaring DecodeMumblingBitmap(const string &bytes);
string EncodeMumblingBitmap(const roaring::Roaring &positions);

} // namespace duckdb
