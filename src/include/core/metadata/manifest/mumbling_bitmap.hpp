#pragma once

#include "duckdb/common/string.hpp"

#include <roaring/roaring.hh>

namespace duckdb {

constexpr uint32_t MUMBLING_MAX_POSITIONS = 8192 * 256;

//! Decode one inline Iceberg manifest bitmap (https://iceberg.apache.org/mumbling-spec/).
roaring::Roaring DecodeMumblingBitmap(const string &bytes);
string EncodeMumblingBitmap(const roaring::Roaring &positions);

} // namespace duckdb
