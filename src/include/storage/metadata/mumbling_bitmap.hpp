#pragma once

#include "common/iceberg_constants.hpp"
#include "duckdb/common/string.hpp"

#include <roaring/roaring.hh>

namespace duckdb {

class IcebergMetadataReservation;

//! Decode one inline Iceberg manifest bitmap (https://iceberg.apache.org/mumbling-spec/).
roaring::Roaring DecodeMumblingBitmap(const string &bytes, IcebergMetadataReservation *memory = nullptr);
string EncodeMumblingBitmap(const roaring::Roaring &positions);

} // namespace duckdb
