#pragma once

#include "common/iceberg_metadata_reservation.hpp"
#include "duckdb/common/json_document.hpp"

namespace duckdb {

//! The generated REST model uses standard containers. Reserve for it while the JSON document is still live,
//! then reserve separately when building the query model. Its historical schemas are shared by mutable copies.
struct IcebergTableMetadataMemory {
	IcebergTableMetadataMemory(ClientContext &context, JSONValue root, bool load_table);

	static idx_t ParserBudget(idx_t length);
	static IcebergMetadataReservation ReserveParser(ClientContext &context, idx_t length);

	IcebergMetadataReservation wire;
	idx_t schemas = 0;
	idx_t history = 0;
};

} // namespace duckdb
