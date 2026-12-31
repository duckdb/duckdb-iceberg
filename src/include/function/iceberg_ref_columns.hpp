//===----------------------------------------------------------------------===//
//                         DuckDB
//
// function/iceberg_ref_columns.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/vector.hpp"
#include "rest_catalog/objects/snapshot_reference.hpp"

namespace duckdb {

//! The columns of iceberg_refs, which the functions that change refs return too: name, type and snapshot_id,
//! followed by the ref's retention settings
struct IcebergRefColumns {
	//! Appends the columns, without the retention settings when '!with_retention'
	static void Add(vector<Identifier> &names, vector<LogicalType> &types, bool with_retention = true);
	//! Writes 'ref' as row 'row' of 'output', whose columns are the ones Add appended
	static void Write(DataChunk &output, idx_t row, const string &name, const rest_api_objects::SnapshotReference &ref,
	                  bool with_retention = true);
};

} // namespace duckdb
