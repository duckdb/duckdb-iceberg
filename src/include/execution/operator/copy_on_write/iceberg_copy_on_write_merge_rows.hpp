//===----------------------------------------------------------------------===//
//                         DuckDB
//
// execution/operator/copy_on_write/iceberg_copy_on_write_merge_rows.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/unordered_map.hpp"

namespace duckdb {

//! One thread's share of IcebergCopyOnWriteMergeRows: its positions, and the last file it numbered
struct IcebergCopyOnWriteMergeRowsLocalState {
	unique_ptr<ColumnDataCollection> positions;
	ColumnDataAppendState append;
	string last_file;
	int64_t last_file_no = 0;
};

//! The rows the UPDATE and DELETE actions of a copy-on-write MERGE take, which the rewrite that runs after the MERGE
//! drops: `positions` holds (file_no, file_row_number) per row, `files` (filename, file_no) per file, so a path is
//! stored once, not per row. Both are ColumnDataCollections, which the buffer manager tracks and can spill; each
//! thread appends its positions to its own collection and combines it here at the end.
//!
//! This is the copy-on-write counterpart of IcebergMergeDeleteCollector, which gathers the same rows for the delete
//! files of a merge-on-read MERGE. The IcebergDelete of each action fills it.
class IcebergCopyOnWriteMergeRows {
public:
	IcebergCopyOnWriteMergeRows(ClientContext &context, const LogicalType &file_type, const LogicalType &position_type);

	vector<LogicalType> position_types;
	vector<LogicalType> file_types;
	unique_ptr<ColumnDataCollection> positions;
	unique_ptr<ColumnDataCollection> files;

	unique_ptr<IcebergCopyOnWriteMergeRowsLocalState> InitializeLocal(ClientContext &context) const;
	//! Appends the rows of the chunk, given its filename and file_row_number columns
	void Append(ClientContext &context, IcebergCopyOnWriteMergeRowsLocalState &local, DataChunk &chunk,
	            idx_t filename_column, idx_t position_column);
	void Combine(IcebergCopyOnWriteMergeRowsLocalState &local);
	//! The number of positions, with duplicates
	idx_t Count();
	//! Once the rewrite is done: frees the positions and files
	void Reset();

private:
	//! The number of a file, numbering it (and adding it to `files`) the first time
	int64_t FileNumber(const string &file);

	mutex lock;
	ColumnDataAppendState files_append;
	unordered_map<string, int64_t> file_numbers;
};

} // namespace duckdb
