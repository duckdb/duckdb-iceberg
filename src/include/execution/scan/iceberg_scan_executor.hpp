#pragma once

#include "duckdb/function/table_function.hpp"

namespace duckdb {

//! Dispatches an ordinary iceberg_scan to metadata-only execution when the complete scan can be synthesized from
//! identity partition constants, or to the unmodified Parquet multi-file callbacks otherwise.
struct IcebergScanExecutor {
	static void Wrap(TableFunction &function);
};

} // namespace duckdb
