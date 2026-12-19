#pragma once

#include "storage/iceberg_file_secret.hpp"
#include "storage/metadata/iceberg_snapshot_selection.hpp"
#include "planning/snapshot/iceberg_scan_info.hpp"
#include "iceberg_options.hpp"

namespace duckdb {

struct IcebergScanPlanContext {
	ClientContext &context;
	FileSystem &fs;
	const string &path;
	const IcebergOptions &options;
	const IcebergSnapshotScanInfo &snapshot;
	const IcebergTableMetadata &metadata;
	const IcebergTableSchema &schema;
	optional_ptr<const IcebergTransactionData> transaction_data;
	IcebergFileSecret file_secret;
};

} // namespace duckdb
