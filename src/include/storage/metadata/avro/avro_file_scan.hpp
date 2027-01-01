#pragma once

#include "duckdb/function/table_function.hpp"
#include "duckdb/function/table_function_input.hpp"

namespace duckdb {

class IcebergAvroScanInfo;
struct MultiFileScanJob;

//! One read_avro binding in the caller's transaction. Each worker owns its cursor and output chunk.
class AvroFileScan {
	friend class AvroFileReader;

public:
	AvroFileScan(ClientContext &context, const string &path, shared_ptr<IcebergAvroScanInfo> info);

private:
	ClientContext &context;
	optional_ptr<const TableFunction> function;
	unique_ptr<FunctionData> bind_data;
	unique_ptr<GlobalTableFunctionState> global_state;
	vector<LogicalType> types;
	vector<column_t> column_ids;
};

class AvroFileReader {
public:
	explicit AvroFileReader(const AvroFileScan &scan);
	//! The chunk remains valid until the next read.
	optional_ptr<DataChunk> Read();
	const MultiFileScanJob &GetJob() const;

private:
	const AvroFileScan &scan;
	unique_ptr<LocalTableFunctionState> local_state;
	DataChunk chunk;
};

} // namespace duckdb
