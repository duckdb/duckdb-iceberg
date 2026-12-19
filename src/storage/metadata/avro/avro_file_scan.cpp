#include "duckdb/execution/execution_context.hpp"
#include "storage/metadata/avro/avro_file_scan.hpp"

#include "storage/metadata/avro/iceberg_avro_multi_file_list.hpp"
#include "storage/metadata/avro/iceberg_avro_multi_file_reader.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"

namespace duckdb {

AvroFileScan::AvroFileScan(ClientContext &context, const string &path, shared_ptr<IcebergAvroScanInfo> info)
    : context(context) {
	auto &instance = DatabaseInstance::GetDatabase(context);
	auto &system_catalog = Catalog::GetSystemCatalog(instance);
	auto data = CatalogTransaction::GetSystemTransaction(instance);
	auto &schema = system_catalog.GetSchema(data, Identifier::DefaultSchema());
	auto catalog_entry = schema.GetEntry(data, CatalogType::TABLE_FUNCTION_ENTRY, "read_avro");
	if (!catalog_entry) {
		throw InvalidInputException("Function with name \"read_avro\" not found!");
	}
	auto &avro_scan_entry = catalog_entry->Cast<TableFunctionCatalogEntry>();
	function = *avro_scan_entry.functions.functions[0];

	vector<Value> children;
	children.reserve(1);
	children.push_back(Value(path));
	named_argument_map_t named_params;
	vector<LogicalType> input_types;
	vector<Identifier> input_names, names;

	const bool is_manifest_list = info->type == AvroScanInfoType::MANIFEST_LIST;

	TableFunctionRef empty;
	TableFunction dummy_table_function;
	dummy_table_function.name = Identifier(is_manifest_list ? "IcebergManifestList" : "IcebergManifest");
	dummy_table_function.get_multi_file_reader = IcebergAvroMultiFileReader::CreateInstance;
	dummy_table_function.function_info = info;
	BoundTableFunction bound_table_function(dummy_table_function);

	TableFunctionBindInput bind_input(children, named_params, input_types, input_names, nullptr, nullptr,
	                                  bound_table_function, empty);
	if (function->function_info) {
		// read_avro wraps a single-file function, which it keeps in the function info we replace above
		auto &avro_info = function->function_info->Cast<TableFunctionMultiFileInfo>();
		bind_data = TableFunctionMultiFileWrapper::MultiFileBindWith(context, bind_input, types, names,
		                                                             avro_info.function, avro_info.settings);
	} else {
		bind_data = function->bind(context, bind_input, types, names);
	}

	for (idx_t i = 0; i < types.size(); i++) {
		column_ids.push_back(i);
	}

	TableFunctionInitInput input(bind_data.get(), column_ids, vector<idx_t>(), nullptr);
	global_state = function->init_global(context, input);
}

AvroFileReader::AvroFileReader(const AvroFileScan &scan_p) : scan(scan_p) {
	ThreadContext thread_context(scan.context);
	ExecutionContext execution_context(scan.context, thread_context, nullptr);
	TableFunctionInitInput input(scan.bind_data.get(), scan.column_ids, {}, nullptr);
	local_state = scan.function->init_local(execution_context, input, scan.global_state.get());
	chunk.Initialize(scan.context, scan.types, STANDARD_VECTOR_SIZE);
}

optional_ptr<DataChunk> AvroFileReader::Read() {
	scan.context.InterruptCheck();
	TableFunctionInput input(scan.bind_data.get(), local_state.get(), scan.global_state.get());
	chunk.Reset();
	scan.function->function(scan.context, input, chunk);
	return chunk.size() ? &chunk : nullptr;
}

const MultiFileScanJob &AvroFileReader::GetJob() const {
	const auto &job = local_state->Cast<MultiFileLocalState>().job;
	if (!job || !job->reader) {
		throw InternalException("Manifest chunk was produced without a scan job");
	}
	return *job;
}

} // namespace duckdb
