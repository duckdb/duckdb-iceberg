#include "common/iceberg_location.hpp"
#include "storage/metadata/parquet/parquet_manifest_reader.hpp"
#include "tracked_file_decoder.hpp"
#include "common/iceberg_utils.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"

#include <charconv>

namespace duckdb {
namespace {

//! Run a nested Parquet table function synchronously in the caller's transaction.
struct ManifestScan {
	ManifestScan(ClientContext &context, const char *name, const OpenFileInfo &file, named_argument_map_t options) {
		auto argument = file.ToValue();
		if (argument.type().id() == LogicalTypeId::VARCHAR) {
			// A file struct always denotes a literal path, including paths containing glob characters.
			argument = Value::STRUCT({{OpenFileInfo::PATH_FIELD, std::move(argument)}});
		}
		auto files = Value::LIST(argument.type(), {argument});
		auto &entry =
		    Catalog::GetEntry<TableFunctionCatalogEntry>(context, QualifiedName(SYSTEM_CATALOG, DEFAULT_SCHEMA, name));
		function = *entry.functions.GetFunctionByArguments(context, {files.type()});
		vector<Value> arguments {std::move(files)};
		vector<LogicalType> input_types;
		vector<Identifier> input_names, names;
		TableFunctionRef ref;
		BoundTableFunction bound(function);
		TableFunctionBindInput input(arguments, options, input_types, input_names, nullptr, nullptr, bound, ref);
		bind = function.bind(context, input, types, names);
	}

	void Initialize(ClientContext &context, const vector<column_t> &ids) {
		vector<LogicalType> output_types;
		for (auto id : ids) {
			if (id == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
				function.get_virtual_columns(context, bind.get());
				output_types.emplace_back(LogicalType::BIGINT);
			} else {
				output_types.push_back(types[id]);
			}
		}
		TableFunctionInitInput input(bind.get(), ids, {}, nullptr);
		global = function.init_global(context, input);
		ThreadContext thread(context);
		ExecutionContext execution(context, thread, nullptr);
		local = function.init_local(execution, input, global.get());
		chunk.Initialize(context, output_types);
	}

	bool Next(ClientContext &context) {
		context.InterruptCheck();
		TableFunctionInput input(bind.get(), local.get(), global.get());
		chunk.Reset();
		function.function(context, input, chunk);
		return chunk.size() != 0;
	}

	TableFunction function;
	unique_ptr<FunctionData> bind;
	vector<LogicalType> types;
	unique_ptr<GlobalTableFunctionState> global;
	unique_ptr<LocalTableFunctionState> local;
	DataChunk chunk;
};

IcebergTrackedManifestHeader ReadHeader(ClientContext &context, const OpenFileInfo &file) {
	ManifestScan scan(context, "parquet_kv_metadata", file, {});
	scan.Initialize(context, {0, 1, 2});
	optional<int32_t> schema_id, version;
	while (scan.Next(context)) {
		for (idx_t row = 0; row < scan.chunk.size(); row++) {
			auto key = scan.chunk.GetValue(1, row).GetValueUnsafe<string>();
			if (key != "schema-id" && key != "format-version") {
				continue;
			}
			auto &field = key == "schema-id" ? schema_id : version;
			auto value = scan.chunk.GetValue(2, row);
			if (field || value.IsNull()) {
				throw InvalidInputException("Duplicate or null '%s' in Parquet manifest '%s'", key, file.path);
			}
			const auto &text = StringValue::Get(value);
			int32_t number;
			auto end = text.data() + text.size();
			auto parsed = std::from_chars(text.data(), end, number);
			if (parsed.ec != std::errc() || parsed.ptr != end || number < 0) {
				throw InvalidInputException("Invalid '%s' in Parquet manifest '%s'", key, file.path);
			}
			field = number;
		}
	}
	if (!schema_id || !version) {
		throw InvalidInputException("Parquet manifest '%s' requires schema-id and format-version", file.path);
	}
	if (*version != IcebergTrackedManifestHeader::FORMAT_VERSION) {
		throw InvalidInputException("Unsupported Parquet manifest format-version %d in '%s'", *version, file.path);
	}
	return {*schema_id, *version};
}

} // namespace

struct ParquetManifestScan {
	ParquetManifestScan(ClientContext &context, const OpenFileInfo &file,
	                    optional_ptr<vector<MultiFileColumnDefinition>> projected_columns)
	    : context(context), path(file.path), scan(context, "parquet_scan", file, ScanOptions()),
	      decoder(scan.bind->Cast<MultiFileBindData>().initial_reader->GetColumns()) {
		auto projection = decoder.column_ids;
		if (projected_columns) {
			auto &columns = scan.bind->Cast<MultiFileBindData>().initial_reader->GetColumns();
			for (auto id : projection) {
				projected_columns->push_back(columns[id]);
			}
		}
		projection.push_back(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
		scan.Initialize(context, projection);
	}

	static named_argument_map_t ScanOptions() {
		named_argument_map_t options;
		options["hive_partitioning"] = Value::BOOLEAN(false);
		options["binary_as_string"] = Value::BOOLEAN(false);
		return options;
	}

	template <class ENTRY>
	bool Read(vector<ENTRY> &entries) {
		if (!scan.Next(context)) {
			return false;
		}
		auto previous_size = entries.size();
		try {
			decoder.Decode(scan.chunk, position, entries);
		} catch (const InvalidInputException &error) {
			throw InvalidInputException("Parquet manifest '%s', row %llu: %s", path,
			                            position + (entries.size() - previous_size), ErrorData(error).RawMessage());
		}
		position += scan.chunk.size();
		return true;
	}

	ClientContext &context;
	string path;
	ManifestScan scan;
	TrackedFileDecoder decoder;
	idx_t position = 0;
};

OpenFileInfo ParquetManifestReader::ResolveFile(const string &table_location, const string &location,
                                                optional<int64_t> size, const IcebergFileSecret &file_secret) {
	OpenFileInfo file(IcebergLocation::ResolveTableRelativeLocation(table_location, location));
	file.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	file_secret.Apply(file);
	if (size) {
		file.extended_info->options["file_size"] = Value::UBIGINT(NumericCast<idx_t>(*size));
	}
	file.extended_info->options["validate_external_file_cache"] = Value::BOOLEAN(false);
	return file;
}

OpenFileInfo ParquetManifestReader::ResolveRootFile(const string &table_location, const IcebergRootManifestRef &ref,
                                                    const IcebergFileSecret &file_secret) {
	if (ref.key_id) {
		throw NotImplementedException("Encrypted Iceberg root manifests are not supported");
	}
	return ResolveFile(table_location, ref.location, ref.size_in_bytes, file_secret);
}

ParquetManifestReader::ParquetManifestReader(ClientContext &context, const OpenFileInfo &file,
                                             optional_ptr<vector<MultiFileColumnDefinition>> projected_columns)
    : header(ReadHeader(context, file)), scan(make_uniq<ParquetManifestScan>(context, file, projected_columns)) {
}

ParquetManifestReader::~ParquetManifestReader() = default;

idx_t ParquetManifestReader::RowsRead() const {
	return scan->position;
}

bool ParquetManifestReader::ReadEntries(vector<IcebergTrackedDataFile> &entries) {
	return scan->Read(entries);
}

optional_ptr<DataChunk> ParquetManifestReader::ReadRootChunk(vector<IcebergTrackedFile> &entries) {
	entries.clear();
	return scan->Read(entries) ? &scan->scan.chunk : nullptr;
}

optional_ptr<DataChunk> ParquetManifestReader::ReadLeafChunk(vector<IcebergTrackedDataFile> &entries) {
	entries.clear();
	return scan->Read(entries) ? &scan->scan.chunk : nullptr;
}

IcebergRootManifest ParquetManifestReader::ReadRoot(ClientContext &context, const OpenFileInfo &file) {
	ParquetManifestReader reader(context, file);
	IcebergRootManifest root;
	static_cast<IcebergTrackedManifestHeader &>(root) = reader.header;
	while (reader.scan->Read(root.entries)) {
	}
	return root;
}

IcebergLeafManifest ParquetManifestReader::ReadLeaf(ClientContext &context, const OpenFileInfo &file) {
	ParquetManifestReader reader(context, file);
	IcebergLeafManifest leaf;
	static_cast<IcebergTrackedManifestHeader &>(leaf) = reader.header;
	while (reader.ReadEntries(leaf.entries)) {
	}
	return leaf;
}

} // namespace duckdb
