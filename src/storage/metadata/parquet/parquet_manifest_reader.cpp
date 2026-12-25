#include "common/iceberg_location.hpp"
#include "storage/metadata/parquet/parquet_manifest_reader.hpp"
#include "tracked_file_decoder.hpp"
#include "storage/metadata/iceberg_manifest_cache_utils.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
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
		chunk.Initialize(BufferAllocator::Get(context), output_types);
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

idx_t ColumnFilesMemory(const optional<vector<IcebergColumnFile>> &files) {
	if (!files) {
		return 0;
	}
	idx_t size = files->capacity() * sizeof(IcebergColumnFile);
	for (auto &file : *files) {
		size +=
		    file.location.capacity() + file.file_format.capacity() + 2 + file.field_ids.capacity() * sizeof(int32_t);
		size += file.key_metadata ? file.key_metadata->capacity() : 0;
	}
	return size;
}

idx_t TrackedFieldsMemory(const IcebergTrackedFileFields &entry) {
	idx_t size = entry.location.capacity() + entry.file_format.capacity() + 2;
	size += entry.key_metadata ? entry.key_metadata->capacity() : 0;
	size += entry.split_offsets ? entry.split_offsets->capacity() * sizeof(int64_t) : 0;
	if (entry.partition) {
		size += entry.partition->capacity() * sizeof(IcebergPartitionInfo);
		for (auto &field : *entry.partition) {
			size += manifest_cache::ValueMemory(field.value);
		}
	}
	if (entry.content_stats) {
		size += manifest_cache::MapMemory(*entry.content_stats);
		for (auto &field : *entry.content_stats) {
			size += manifest_cache::ValueMemory(field.second.lower_bound) +
			        manifest_cache::ValueMemory(field.second.upper_bound);
		}
	}
	return size;
}

idx_t TrackedEntryMemory(const IcebergTrackedDataFile &entry) {
	auto size = TrackedFieldsMemory(entry);
	if (entry.deletion_vector) {
		size += entry.deletion_vector->location.capacity() + 1;
		size += entry.deletion_vector->key_metadata ? entry.deletion_vector->key_metadata->capacity() : 0;
	}
	return size + ColumnFilesMemory(entry.column_files);
}

static idx_t ManifestRefMemory(const IcebergManifestRef &ref) {
	auto size = TrackedFieldsMemory(ref);
	for (auto bitmap : {&ref.manifest_info.dv, &ref.tracking.deleted_positions, &ref.tracking.replaced_positions}) {
		if (*bitmap) {
			size += 2 * (*bitmap)->getSizeInBytes() + 64;
		}
	}
	return size;
}

idx_t TrackedEntryMemory(const IcebergTrackedFile &entry) {
	if (auto data = std::get_if<IcebergTrackedDataFile>(&entry)) {
		return TrackedEntryMemory(*data);
	}
	if (auto ref = std::get_if<IcebergDataManifestRef>(&entry)) {
		auto leaf = std::get_if<IcebergLeafManifestRef>(&ref->target);
		return ManifestRefMemory(*ref) + (leaf ? ColumnFilesMemory(leaf->column_files) : 0);
	}
	return ManifestRefMemory(std::get<IcebergDeleteManifestRef>(entry));
}

//! Measure decoded Values directly from the Parquet vectors, before GetValue copies variable-length data.
//! Apply the selection vector at every level, including repeated dictionary values and lists.
idx_t DecodeValueBytes(const RecursiveUnifiedVectorFormat &format, idx_t row) {
	auto &data = format.unified;
	auto index = data.sel->get_index(row);
	idx_t bytes = sizeof(Value) + 2 * sizeof(void *);
	if (!data.validity.RowIsValid(index)) {
		return bytes;
	}
	switch (format.logical_type.InternalType()) {
	case PhysicalType::VARCHAR:
		return bytes + sizeof(string) + data.GetData<string_t>()[index].GetSize() + 1;
	case PhysicalType::STRUCT:
		for (auto &child : format.children) {
			bytes += DecodeValueBytes(child, row);
		}
		break;
	case PhysicalType::ARRAY: {
		auto count = ArrayType::GetSize(format.logical_type);
		for (idx_t i = 0; i < count; i++) {
			bytes += DecodeValueBytes(format.children[0], index * count + i);
		}
		break;
	}
	case PhysicalType::LIST: {
		auto entry = data.GetData<list_entry_t>()[index];
		for (idx_t i = entry.offset; i < entry.offset + entry.length; i++) {
			bytes += DecodeValueBytes(format.children[0], i);
		}
		break;
	}
	default:
		break;
	}
	return bytes;
}

} // namespace

struct ParquetManifestScan {
	ParquetManifestScan(ClientContext &context, const OpenFileInfo &file,
	                    optional_ptr<vector<MultiFileColumnDefinition>> projected_columns)
	    : context(context), batch_memory(context), path(file.path), scan(context, "parquet_scan", file, ScanOptions()),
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
	bool Read(vector<ENTRY> &entries, IcebergMetadataReservation &memory) {
		if (!scan.Next(context)) {
			return false;
		}
		auto previous_size = entries.size();
		auto required = entries.size() + scan.chunk.size();
		if (required > entries.capacity()) {
			auto capacity = MaxValue<idx_t>(2 * entries.capacity(), required);
			auto growth = memory.EmptyLike();
			growth.Resize(capacity * sizeof(ENTRY));
			auto previous = entries.capacity() * sizeof(ENTRY);
			entries.reserve(capacity);
			memory.Resize(memory.GetSize() - previous);
			memory.Merge(std::move(growth));
		}
		vector<RecursiveUnifiedVectorFormat> columns(scan.chunk.ColumnCount() - 1);
		for (idx_t col = 0; col < columns.size(); col++) {
			Vector::RecursiveToUnifiedFormat(scan.chunk.data[col], columns[col]);
		}
		idx_t total = 0, largest_row = 0;
		for (idx_t row = 0; row < scan.chunk.size(); row++) {
			idx_t row_bytes = 0;
			for (auto &column : columns) {
				row_bytes += DecodeValueBytes(column, row);
			}
			total += row_bytes;
			largest_row = MaxValue(largest_row, row_bytes);
		}
		auto decoding = memory.EmptyLike();
		// Append converts a row of temporary Values into owned strings, maps and other containers.
		// Keep room for their capacities and the largest live row until conversion finishes.
		decoding.Resize(2 * (total + largest_row));
		try {
			decoder.Decode(scan.chunk, position, entries, decoding);
			idx_t retained = 0;
			for (idx_t i = previous_size; i < entries.size(); i++) {
				retained += TrackedEntryMemory(entries[i]);
			}
			decoding.Resize(retained);
			memory.Merge(std::move(decoding));
		} catch (const InvalidInputException &error) {
			auto row = position + entries.size() - previous_size;
			entries.resize(previous_size);
			throw InvalidInputException("Parquet manifest '%s', row %llu: %s", path, row,
			                            ErrorData(error).RawMessage());
		} catch (...) {
			entries.resize(previous_size);
			throw;
		}
		position += scan.chunk.size();
		return true;
	}

	ClientContext &context;
	IcebergMetadataReservation batch_memory;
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

bool ParquetManifestReader::ReadEntries(vector<IcebergTrackedDataFile> &entries, IcebergMetadataReservation &memory) {
	return scan->Read(entries, memory);
}

optional_ptr<DataChunk> ParquetManifestReader::ReadRootChunk(vector<IcebergTrackedFile> &entries) {
	entries.clear();
	scan->batch_memory.Resize(entries.capacity() * sizeof(entries[0]));
	return scan->Read(entries, scan->batch_memory) ? &scan->scan.chunk : nullptr;
}

optional_ptr<DataChunk> ParquetManifestReader::ReadLeafChunk(vector<IcebergTrackedDataFile> &entries) {
	entries.clear();
	scan->batch_memory.Resize(entries.capacity() * sizeof(entries[0]));
	return scan->Read(entries, scan->batch_memory) ? &scan->scan.chunk : nullptr;
}

IcebergRootManifest ParquetManifestReader::ReadRoot(ClientContext &context, const OpenFileInfo &file) {
	ParquetManifestReader reader(context, file);
	IcebergRootManifest root;
	static_cast<IcebergTrackedManifestHeader &>(root) = reader.header;
	root.memory = make_uniq<IcebergMetadataReservation>(context);
	while (reader.scan->Read(root.entries, *root.memory)) {
	}
	return root;
}

IcebergLeafManifest ParquetManifestReader::ReadLeaf(ClientContext &context, const OpenFileInfo &file) {
	ParquetManifestReader reader(context, file);
	IcebergLeafManifest leaf;
	static_cast<IcebergTrackedManifestHeader &>(leaf) = reader.header;
	leaf.memory = make_uniq<IcebergMetadataReservation>(context);
	while (reader.ReadEntries(leaf.entries, *leaf.memory)) {
	}
	return leaf;
}

} // namespace duckdb
