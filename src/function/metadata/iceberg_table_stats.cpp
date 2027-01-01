#include "planning/snapshot/iceberg_snapshot_lookup.hpp"
#include "catalog/iceberg_catalog_lookup.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/function/table_function_input.hpp"

#include <algorithm>

#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "storage/metadata/iceberg_puffin_io.hpp"
#include "function/iceberg_functions.hpp"
#include "iceberg_options.hpp"

namespace duckdb {

namespace {

//! One row per blob of a table statistics file
struct IcebergTableStatsEntry {
	int64_t statistics_snapshot_id;
	string statistics_path;
	int64_t file_size_in_bytes;
	int64_t file_footer_size_in_bytes;
	string blob_type;
	int64_t blob_snapshot_id;
	int64_t blob_sequence_number;
	Value field_ids;
	Value field_names;
	Value ndv;
	Value properties;
};

struct IcebergTableStatsBindData : public TableFunctionData {
	vector<IcebergTableStatsEntry> entries;
};

struct IcebergTableStatsGlobalState : public GlobalTableFunctionState {
	static unique_ptr<GlobalTableFunctionState> Init(ClientContext &context, TableFunctionInitInput &input) {
		return make_uniq<IcebergTableStatsGlobalState>();
	}

	idx_t offset = 0;
};

static Value FieldIdsValue(const vector<int32_t> &field_ids) {
	vector<Value> values;
	values.reserve(field_ids.size());
	for (auto field_id : field_ids) {
		values.emplace_back(Value::INTEGER(field_id));
	}
	return Value::LIST(LogicalType::INTEGER, std::move(values));
}

//! The full names of the blob's fields in the current schema; NULL when a field is no longer in it
static Value FieldNamesValue(const IcebergTableMetadata &metadata, const IcebergStatisticsBlob &blob) {
	auto &schema = metadata.GetLatestSchema();
	vector<Value> names;
	names.reserve(blob.fields.size());
	for (auto field_id : blob.fields) {
		if (!schema.TryGetColumnByFieldId(field_id)) {
			return Value(LogicalType::LIST(LogicalType::VARCHAR));
		}
		names.emplace_back(schema.GetFullColumnName(field_id));
	}
	return Value::LIST(LogicalType::VARCHAR, std::move(names));
}

//! The properties in key order, so the output does not depend on the map's iteration order
static Value PropertiesValue(const unordered_map<string, string> &properties) {
	vector<string> names;
	names.reserve(properties.size());
	for (auto &entry : properties) {
		names.push_back(entry.first);
	}
	std::sort(names.begin(), names.end());
	vector<Value> keys;
	vector<Value> values;
	keys.reserve(names.size());
	values.reserve(names.size());
	for (auto &name : names) {
		keys.emplace_back(name);
		values.emplace_back(properties.at(name));
	}
	return Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, std::move(keys), std::move(values));
}

static bool BlobMatches(const IcebergStatisticsBlob &registered, const IcebergPuffinBlobMetadata &in_file) {
	if (registered.type != in_file.type || registered.snapshot_id != in_file.snapshot_id ||
	    registered.sequence_number != in_file.sequence_number || registered.fields != in_file.fields) {
		return false;
	}
	// Iceberg permits the registration to contain a subset of the Puffin blob's properties.
	for (const auto &property : registered.properties) {
		if (!in_file.properties) {
			return false;
		}
		auto it = in_file.properties->find(property.first);
		if (it == in_file.properties->end() || it->second != property.second) {
			return false;
		}
	}
	return true;
}

//! Assign a distinct footer entry to each registration. If a prior registration with fewer properties
//! took the only suitable entry, find a chain of reassignments ending at a free entry.
static bool MatchBlob(idx_t index, const vector<IcebergStatisticsBlob> &registered,
                      const vector<IcebergPuffinBlobMetadata> &footer, vector<optional_idx> &owners) {
	if (index < footer.size() && !owners[index].IsValid() && BlobMatches(registered[index], footer[index])) {
		owners[index] = index;
		return true;
	}
	const auto root = footer.size();
	vector<idx_t> pending {root};
	vector<optional_idx> parent(footer.size());
	for (idx_t next = 0; next < pending.size(); next++) {
		auto from = pending[next];
		auto &blob = registered[from == root ? index : owners[from].GetIndex()];
		for (idx_t i = 0; i < footer.size(); i++) {
			if (parent[i].IsValid() || !BlobMatches(blob, footer[i])) {
				continue;
			}
			parent[i] = from;
			if (owners[i].IsValid()) {
				pending.push_back(i);
				continue;
			}
			auto slot = i;
			while (from != root) {
				owners[slot] = owners[from];
				slot = from;
				from = parent[slot].GetIndex();
			}
			owners[slot] = index;
			return true;
		}
	}
	return false;
}

//! The file's footer must describe the blobs the table metadata registered for it
static vector<IcebergStatisticsBlob> ReadStatisticsBlobs(FileSystem &fs, const IcebergFileSecret &file_secret,
                                                         const IcebergStatisticsFile &file, const string &path) {
	auto open_file = OpenFileInfo(path);
	file_secret.Apply(open_file);
	auto handle = fs.OpenFile(open_file, FileFlags::FILE_FLAGS_READ);
	auto footer_result =
	    IcebergPuffinReader::ReadFooter(fs, *handle, path, file.file_size_in_bytes, file.file_footer_size_in_bytes);
	if (auto error = std::get_if<string>(&footer_result)) {
		throw InvalidConfigurationException("Statistics file of snapshot %lld: %s", file.snapshot_id, *error);
	}
	auto &blobs_in_file = std::get<IcebergPuffinFileFooter>(footer_result).file_metadata.blobs;
	vector<optional_idx> owners(blobs_in_file.size());
	for (idx_t i = 0; i < file.blobs.size(); i++) {
		if (!MatchBlob(i, file.blobs, blobs_in_file, owners)) {
			auto &blob = file.blobs[i];
			throw InvalidConfigurationException("Statistics file '%s' has no distinct footer entry matching "
			                                    "registered blob '%s' for snapshot %lld, sequence number %lld",
			                                    path, blob.type, blob.snapshot_id, blob.sequence_number);
		}
	}
	auto result = file.blobs;
	for (idx_t i = 0; i < owners.size(); i++) {
		if (owners[i].IsValid() && blobs_in_file[i].properties) {
			result[owners[i].GetIndex()].properties = std::move(*blobs_in_file[i].properties);
		}
	}
	return result;
}

static unique_ptr<FunctionData> IcebergTableStatsBind(ClientContext &context, TableFunctionBindInput &input,
                                                      vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto bind_data = make_uniq<IcebergTableStatsBindData>();
	auto input_string = input.inputs[0].ToString();
	IcebergOptions options(input.named_parameters);
	auto resolved = IcebergCatalogLookup::ResolveTableMetadata(context, input_string, options);
	auto &metadata = *resolved.metadata;
	auto &fs = FileSystem::GetFileSystem(context);

	//! Every statistics file of the table; a snapshot lookup narrows it to the file of that snapshot
	optional<int64_t> snapshot_id;
	if (!options.snapshot_lookup->IsLatest()) {
		auto snapshot = ResolveIcebergSnapshot(metadata, *options.snapshot_lookup);
		if (!snapshot.snapshot) {
			return std::move(bind_data);
		}
		snapshot_id = snapshot.snapshot->snapshot_id;
	}

	for (auto &file : metadata.statistics) {
		if (snapshot_id && file.snapshot_id != *snapshot_id) {
			continue;
		}
		auto path = resolved.ResolveStatisticsPath(file.path, options, fs);
		for (auto &blob : ReadStatisticsBlobs(fs, resolved.file_secret, file, path)) {
			IcebergTableStatsEntry entry;
			entry.statistics_snapshot_id = file.snapshot_id;
			entry.statistics_path = path;
			entry.file_size_in_bytes = file.file_size_in_bytes;
			entry.file_footer_size_in_bytes = file.file_footer_size_in_bytes;
			entry.blob_type = blob.type;
			entry.blob_snapshot_id = blob.snapshot_id;
			entry.blob_sequence_number = blob.sequence_number;
			entry.field_ids = FieldIdsValue(blob.fields);
			entry.field_names = FieldNamesValue(metadata, blob);
			auto distinct_count = blob.GetDistinctCount();
			entry.ndv = distinct_count ? Value::BIGINT(*distinct_count) : Value(LogicalType::BIGINT);
			entry.properties = PropertiesValue(blob.properties);
			bind_data->entries.push_back(std::move(entry));
		}
	}
	return std::move(bind_data);
}

static void IcebergTableStatsBindTypes(vector<LogicalType> &return_types, vector<Identifier> &names) {
	names.emplace_back("statistics_snapshot_id");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("statistics_path");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("file_size_in_bytes");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("file_footer_size_in_bytes");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("blob_type");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("blob_snapshot_id");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("blob_sequence_number");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("field_ids");
	return_types.emplace_back(LogicalType::LIST(LogicalType::INTEGER));
	names.emplace_back("field_names");
	return_types.emplace_back(LogicalType::LIST(LogicalType::VARCHAR));
	names.emplace_back("ndv");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("properties");
	return_types.emplace_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));
}

static unique_ptr<FunctionData> IcebergTableStatsBindWithTypes(ClientContext &context, TableFunctionBindInput &input,
                                                               vector<LogicalType> &return_types,
                                                               vector<Identifier> &names) {
	auto bind_data = IcebergTableStatsBind(context, input, return_types, names);
	IcebergTableStatsBindTypes(return_types, names);
	return bind_data;
}

static void IcebergTableStatsFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<IcebergTableStatsBindData>();
	auto &global_state = data.global_state->Cast<IcebergTableStatsGlobalState>();

	idx_t out = 0;
	while (global_state.offset < bind_data.entries.size() && out < STANDARD_VECTOR_SIZE) {
		auto &entry = bind_data.entries[global_state.offset++];
		idx_t col = 0;
		output.data[col++].SetValue(out, Value::BIGINT(entry.statistics_snapshot_id));
		output.data[col++].SetValue(out, Value(entry.statistics_path));
		output.data[col++].SetValue(out, Value::BIGINT(entry.file_size_in_bytes));
		output.data[col++].SetValue(out, Value::BIGINT(entry.file_footer_size_in_bytes));
		output.data[col++].SetValue(out, Value(entry.blob_type));
		output.data[col++].SetValue(out, Value::BIGINT(entry.blob_snapshot_id));
		output.data[col++].SetValue(out, Value::BIGINT(entry.blob_sequence_number));
		output.data[col++].SetValue(out, entry.field_ids);
		output.data[col++].SetValue(out, entry.field_names);
		output.data[col++].SetValue(out, entry.ndv);
		output.data[col++].SetValue(out, entry.properties);
		out++;
	}
	output.SetChildCardinality(out);
}

} // namespace

TableFunctionSet IcebergFunctions::GetIcebergTableStatsFunction() {
	TableFunctionSet function_set("iceberg_table_stats");
	TableFunction table_function(FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
	                             IcebergTableStatsFunction, IcebergTableStatsBindWithTypes,
	                             IcebergTableStatsGlobalState::Init);
	table_function.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("allow_moved_paths", LogicalType::BOOLEAN)
		    .Add("metadata_compression_codec", LogicalType::VARCHAR)
		    .Add("snapshot_from_id", LogicalType::UBIGINT)
		    .Add("snapshot_from_timestamp", LogicalType::TIMESTAMP)
		    .Add("version", LogicalType::ANY)
		    .Add("version_name_format", LogicalType::VARCHAR);
	});
	function_set.AddFunction(table_function);
	return function_set;
}

} // namespace duckdb
