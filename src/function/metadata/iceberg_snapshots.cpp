#include "catalog/iceberg_catalog_lookup.hpp"
#include "common/iceberg_location.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/common/file_system.hpp"

#include "function/iceberg_functions.hpp"
#include "iceberg_options.hpp"
#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/snapshot/iceberg_snapshot.hpp"

#include <string>
#include "duckdb/common/map.hpp"
#include "duckdb/function/table_function_input.hpp"
#include "duckdb/common/vector/string_vector.hpp"

namespace duckdb {

static string SnapshotOperationToString(IcebergSnapshotOperationType type) {
	switch (type) {
	case IcebergSnapshotOperationType::APPEND:
		return "append";
	case IcebergSnapshotOperationType::REPLACE:
		return "replace";
	case IcebergSnapshotOperationType::OVERWRITE:
		return "overwrite";
	case IcebergSnapshotOperationType::DELETE:
		return "delete";
	default:
		return "unknown";
	}
}

static Value SummaryValue(const case_insensitive_map_t<string> &summary) {
	map<string, string> sorted(summary.begin(), summary.end());
	vector<Value> keys;
	vector<Value> values;
	for (auto &entry : sorted) {
		keys.emplace_back(entry.first);
		values.emplace_back(entry.second);
	}
	return Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, std::move(keys), std::move(values));
}

struct IcebergSnapshotsBindData : public TableFunctionData {
	string table_location;
	shared_ptr<const IcebergTableMetadata> metadata;
};

struct IcebergSnapshotGlobalTableFunctionState : public GlobalTableFunctionState {
public:
	static unique_ptr<GlobalTableFunctionState> Init(ClientContext &context, TableFunctionInitInput &input) {
		auto &bind_data = input.bind_data->Cast<IcebergSnapshotsBindData>();
		auto global_state = make_uniq<IcebergSnapshotGlobalTableFunctionState>();

		global_state->snapshot_it = bind_data.metadata->snapshots.begin();
		return std::move(global_state);
	}

	unordered_map<int64_t, IcebergSnapshot>::const_iterator snapshot_it;
};

static unique_ptr<FunctionData> IcebergSnapshotsBind(ClientContext &context, TableFunctionBindInput &input,
                                                     vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto bind_data = make_uniq<IcebergSnapshotsBindData>();
	IcebergOptions options(input.named_parameters);
	auto resolved = IcebergCatalogLookup::ResolveTableMetadata(context, input.inputs[0].ToString(), options);
	bind_data->metadata = std::move(resolved.metadata);
	bind_data->table_location = std::move(resolved.table_location);

	names.emplace_back("sequence_number");
	return_types.emplace_back(LogicalType::UBIGINT);

	names.emplace_back("snapshot_id");
	return_types.emplace_back(LogicalType::UBIGINT);

	names.emplace_back("parent_id");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("timestamp_ms");
	return_types.emplace_back(LogicalType::TIMESTAMP_MS);

	names.emplace_back("manifest_list");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("operation");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("summary");
	return_types.emplace_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));

	names.emplace_back("root_manifest");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("root_size_in_bytes");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("schema_id");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("first_row_id");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("added_rows");
	return_types.emplace_back(LogicalType::BIGINT);

	return std::move(bind_data);
}

// Snapshots function
static void IcebergSnapshotsFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &global_state = data.global_state->Cast<IcebergSnapshotGlobalTableFunctionState>();
	idx_t i = 0;
	auto &it = global_state.snapshot_it;
	auto &bind_data = data.bind_data->Cast<IcebergSnapshotsBindData>();
	auto end = bind_data.metadata->snapshots.end();
	for (; it != end; it++) {
		if (i >= STANDARD_VECTOR_SIZE) {
			break;
		}

		auto &snapshot = it->second;

		if (!snapshot.sequence_number) {
			throw InvalidConfigurationException("snapshot.sequence_number is not set");
		}
		FlatVector::GetDataMutable<uint64_t>(output.data[0])[i] = *snapshot.sequence_number;
		FlatVector::GetDataMutable<uint64_t>(output.data[1])[i] = snapshot.snapshot_id;
		if (snapshot.parent_snapshot_id) {
			FlatVector::GetDataMutable<int64_t>(output.data[2])[i] = *snapshot.parent_snapshot_id;
		} else {
			FlatVector::SetNull(output.data[2], i, true);
		}
		FlatVector::GetDataMutable<timestamp_ms_t>(output.data[3])[i] = snapshot.timestamp_ms;
		if (snapshot.manifest_list.empty()) {
			FlatVector::SetNull(output.data[4], i, true);
		} else {
			string_t manifest_string_t = StringVector::AddString(output.data[4], string_t(snapshot.manifest_list));
			FlatVector::GetDataMutable<string_t>(output.data[4])[i] = manifest_string_t;
		}
		auto operation_str = SnapshotOperationToString(snapshot.operation);
		FlatVector::GetDataMutable<string_t>(output.data[5])[i] =
		    StringVector::AddString(output.data[5], operation_str);
		output.data[6].SetValue(i, SummaryValue(snapshot.summary));
		auto &root = snapshot.root_manifest;
		output.SetValue(
		    7, i,
		    root ? Value(IcebergLocation::ResolveTableRelativeLocation(bind_data.table_location, root->location))
		         : Value());
		output.SetValue(8, i, root && root->size_in_bytes ? Value::BIGINT(*root->size_in_bytes) : Value());
		output.SetValue(9, i, snapshot.HasSchemaId() ? Value::INTEGER(snapshot.GetSchemaId()) : Value());
		output.SetValue(10, i, snapshot.first_row_id ? Value::BIGINT(*snapshot.first_row_id) : Value());
		output.SetValue(11, i, snapshot.added_rows ? Value::BIGINT(*snapshot.added_rows) : Value());
		i++;
	}
	output.SetChildCardinality(i);
}

TableFunctionSet IcebergFunctions::GetIcebergSnapshotsFunction() {
	TableFunctionSet function_set("iceberg_snapshots");
	TableFunction table_function(FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
	                             IcebergSnapshotsFunction, IcebergSnapshotsBind,
	                             IcebergSnapshotGlobalTableFunctionState::Init);
	table_function.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("allow_moved_paths", LogicalType::BOOLEAN)
		    .Add("metadata_compression_codec", LogicalType::VARCHAR)
		    .Add("version", LogicalType::ANY)
		    .Add("version_name_format", LogicalType::VARCHAR);
	});
	function_set.AddFunction(table_function);
	return function_set;
}

} // namespace duckdb
