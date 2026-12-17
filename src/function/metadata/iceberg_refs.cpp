#include "duckdb/main/client_context.hpp"
#include "duckdb/common/string_util.hpp"

#include "function/iceberg_functions.hpp"
#include "function/iceberg_ref_columns.hpp"
#include "iceberg_options.hpp"
#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "common/iceberg_constants.hpp"

namespace duckdb {

void IcebergRefColumns::Add(vector<Identifier> &names, vector<LogicalType> &types, bool with_retention) {
	names.emplace_back("name");
	types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("type");
	types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("snapshot_id");
	types.emplace_back(LogicalType::BIGINT);
	if (!with_retention) {
		return;
	}
	names.emplace_back(IcebergConstants::RefMaxReferenceAge);
	types.emplace_back(LogicalType::BIGINT);
	names.emplace_back(IcebergConstants::RefMinSnapshotsToKeep);
	types.emplace_back(LogicalType::INTEGER);
	names.emplace_back(IcebergConstants::RefMaxSnapshotAge);
	types.emplace_back(LogicalType::BIGINT);
}

void IcebergRefColumns::Write(DataChunk &output, idx_t row, const string &name,
                              const rest_api_objects::SnapshotReference &ref, bool with_retention) {
	idx_t col = 0;
	output.data[col++].SetValue(row, Value(name));
	//! Upper case, matching Iceberg's BRANCH and TAG
	output.data[col++].SetValue(row, Value(StringUtil::Upper(ref.type)));
	output.data[col++].SetValue(row, Value::BIGINT(ref.snapshot_id));
	if (!with_retention) {
		return;
	}
	output.data[col++].SetValue(row,
	                            ref.max_ref_age_ms ? Value::BIGINT(*ref.max_ref_age_ms) : Value(LogicalType::BIGINT));
	output.data[col++].SetValue(row, ref.min_snapshots_to_keep ? Value::INTEGER(*ref.min_snapshots_to_keep)
	                                                           : Value(LogicalType::INTEGER));
	output.data[col++].SetValue(row, ref.max_snapshot_age_ms ? Value::BIGINT(*ref.max_snapshot_age_ms)
	                                                         : Value(LogicalType::BIGINT));
}

struct IcebergRefsBindData : public TableFunctionData {
	IcebergRefsBindData() {};
	shared_ptr<const IcebergTableMetadata> metadata;
};

struct IcebergRefsGlobalState : public GlobalTableFunctionState {
	static unique_ptr<GlobalTableFunctionState> Init(ClientContext &context, TableFunctionInitInput &input) {
		auto &bind_data = input.bind_data->Cast<IcebergRefsBindData>();
		auto global_state = make_uniq<IcebergRefsGlobalState>();
		global_state->refs = bind_data.metadata->GetRefs();
		return std::move(global_state);
	}

	vector<pair<string, rest_api_objects::SnapshotReference>> refs;
	//! Position in the list of refs
	idx_t offset = 0;
};

static unique_ptr<FunctionData> IcebergRefsBind(ClientContext &context, TableFunctionBindInput &input,
                                                vector<LogicalType> &return_types, vector<Identifier> &names) {
	IcebergOptions options(input.named_parameters);
	auto input_string = input.inputs[0].ToString();
	auto bind_data = make_uniq<IcebergRefsBindData>();
	bind_data->metadata = std::move(IcebergUtils::ResolveTableMetadata(context, input_string, options).metadata);

	IcebergRefColumns::Add(names, return_types);

	return std::move(bind_data);
}

static void IcebergRefsFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &global_state = data.global_state->Cast<IcebergRefsGlobalState>();

	idx_t out = 0;
	while (global_state.offset < global_state.refs.size() && out < STANDARD_VECTOR_SIZE) {
		auto &entry = global_state.refs[global_state.offset++];
		IcebergRefColumns::Write(output, out, entry.first, entry.second);
		out++;
	}
	output.SetChildCardinality(out);
}

TableFunctionSet IcebergFunctions::GetIcebergRefsFunction() {
	TableFunctionSet function_set("iceberg_refs");
	TableFunction table_function(FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
	                             IcebergRefsFunction, IcebergRefsBind, IcebergRefsGlobalState::Init);
	table_function.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("metadata_compression_codec", LogicalType::VARCHAR)
		    .Add("version", LogicalType::ANY)
		    .Add("version_name_format", LogicalType::VARCHAR);
	});
	function_set.AddFunction(table_function);
	return function_set;
}

} // namespace duckdb
