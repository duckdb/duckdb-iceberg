#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/common/http_util.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"

#include "function/iceberg_functions.hpp"
#include "common/iceberg_utils.hpp"
#include "catalog/iceberg_catalog_backend.hpp"
#include "catalog/iceberg_metadata_committer.hpp"
#include "catalog/rest/api/catalog_api.hpp"
#include "catalog/rest/api/catalog_utils.hpp"
#include "catalog/rest/api/url_utils.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "rest_catalog/objects/list.hpp"
#include "rest_catalog/objects/load_view_result.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/map_vector.hpp"

namespace duckdb {

//! Table function `iceberg_view_metadata('catalog.schema.view')` — returns the raw result of a
//! LoadView REST call, mirroring `iceberg_load_table_response` for tables. Useful for discovering
//! views on a REST catalog, including views written in a SQL dialect DuckDB can't parse.
struct IcebergViewMetadataBindData : public TableFunctionData {
	IcebergCatalog &ic_catalog;
	IcebergSchemaEntry &ic_schema;
	string view_name;

	IcebergViewMetadataBindData(IcebergCatalog &ic_catalog, IcebergSchemaEntry &ic_schema, string view_name)
	    : ic_catalog(ic_catalog), ic_schema(ic_schema), view_name(std::move(view_name)) {
	}
};

struct IcebergViewMetadataGlobalState : public GlobalTableFunctionState {
	bool done = false;

	static unique_ptr<GlobalTableFunctionState> Init(ClientContext &context, TableFunctionInitInput &input) {
		return make_uniq<IcebergViewMetadataGlobalState>();
	}
};

static unique_ptr<HTTPResponse> MakeRequest(ClientContext &context, const IcebergViewMetadataBindData &bind_data) {
	auto &ic_catalog = bind_data.ic_catalog;
	auto &ic_schema = bind_data.ic_schema;

	auto url_builder = ic_catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(ic_catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(
	    IRCPathComponent::NamespaceComponent(ic_schema.namespace_items, ic_catalog.namespace_separator));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("views"));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent(bind_data.view_name));

	HTTPHeaders headers(*context.db);
	unique_ptr<HTTPResponse> response =
	    ic_catalog.auth_handler->Request(RequestType::GET_REQUEST, context, url_builder, headers);
	if (!response->Success()) {
		throw IOException("GET request to '%s' failed with status %s: %s", url_builder.GetURLEncoded(),
		                  EnumUtil::ToString(response->status), response->body);
	}
	return response;
}

static unique_ptr<FunctionData> IcebergViewMetadataBind(ClientContext &context, TableFunctionBindInput &input,
                                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto input_string = input.inputs[0].ToString();
	auto catalog_entry =
	    IcebergUtils::GetCatalogEntry(context, CatalogType::VIEW_ENTRY, input_string, OnEntryNotFound::THROW_EXCEPTION);

	if (catalog_entry->type != CatalogType::VIEW_ENTRY) {
		throw InvalidInputException("'%s' is not a view", input_string);
	}
	auto &view_entry = catalog_entry->Cast<ViewCatalogEntry>();
	auto &view_catalog = view_entry.ParentCatalog();
	if (view_catalog.GetCatalogType() != "iceberg") {
		throw InvalidInputException("View '%s' is not in an Iceberg REST catalog", input_string);
	}

	auto &ic_catalog = view_catalog.Cast<IcebergCatalog>();
	auto &ic_schema = view_entry.schema.Cast<IcebergSchemaEntry>();

	auto ret = make_uniq<IcebergViewMetadataBindData>(ic_catalog, ic_schema, view_entry.name.GetIdentifierName());

	// metadata_location
	names.push_back("metadata_location");
	return_types.push_back(LogicalType::VARCHAR);

	// metadata (JSON -> VARIANT)
	names.push_back("metadata");
	return_types.push_back(LogicalType::VARIANT());

	// config
	names.push_back("config");
	return_types.push_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR));

	// request_url
	names.push_back("request_url");
	return_types.push_back(LogicalType::VARCHAR);

	return std::move(ret);
}

static void OutputMap(const case_insensitive_map_t<string> &config, Vector &config_vec) {
	auto config_count = config.size();
	ListVector::Reserve(config_vec, config_count);
	auto &config_key_vec = MapVector::GetKeys(config_vec);
	auto &config_val_vec = MapVector::GetValues(config_vec);
	idx_t config_idx = 0;
	for (auto &kv : config) {
		FlatVector::GetDataMutable<string_t>(config_key_vec)[config_idx] =
		    StringVector::AddString(config_key_vec, kv.first);
		FlatVector::GetDataMutable<string_t>(config_val_vec)[config_idx] =
		    StringVector::AddString(config_val_vec, kv.second);
		config_idx++;
	}
	ListVector::SetListSize(config_vec, config_count);
	auto &config_list_data = FlatVector::GetDataMutable<list_entry_t>(config_vec)[0];
	config_list_data.offset = 0;
	config_list_data.length = config_count;
}

static void IcebergViewMetadataFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<IcebergViewMetadataBindData>();
	auto &global_state = data.global_state->Cast<IcebergViewMetadataGlobalState>();

	if (global_state.done) {
		return;
	}
	global_state.done = true;

	rest_api_objects::LoadViewResult load_result;
	string metadata_json;
	string request_url;

	if (bind_data.ic_catalog.attach_options.catalog_type == IcebergCatalogType::JDBC) {
		auto view_res = bind_data.ic_catalog.GetBackend().LoadView(context, bind_data.ic_schema.namespace_items,
		                                                           bind_data.view_name);
		if (view_res.error_) {
			throw IOException("LoadView failed with status %s: %s", EnumUtil::ToString(view_res.status_),
			                  view_res.error_->_error.message);
		}
		load_result = view_res.result_->Copy();
		metadata_json = IcebergMetadataCommitter::SerializeViewMetadata(load_result.metadata);
		request_url = bind_data.ic_catalog.GetBackend().GetEndpointDescription();
	} else {
		auto response = MakeRequest(context, bind_data);
		auto doc = ICUtils::APIResultToDoc(response->body);
		auto root = doc->GetRoot();
		load_result = rest_api_objects::LoadViewResult::FromJSON(root);
		auto metadata_val = root.GetMember("metadata");
		if (metadata_val.IsValid()) {
			metadata_json = metadata_val.ToString();
		}
		request_url = response->url;
	}

	output.SetChildCardinality(1);

	// metadata_location
	auto &metadata_location_vector = output.data[0];
	FlatVector::GetDataMutable<string_t>(metadata_location_vector)[0] =
	    StringVector::AddString(metadata_location_vector, load_result.metadata_location);

	// metadata (VARIANT)
	auto &metadata_vector = output.data[1];
	if (!metadata_json.empty()) {
		Vector json_vec(LogicalType::JSON(), 1);
		FlatVector::GetDataMutable<string_t>(json_vec)[0] = StringVector::AddString(json_vec, metadata_json);
		VectorOperations::Cast(context, json_vec, metadata_vector, 1);
	}

	// config MAP(VARCHAR, VARCHAR)
	auto &config_vector = output.data[2];
	if (load_result.config) {
		OutputMap(*load_result.config, config_vector);
	} else {
		FlatVector::ValidityMutable(config_vector).SetInvalid(0);
	}

	// request_url
	auto &request_endpoint_vector = output.data[3];
	FlatVector::GetDataMutable<string_t>(request_endpoint_vector)[0] =
	    StringVector::AddString(request_endpoint_vector, request_url);
}

TableFunctionSet IcebergFunctions::GetIcebergViewMetadataFunction() {
	TableFunctionSet function_set("iceberg_view_metadata");

	auto fun = TableFunction({LogicalType::VARCHAR}, IcebergViewMetadataFunction, IcebergViewMetadataBind,
	                         IcebergViewMetadataGlobalState::Init);
	function_set.AddFunction(fun);

	return function_set;
}

} // namespace duckdb
