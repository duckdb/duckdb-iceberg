#pragma once

#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "duckdb/common/types.hpp"
#include "core/metadata/iceberg_file_identity.hpp"
#include "duckdb/common/unordered_map.hpp"

#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "rest_catalog/objects/plan_table_scan_request.hpp"
#include "rest_catalog/objects/storage_credential.hpp"
#include "catalog/iceberg_catalog_types.hpp"

namespace duckdb {

class ClientContext;
class IcebergCatalog;
struct IcebergTable;

struct IcebergServerSideScanPlan {
	vector<IcebergManifestListEntry> data_manifests;
	vector<IcebergManifestListEntry> delete_manifests;
	//! data-file path -> file identities explicitly referenced by its FileScanTask.
	unordered_map<string, unordered_set<IcebergFileIdentity, IcebergFileIdentityHash>> delete_files_by_data_file;
	vector<IcebergStorageCredential> storage_credentials;
	optional<string> plan_id;
};

class IcebergServerSideScanPlanning {
public:
	static constexpr const char *PLAN_ENDPOINT = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan";
	static constexpr const char *FETCH_ENDPOINT =
	    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}";
	static constexpr const char *CANCEL_ENDPOINT =
	    "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}";
	static constexpr const char *TASKS_ENDPOINT = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks";
	static constexpr const char *CREDENTIALS_ENDPOINT =
	    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials";

	//! Returns false only when the server explicitly declines planning with HTTP 406.
	static bool Plan(ClientContext &context, IcebergTable &table_info, rest_api_objects::PlanTableScanRequest request,
	                 IcebergServerSideScanPlan &result);
};

} // namespace duckdb
