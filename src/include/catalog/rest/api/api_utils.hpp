//===----------------------------------------------------------------------===//
//                         DuckDB
//
// api_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "catalog/rest/iceberg_rest_options.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/http_util.hpp"

#include "catalog/rest/api/url_utils.hpp"
#include "catalog/rest/storage/aws.hpp"
#include "catalog/rest/storage/iceberg_authorization.hpp"
#include "catalog/iceberg_attach.hpp"

namespace duckdb {

class APIUtils {
public:
	static const string ACCESS_DELEGATION_HEADER;
	static void AddAccessDelegationHeader(HTTPHeaders &headers, IRCAccessDelegationMode mode);
	//! Iceberg requests do not go through the file system api, so httpfs is not autoloaded for them
	static void LoadHttpfs(ClientContext &context);
	static unique_ptr<HTTPResponse> Request(RequestType request_type, ClientContext &context,
	                                        const IRCEndpointBuilder &endpoint_builder, HTTPHeaders &headers,
	                                        const string &data);
};

} // namespace duckdb
