#pragma once

#include "duckdb/common/http_util.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/main/client_context.hpp"
#include "catalog/rest/storage/iceberg_authorization.hpp"

namespace duckdb {

//! A SigV4-signed request to an AWS-hosted Iceberg REST catalog. The request is composed here, signed with
//! HTTPUtil::CreateSignatureV4 and sent over duckdb's HTTPUtil, so this needs nothing from aws-sdk-cpp.
class AWSInput {
public:
	unique_ptr<HTTPResponse> Request(RequestType request_type, ClientContext &context, HTTPHeaders &headers,
	                                 const string &data);
	//! The headers to send with this request: the signed headers and the Authorization header holding their
	//! SigV4 signature. Of 'headers', only Content-Type and X-Iceberg-Access-Delegation are signed and forwarded.
	HTTPHeaders SignRequest(RequestType request_type, ClientContext &context, HTTPHeaders &headers,
	                        const string &data) const;

	//! SigV4 encodes the wire path again, preserving path separators. An empty path signs as "/".
	string CanonicalPath() const;
	//! The HTTP path follows the AWS SDK's default encoding, leaving $ & , : = @ unescaped.
	//! With no segments the URL has no path.
	string WirePath() const;
	//! "" when there are no parameters, otherwise "?k=v&k2=v2" in insertion order. Callers must
	//! add parameters in the order SigV4 signs them; nothing sorts them here. Both the wire URL
	//! and the canonical request use this same string, as they did with the SDK.
	string QueryString() const;
	//! The URL to send to: scheme, authority, wire path, query string.
	string URL() const;

public:
	//! The scheme to use for this request, defaults to HTTPS
	bool use_https = true;
	string authority;
	vector<string> path_segments;
	vector<std::pair<string, string>> query_string_parameters;

	//! Provider credentials
	string key_id;
	string secret;
	string session_token;
	//! Signer input
	string service;
	string region;
};

} // namespace duckdb
