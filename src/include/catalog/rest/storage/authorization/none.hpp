#pragma once

#include "catalog/rest/storage/iceberg_authorization.hpp"

namespace duckdb {

class IcebergMetadataReservation;

class NoneAuthorization : public IcebergAuthorization {
public:
	static constexpr const IcebergAuthorizationType TYPE = IcebergAuthorizationType::NONE;

public:
	NoneAuthorization(AttachedDatabase &db);

public:
	static unique_ptr<IcebergAuthorization> FromAttachOptions(AttachedDatabase &db, IcebergAttachOptions &input);
	unique_ptr<HTTPResponse> Request(RequestType request_type, ClientContext &context,
	                                 const IRCEndpointBuilder &endpoint_builder, HTTPHeaders &headers,
	                                 const string &data = "",
	                                 optional_ptr<IcebergMetadataReservation> body_memory = nullptr) override;
};

} // namespace duckdb
