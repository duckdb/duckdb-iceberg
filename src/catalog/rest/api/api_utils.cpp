#include "catalog/rest/api/api_utils.hpp"
#include "common/iceberg_metadata_reservation.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/http_util.hpp"
#include "duckdb/common/http_transport_manager.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/common/exception/http_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace duckdb {

const string APIUtils::ACCESS_DELEGATION_HEADER = "X-Iceberg-Access-Delegation";

void APIUtils::AddAccessDelegationHeader(HTTPHeaders &headers, IRCAccessDelegationMode mode) {
	if (mode == IRCAccessDelegationMode::VENDED_CREDENTIALS) {
		headers.Insert(ACCESS_DELEGATION_HEADER, "vended-credentials");
	}
}

void APIUtils::LoadHttpfs(ClientContext &context) {
	if (!context.db.get()) {
		throw InvalidConfigurationException("Context does not have database instance when loading Httpfs in Iceberg");
	}
	ExtensionHelper::AutoLoadExtension(*context.db, "httpfs");
	if (!context.db->ExtensionIsLoaded("httpfs")) {
		throw MissingExtensionException("The iceberg extension requires the httpfs extension to be loaded!");
	}
}

unique_ptr<HTTPResponse> APIUtils::Request(RequestType request_type, ClientContext &context,
                                           const IRCEndpointBuilder &endpoint_builder, HTTPHeaders &headers,
                                           const string &data, optional_ptr<IcebergMetadataReservation> body_memory) {
	LoadHttpfs(context);
	return Send(request_type, context, AddHttpHostIfMissing(endpoint_builder.GetURLEncoded()), headers, data,
	            body_memory);
}

// The HTTP providers stream successful GETs through the callbacks. Some providers buffer error
// responses (and test transports can return an already assembled body), so retain those as supplied.
static unique_ptr<HTTPResponse> GetMetadata(HTTPTransportManager::Session &session, const string &url,
                                            HTTPHeaders &headers, IcebergMetadataReservation &memory) {
	auto transfer = memory.EmptyLike();
	string body;
	auto on_response = [&](const HTTPResponse &) {
		// A transport retry starts a new response, possibly after a partial body.
		body.clear();
		return true;
	};
	auto on_content = [&](const_data_ptr_t data, idx_t length) {
		if (length > body.max_size() - body.size()) {
			throw OutOfMemoryException("Iceberg table response exceeds the maximum string size");
		}
		auto needed = body.size() + length;
		if (needed > body.capacity()) {
			// Both string buffers are live while reserve copies the old contents.
			auto capacity = MaxValue<idx_t>(needed, MinValue<idx_t>(body.max_size(), body.capacity() * 2));
			transfer.Grow(capacity + 1);
			body.reserve(capacity);
			transfer.Resize(body.capacity() + 1);
		}
		body.append(const_char_ptr_cast(data), length);
		return true;
	};
	GetRequestInfo request(url, headers, session.Parameters(), on_response, on_content);
	auto response = session.Request(request);
	if (response->body.empty()) {
		response->body = std::move(body);
	} else {
		transfer.Grow(response->body.capacity() + 1);
		string().swap(body);
	}
	transfer.Resize(response->body.capacity() + 1);
	memory.Merge(std::move(transfer));
	return response;
}

unique_ptr<HTTPResponse> APIUtils::Send(RequestType request_type, ClientContext &context, const string &request_url,
                                        HTTPHeaders &headers, const string &data,
                                        optional_ptr<IcebergMetadataReservation> body_memory) {
	auto &db = DatabaseInstance::GetDatabase(context);
	if (body_memory) {
		body_memory->Resize(0);
	}
	auto session = db.config.GetHTTPTransportManager().CreateSession(context, request_url);
	auto &params = session.Parameters();

	switch (request_type) {
	case RequestType::GET_REQUEST: {
		if (body_memory) {
			return GetMetadata(session, request_url, headers, *body_memory);
		}
		GetRequestInfo get_request(request_url, headers, params, nullptr, nullptr);
		return session.Request(get_request);
	}
	case RequestType::DELETE_REQUEST: {
		DeleteRequestInfo delete_request(request_url, headers, params);
		return session.Request(delete_request);
	}
	case RequestType::POST_REQUEST: {
		PostRequestInfo post_request(request_url, headers, params, reinterpret_cast<const_data_ptr_t>(data.data()),
		                             data.size());
		auto response = session.Request(post_request);
		// The pinned POST transport exposes its response only after the request completes.
		if (body_memory) {
			body_memory->Resize(post_request.buffer_out.capacity() + 1);
		}
		response->body = std::move(post_request.buffer_out);
		return response;
	}
	case RequestType::HEAD_REQUEST: {
		HeadRequestInfo head_request(request_url, headers, params);
		return session.Request(head_request);
	}
	default:
		throw NotImplementedException("Cannot make request of type %s", EnumUtil::ToString(request_type));
	}
}

} // namespace duckdb
