#pragma once

#include "catalog/rest/storage/iceberg_authorization.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/thread_annotation.hpp"

namespace duckdb {

enum class OAuth2GrantType : uint8_t { CLIENT_CREDENTIALS, REFRESH_TOKEN };

struct OAuth2Credentials {
	explicit OAuth2Credentials(OAuth2GrantType grant_type) : grant_type(grant_type) {
	}
	virtual ~OAuth2Credentials() = default;

	template <class TARGET>
	const TARGET &Cast() const {
		if (grant_type != TARGET::GRANT_TYPE) {
			throw InternalException("OAuth2 credentials grant type mismatch");
		}
		return static_cast<const TARGET &>(*this);
	}

	const OAuth2GrantType grant_type;

	//! Optional user-supplied headers to forward to the OAuth2 token endpoint
	//! (e.g. `Polaris-Realm` for multi-tenant Polaris catalogs, see issue #978).
	unordered_map<string, string> extra_http_headers;
};

struct ClientCredentials : public OAuth2Credentials {
	static constexpr auto GRANT_TYPE = OAuth2GrantType::CLIENT_CREDENTIALS;

	ClientCredentials(const string &client_id, const string &client_secret)
	    : OAuth2Credentials(GRANT_TYPE), client_id(client_id), client_secret(client_secret) {
	}

	const string client_id;
	const string client_secret;
};

struct RefreshTokenCredentials : public OAuth2Credentials {
	static constexpr auto GRANT_TYPE = OAuth2GrantType::REFRESH_TOKEN;

	RefreshTokenCredentials(const ClientCredentials &client_credentials, const string &refresh_token)
	    : OAuth2Credentials(GRANT_TYPE), client_credentials(client_credentials), refresh_token(refresh_token) {
	}

	//! Required client authentication for the supported refresh-token flow.
	const ClientCredentials client_credentials;
	const string refresh_token;
};

class OAuth2Authorization : public IcebergAuthorization {
public:
	static constexpr const IcebergAuthorizationType TYPE = IcebergAuthorizationType::OAUTH2;

public:
	OAuth2Authorization(AttachedDatabase &db);
	OAuth2Authorization(AttachedDatabase &db, unique_ptr<const OAuth2Credentials> credentials, const string &uri,
	                    const string &scope);

public:
	static unique_ptr<OAuth2Authorization>
	FromAttachOptions(AttachedDatabase &db, ClientContext &context, IcebergAttachOptions &input,
	                  optional_ptr<unordered_map<string, Value>> client_options = nullptr);
	unique_ptr<HTTPResponse> Request(RequestType request_type, ClientContext &context,
	                                 const IRCEndpointBuilder &endpoint_builder, HTTPHeaders &headers,
	                                 const string &data = "") override DUCKDB_EXCLUDES(token_mutex);
	static string GetToken(ClientContext &context, const OAuth2Credentials &credentials, const string &uri,
	                       const string &scope);
	static void SetCatalogSecretParameters(CreateSecretFunction &function);
	static unique_ptr<BaseSecret> CreateCatalogSecretFunction(ClientContext &context, CreateSecretInput &input);

public:
	//! OAuth2 configuration (set during construction, immutable after that)
	const string uri;
	const string scope;

private:
	//! Token state and grant credentials (protected by token_mutex)
	string token DUCKDB_GUARDED_BY(token_mutex);
	//! Null for a token-only configuration; credential values may be empty.
	unique_ptr<const OAuth2Credentials> credentials DUCKDB_GUARDED_BY(token_mutex);
	//! Set when 'secret' names a secret of another type that holds a bearer 'token', such as a duckdb-azure
	//! secret created with EXPORT_TOKEN true. The token is read from that secret, and refreshed by re-creating the
	//! secret from its 'refresh_info' instead of calling an OAuth2 token endpoint.
	string token_secret DUCKDB_GUARDED_BY(token_mutex);
	//! Whether 'token_secret' has a 'refresh_info' to re-create it from
	bool token_secret_refreshable DUCKDB_GUARDED_BY(token_mutex) = false;
	//! When the token of 'token_secret' expires (epoch seconds), 0 if the secret does not say
	int64_t token_secret_expires_at DUCKDB_GUARDED_BY(token_mutex) = 0;
	int64_t token_expires_at DUCKDB_GUARDED_BY(token_mutex) = 0;
	int32_t last_expires_in DUCKDB_GUARDED_BY(token_mutex) = 0;

	//! Read the token and expiry of 'token_secret' and return its entry (caller must hold token_mutex)
	unique_ptr<SecretEntry> LoadTokenSecretUnlocked(ClientContext &context) DUCKDB_REQUIRES(token_mutex);
	//! Re-create 'token_secret' from its 'refresh_info', unless another catalog already did (caller must hold
	//! token_mutex)
	void RefreshTokenSecretUnlocked(ClientContext &context) DUCKDB_REQUIRES(token_mutex);
	//! RefreshTokenSecretUnlocked, except that a failure keeps the current token until it expires, and the refresh is
	//! tried again later (caller must hold token_mutex)
	void TryRefreshTokenSecretUnlocked(ClientContext &context) DUCKDB_REQUIRES(token_mutex);

	//! Helper to update token state from OAuth2 response.
	//! Caller must hold token_mutex, including during initialization.
	void UpdateTokenState(const string &new_token, int32_t expires_in, const string &new_refresh_token)
	    DUCKDB_REQUIRES(token_mutex);

	//! Internal methods -- caller must hold token_mutex
	bool IsTokenExpiredUnlocked(ClientContext &context) const DUCKDB_REQUIRES(token_mutex);
	bool CanRefreshUnlocked() const DUCKDB_REQUIRES(token_mutex);
	void RefreshAccessTokenUnlocked(ClientContext &context) DUCKDB_REQUIRES(token_mutex);

	//! Mutex to serialize token refresh. Held during check+refresh+copy, released before catalog I/O.
	//! At most one thread refreshes at a time; others queue and re-check expiry after acquiring.
	annotated_mutex token_mutex;
};

} // namespace duckdb
