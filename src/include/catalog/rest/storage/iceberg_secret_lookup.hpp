#pragma once

#include "duckdb/main/secret/secret_manager.hpp"

namespace duckdb {

struct IcebergSecretLookup {
	static unique_ptr<SecretEntry> GetStorageSecret(ClientContext &context, const string &secret_name);
	static unique_ptr<SecretEntry> GetIcebergSecret(ClientContext &context, const string &secret_name);
	static unique_ptr<SecretEntry> GetHTTPSecret(ClientContext &context, const string &secret_name);
};

} // namespace duckdb
