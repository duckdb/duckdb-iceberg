#include "catalog/rest/storage/iceberg_secret_lookup.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

namespace duckdb {

unique_ptr<SecretEntry> IcebergSecretLookup::GetStorageSecret(ClientContext &context, const string &secret_name) {
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);

	vector<string> accepted_secret_types {"s3", "aws"};

	if (!secret_name.empty()) {
		auto secret_entry = context.db->GetSecretManager().GetSecretByName(transaction, secret_name);
		if (secret_entry) {
			auto secret_type = secret_entry->secret->GetType();
			auto matching_secret = std::find(accepted_secret_types.begin(), accepted_secret_types.end(), secret_type);
			if (matching_secret != accepted_secret_types.end()) {
				return secret_entry;
			}
			throw InvalidConfigurationException(
			    "Found a secret by the name of '%s', but it is not of an accepted type for a 'secret', "
			    "accepted types are: 's3' or 'aws', found %s",
			    secret_name, secret_type);
		}
		throw InvalidConfigurationException(
		    "No secret by the name of '%s' could be found, consider changing the 'secret'", secret_name);
	}

	// Check explicit defaults of both types before considering automatic fallback credentials.
	for (const auto &type : accepted_secret_types) {
		auto secret_entry =
		    context.db->GetSecretManager().GetSecretByName(transaction, StringUtil::Format("__default_%s", type));
		if (secret_entry) {
			return secret_entry;
		}
	}

	SecretMatch best_match;
	for (const auto &type : accepted_secret_types) {
		auto secret_match = context.db->GetSecretManager().LookupSecret(transaction, type + "://", type);
		if (!secret_match.HasMatch()) {
			//! Didn't result in a match at all
			continue;
		}
		if (secret_match.score < best_match.score) {
			//! Lower score, skip
			continue;
		}
		if (secret_match.score != best_match.score) {
			//! Higher score, replace the current best
			best_match = secret_match;
			continue;
		}
		if (secret_match.GetSecret().GetName() < best_match.GetSecret().GetName()) {
			best_match = secret_match;
		}
	}
	if (best_match.HasMatch()) {
		return std::move(best_match.secret_entry);
	}
	throw InvalidConfigurationException("Could not find a valid storage secret (s3 or aws)");
}

unique_ptr<SecretEntry> IcebergSecretLookup::GetIcebergSecret(ClientContext &context, const string &secret_name) {
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	unique_ptr<SecretEntry> secret_entry = nullptr;
	if (secret_name.empty()) {
		//! Try to find any secret with type 'iceberg'
		auto secret_match = context.db->GetSecretManager().LookupSecret(transaction, "", "iceberg");
		if (!secret_match.HasMatch()) {
			return nullptr;
		}
		secret_entry = std::move(secret_match.secret_entry);
	} else {
		secret_entry = context.db->GetSecretManager().GetSecretByName(transaction, secret_name);
	}
	return secret_entry;
}

unique_ptr<SecretEntry> IcebergSecretLookup::GetHTTPSecret(ClientContext &context, const string &secret_name) {
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	unique_ptr<SecretEntry> secret_entry = nullptr;

	if (!secret_name.empty()) {
		secret_entry = context.db->GetSecretManager().GetSecretByName(transaction, secret_name);
		if (!secret_entry) {
			throw InternalException("Secret '%s' not found", secret_name);
		}
		auto http_kv_secret = dynamic_cast<const KeyValueSecret &>(*secret_entry->secret);
		bool has_proxy = !http_kv_secret.TryGetValue("http_proxy").IsNull();
		if (has_proxy) {
			return secret_entry;
		}
	}
	auto secret_match = context.db->GetSecretManager().LookupSecret(transaction, "", "http");
	if (!secret_match.HasMatch()) {
		return nullptr;
	}
	secret_entry = std::move(secret_match.secret_entry);
	return secret_entry;
}

} // namespace duckdb
