#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/exception/http_exception.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/types/string.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/parser/column_definition.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/file_system.hpp"

#include "iceberg_logging.hpp"

#include "catalog/rest/api/catalog_api.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/storage/iceberg_authorization.hpp"
#include "catalog/rest/storage/authorization/oauth2.hpp"
#include "catalog/rest/storage/authorization/sigv4.hpp"
#include "catalog/rest/storage/authorization/none.hpp"
#include "catalog/rest/storage/authorization/sigv4_utils.hpp"
#include "catalog/rest/storage/iceberg_table_secret_provider.hpp"
#include "core/expression/iceberg_transform.hpp"
#include "common/iceberg_utils.hpp"
#include "iceberg_options.hpp"
#include "catalog/rest/iceberg_file_credentials.hpp"

#include <algorithm>
#include <climits>

namespace duckdb {

const string &IcebergTable::BaseFilePath() const {
	return GetMetadata().location;
}

void IcebergTable::VerifyReadEncryptionSupported() const {
	for (auto &sse_type : GetS3EncryptionTypes()) {
		if (StringUtil::CIEquals(sse_type, "custom")) {
			throw NotImplementedException("Cannot read Iceberg table '%s': the catalog requests S3 server-side "
			                              "encryption with 's3.sse.type'='%s'",
			                              name, sse_type);
		}
	}
}

void IcebergTable::VerifyWriteSupported(int32_t max_version) const {
	GetMetadata().RequireWritableVersion(max_version);
	for (auto &sse_type : GetS3EncryptionTypes()) {
		if (!StringUtil::CIEquals(sse_type, "none")) {
			throw NotImplementedException("Cannot write to Iceberg table '%s': the catalog requests S3 server-side "
			                              "encryption with 's3.sse.type'='%s'",
			                              name, sse_type);
		}
	}
}

vector<string> IcebergTable::GetS3EncryptionTypes() const {
	vector<string> sse_types;
	if (DetectStorageType(GetMetadata().GetLocation()) != "s3") {
		return sse_types;
	}
	// table config overrides the catalog config, and each storage credential overrides both.
	static const string SSE_TYPE = "s3.sse.type";
	auto it = config.find(SSE_TYPE);
	if (it != config.end()) {
		sse_types.push_back(it->second);
	} else {
		auto catalog_it = catalog.catalog_properties.find(SSE_TYPE);
		if (catalog_it != catalog.catalog_properties.end()) {
			sse_types.push_back(catalog_it->second);
		}
	}
	for (auto &credential : storage_credentials) {
		auto credential_it = credential.config.find(SSE_TYPE);
		if (credential_it != credential.config.end()) {
			sse_types.push_back(credential_it->second);
		}
	}
	return sse_types;
}

static void ParseGCSConfigOptions(const case_insensitive_map_t<string> &config,
                                  case_insensitive_map_t<Value> &options) {
	// Parse GCS-specific configuration.
	auto token_it = config.find("gcs.oauth2.token");
	if (token_it != config.end()) {
		options["bearer_token"] = token_it->second;
	}
}

static void ParseAzureConfigOptions(const case_insensitive_map_t<string> &config,
                                    case_insensitive_map_t<Value> &options) {
	static const string ADLS_SAS_TOKEN_PREFIX = "adls.sas-token.";

	for (auto &entry : config) {
		// SAS token config format is e.g. {adls.sas-token.<account-name>.dfs.core.windows.net, <token>}
		if (StringUtil::StartsWith(entry.first, ADLS_SAS_TOKEN_PREFIX)) {
			string host = entry.first.substr(ADLS_SAS_TOKEN_PREFIX.length());
			// Extract account name
			auto dot_pos = StringUtil::Find(host, ".");
			string account_name = dot_pos.IsValid() ? host.substr(0, dot_pos.GetIndex()) : host;

			if (!account_name.empty() && !entry.second.empty()) {
				options["account_name"] = account_name;
				string connection_string =
				    StringUtil::Format("AccountName=%s;SharedAccessSignature=%s", account_name, entry.second);
				// The host is <account-name>.<service>.<endpoint-suffix>, and the suffix is not always
				// core.windows.net (e.g. OneLake vends adls.sas-token.onelake.dfs.fabric.microsoft.com).
				// The Azure SDK defaults to core.windows.net unless EndpointSuffix is set explicitly.
				if (dot_pos.IsValid()) {
					auto suffix_pos = host.find('.', dot_pos.GetIndex() + 1);
					if (suffix_pos != string::npos && suffix_pos + 1 < host.size()) {
						connection_string += ";EndpointSuffix=" + host.substr(suffix_pos + 1);
					}
				}
				options["connection_string"] = connection_string;

				// For now, only process the first {storage account, token} pair we find in the config
				return;
			}
		}
	}
}

static void ParseS3ConfigOptions(const case_insensitive_map_t<string> &config, case_insensitive_map_t<Value> &options) {
	// Set of recognized S3 config parameters and the duckdb secret option that matches it.
	static const case_insensitive_map_t<string> config_to_option = {{"s3.access-key-id", "key_id"},
	                                                                {"s3.secret-access-key", "secret"},
	                                                                {"s3.session-token", "session_token"},
	                                                                {"s3.session-token-expires-at-ms", "expires_at"},
	                                                                {"s3.region", "region"},
	                                                                {"region", "region"},
	                                                                {"client.region", "region"},
	                                                                {"s3.endpoint", "endpoint"}};

	for (auto &entry : config) {
		auto it = config_to_option.find(entry.first);
		if (it != config_to_option.end()) {
			options[it->second] = entry.second;
		}
	}
}
string RetrieveRegion(DBConfig &db_config) {
	char *retrieved_region = std::getenv("AWS_REGION");
	if (retrieved_region) {
		return string(retrieved_region);
	}
	retrieved_region = std::getenv("AWS_DEFAULT_REGION");
	if (retrieved_region) {
		return string(retrieved_region);
	}

	Value region_value;
	if (db_config.TryGetCurrentSetting("s3_region", region_value)) {
		return region_value.ToString();
	}

	return "";
}
static void ParseConfigOptions(const case_insensitive_map_t<string> &config, case_insensitive_map_t<Value> &options,
                               ClientContext &context, const string &storage_type = "s3") {
	if (config.empty()) {
		return;
	}

	// Parse storage-specific config options
	if (storage_type == "gcs") {
		ParseGCSConfigOptions(config, options);
	} else if (storage_type == "azure") {
		ParseAzureConfigOptions(config, options);
	} else {
		// Default to S3 parsing for backward compatibility
		ParseS3ConfigOptions(config, options);

		if (options.find("region") == options.end()) {
			const string region = RetrieveRegion(DBConfig::GetConfig(context));

			if (region.empty()) {
				throw InvalidConfigurationException(
				    "No region was provided via the vended credentials, and no region could be found via "
				    "environment variables. Please provide a default_region for the Iceberg Catalog when attaching");
			}
			options["region"] = Value(region);
		}
	}

	auto it = config.find("s3.path-style-access");
	if (it != config.end()) {
		bool path_style;
		if (it->second == "true") {
			path_style = true;
		} else if (it->second == "false") {
			path_style = false;
		} else {
			throw InvalidInputException("Unexpected value ('%s') for 's3.path-style-access' in 'config' property",
			                            it->second);
		}

		// path-style access only changes where the bucket name goes in the URL; the endpoint's scheme decides ssl.
		if (path_style) {
			options["url_style"] = "path";
		}
	}

	auto endpoint_it = options.find("endpoint");
	if (endpoint_it == options.end()) {
		return;
	}
	auto endpoint = endpoint_it->second.ToString();
	if (StringUtil::StartsWith(endpoint, "http://")) {
		endpoint = endpoint.substr(7, string::npos);
		// an endpoint with http:// doesn't use ssl.
		options["use_ssl"] = Value(false);
	}
	if (StringUtil::StartsWith(endpoint, "https://")) {
		endpoint = endpoint.substr(8, string::npos);
		// if there is an endpoint and the endpoiont has https, use ssl.
		options["use_ssl"] = Value(true);
	}
	if (StringUtil::EndsWith(endpoint, "/")) {
		endpoint = endpoint.substr(0, endpoint.size() - 1);
	}
	endpoint_it->second = endpoint;
}

//! A vended secret is scoped to the table, so DuckDB uses it for the table's files instead of the user's own S3 secret.
//! Copy the KMS key from the user's secret for this location, unless the vended options already set one.
static void AddUserKMSKeyId(ClientContext &context, const string &location, case_insensitive_map_t<Value> &options) {
	if (options.find("kms_key_id") != options.end()) {
		return;
	}
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	auto secret_match = SecretManager::Get(context).LookupSecret(transaction, location, "s3");
	if (!secret_match.HasMatch()) {
		return;
	}
	auto &kv_secret = dynamic_cast<const KeyValueSecret &>(*secret_match.secret_entry->secret);
	auto kms_key_id = kv_secret.TryGetValue("kms_key_id");
	if (!kms_key_id.IsNull()) {
		options["kms_key_id"] = kms_key_id;
	}
}

IRCAPITableCredentials IcebergTable::GetVendedCredentials(ClientContext &context) const {
	return GetVendedCredentials(context, storage_credentials);
}

static string CredentialLogTableName(ClientContext &context, const IcebergTable &table) {
	auto schema_path = StringUtil::Join(table.schema.namespace_items, IcebergSchemaEntry::NAMESPACE_DELIMITER,
	                                    [](const string &part) { return SQLQuotedIdentifier::ToString(part); });
	return IcebergLogType::Redact(context,
	                              StringUtil::Format("%s.%s.%s", table.catalog.GetName(), schema_path, table.name));
}

IRCAPITableCredentials
IcebergTable::GetVendedCredentials(ClientContext &context,
                                   const vector<rest_api_objects::StorageCredential> &storage_credentials,
                                   optional_ptr<const case_insensitive_map_t<string>> config_override) const {
	IRCAPITableCredentials result;
	auto schema_component = IRCPathComponent::NamespaceComponent(schema.namespace_items, catalog.namespace_separator);
	auto secret_base_name = UUID::ToString(UUID::GenerateRandomUUID());
	case_insensitive_map_t<Value> user_defaults;
	if (catalog.auth_handler->type == IcebergAuthorizationType::SIGV4) {
		auto &sigv4_auth = catalog.auth_handler->Cast<SIGV4Authorization>();
		auto catalog_credentials = IcebergCatalog::GetStorageSecret(context, sigv4_auth.secret);
		// start with the credentials needed for the catalog and overwrite information contained
		// in the vended credentials. We do it this way to maintain the region info from the catalog credentials
		if (catalog_credentials) {
			auto kv_secret = dynamic_cast<const KeyValueSecret &>(*catalog_credentials->secret);
			for (auto &option : kv_secret.secret_map) {
				// Ignore refresh info.
				// if the credentials are the same as for the catalog, then refreshing the catalog secret is enough
				// otherwise the vended credentials contain their own information for refreshing.
				if (option.first != "refresh_info" && option.first != "refresh" && option.first != "expiration_epoch") {
					user_defaults.emplace(option);
				}
			}
		}
		if (!sigv4_auth.sigv4_region.empty()) {
			user_defaults.emplace("region", Value(sigv4_auth.sigv4_region));
		}
	}
	if (!catalog.attach_options.default_region.empty()) {
		user_defaults["region"] = catalog.attach_options.default_region;
	}

	// Detect storage type from metadata location
	const auto &table_location = GetMetadata().GetLocation();
	string storage_type = DetectStorageType(table_location);
	auto log_table_name = CredentialLogTableName(context, *this);
	DUCKDB_LOG_DEBUG(
	    context, "Iceberg table '%s': preparing %llu storage credentials for storage type '%s' at location '%s'",
	    log_table_name, storage_credentials.size(), storage_type, IcebergLogType::Redact(context, table_location));

	// Mapping from config key to a duckdb secret option
	case_insensitive_map_t<Value> config_options;
	//! TODO: apply the 'defaults' retrieved from the /v1/config endpoint
	config_options.insert(user_defaults.begin(), user_defaults.end());
	ParseConfigOptions(config_override ? *config_override : config, config_options, context, storage_type);

	for (idx_t index = 0; index < storage_credentials.size(); index++) {
		auto &credential = storage_credentials[index];

		//! Legacy R2 catalogs vend "/" for a single credential, which cannot match an S3 URI.
		const bool use_table_scope = storage_credentials.size() == 1 && credential.prefix == "/";
		//! Only use credentials whose prefix matches the storage type (e.g. "s3"),
		//! matching Iceberg Java S3FileIO behavior: filter(c -> c.prefix().startsWith(ROOT_PREFIX))
		if (!use_table_scope && !CredentialMatchesStorageType(credential.prefix, storage_type)) {
			DUCKDB_LOG_DEBUG(context,
			                 "Iceberg table '%s': skipping credential %llu with prefix '%s' because it does not "
			                 "match storage type '%s'",
			                 log_table_name, index, IcebergLogType::Redact(context, credential.prefix), storage_type);
			continue;
		}

		CreateSecretInput create_secret_input;
		create_secret_input.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
		create_secret_input.persist_type = SecretPersistType::TRANSACTION;

		//! A bare scheme name would score below any secret scoped to the full "scheme://" prefix, so
		//! widen it to that prefix: it stays the least specific credential, as in Java's S3FileIO
		const string scope_prefix =
		    StringUtil::Contains(credential.prefix, "://") ? credential.prefix : credential.prefix + "://";
		if (use_table_scope) {
			create_secret_input.scope.push_back(table_location);
			DUCKDB_LOG_INFO(context,
			                "Iceberg table '%s': replacing singleton credential prefix '/' with table scope "
			                "'%s' for legacy R2 compatibility",
			                log_table_name, IcebergLogType::Redact(context, table_location));
		} else {
			create_secret_input.scope.push_back(scope_prefix);
			if (scope_prefix != credential.prefix) {
				DUCKDB_LOG_DEBUG(context, "Iceberg table '%s': normalizing bare credential prefix '%s' to scope '%s'",
				                 log_table_name, IcebergLogType::Redact(context, credential.prefix),
				                 IcebergLogType::Redact(context, scope_prefix));
			}
			//! For scheme aliases, preserve the credential's authority and path.
			auto table_scheme_end = table_location.find("://");
			if (table_scheme_end != string::npos) {
				auto table_scheme = table_location.substr(0, table_scheme_end + 3);
				if (!StringUtil::StartsWith(scope_prefix, table_scheme)) {
					auto credential_path = scope_prefix.substr(scope_prefix.find("://") + 3);
					create_secret_input.scope.push_back(table_scheme + credential_path);
					DUCKDB_LOG_DEBUG(context,
					                 "Iceberg table '%s': adding scheme-alias scope '%s' for credential prefix "
					                 "'%s', preserving its authority and path",
					                 log_table_name, IcebergLogType::Redact(context, create_secret_input.scope.back()),
					                 IcebergLogType::Redact(context, credential.prefix));
				}
			}
		}
		create_secret_input.name = Identifier(StringUtil::Format("%s__%d", secret_base_name, index));

		create_secret_input.type = Identifier(storage_type);
		create_secret_input.provider = "config";
		create_secret_input.options = config_options;

		if (IcebergTableSecretProvider::SupportsStorageType(storage_type)) {
			create_secret_input.provider = IcebergTableSecretProvider::Provider();
			create_secret_input.options["refresh_info"] = IcebergTableSecretProvider::MakeRefreshInfo(
			    catalog.GetName().GetIdentifierName(), schema.GetNamespaceKey(), name);
		}

		ParseConfigOptions(credential.config, create_secret_input.options, context, storage_type);
		if (storage_type == "s3") {
			AddUserKMSKeyId(context, table_location, create_secret_input.options);
		}
		//! TODO: apply the 'overrides' retrieved from the /v1/config endpoint
		DUCKDB_LOG_DEBUG(context,
		                 "Iceberg table '%s': credential %llu with prefix '%s' prepared as secret '%s' with "
		                 "scopes [%s]",
		                 log_table_name, index, IcebergLogType::Redact(context, credential.prefix),
		                 IcebergLogType::Redact(context, create_secret_input.name.GetIdentifierName()),
		                 IcebergLogType::Redact(context, create_secret_input.scope));
		result.storage_credentials.push_back(create_secret_input);
	}

	if (result.storage_credentials.empty() && !config_options.empty()) {
		//! Only create a secret out of the 'config' if there are no 'storage-credentials'
		DUCKDB_LOG_DEBUG(context,
		                 "Iceberg table '%s': no usable storage-credentials out of %llu received; falling back "
		                 "to config options",
		                 log_table_name, storage_credentials.size());
		result.config = make_uniq<CreateSecretInput>();
		auto &config = *result.config;
		config.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
		config.persist_type = SecretPersistType::TRANSACTION;

		//! TODO: apply the 'overrides' retrieved from the /v1/config endpoint
		config.options = config_options;
		if (storage_type == "s3") {
			AddUserKMSKeyId(context, table_location, config.options);
		}
		config.name = Identifier(secret_base_name);
		config.type = Identifier(storage_type);
		config.provider = "config";
		if (IcebergTableSecretProvider::SupportsStorageType(storage_type)) {
			config.provider = IcebergTableSecretProvider::Provider();
			config.options["refresh_info"] = IcebergTableSecretProvider::MakeRefreshInfo(
			    catalog.GetName().GetIdentifierName(), schema.GetNamespaceKey(), name);
		}
	} else if (result.storage_credentials.empty()) {
		DUCKDB_LOG_DEBUG(context, "Iceberg table '%s': no usable vended credentials or config options available",
		                 log_table_name);
	}

	return result;
}

bool IcebergTable::IsRenamed() const {
	return original_name != name;
}

optional_ptr<CatalogEntry> IcebergTable::CreateSchemaVersion(const IcebergTableSchema &table_schema) {
	CreateTableInfo info;
	info.SetTableName(Identifier(name));
	const auto &properties = GetMetadata().GetTableProperties();
	auto comment = properties.find("comment");
	if (comment != properties.end()) {
		info.comment = Value(comment->second);
	}
	for (auto &col : table_schema.columns) {
		LogicalIndex column_index(info.columns.LogicalColumnCount());
		info.columns.AddColumn(col->GetColumnDefinition());
		//! Expose required top-level fields as NOT NULL, so DESCRIBE, information_schema and duckdb_constraints()
		//! report them correctly. Required fields inside structs have no DuckDB constraint to map to.
		if (col->required) {
			info.constraints.push_back(make_uniq<NotNullConstraint>(column_index));
		}
	}

	auto table_entry = make_uniq<IcebergTableSchemaVersion>(*this, catalog, schema, info, table_schema.schema_id);
	if (!table_entry->internal) {
		table_entry->internal = schema.internal;
	}
	auto result = table_entry.get();
	if (result->name.empty()) {
		throw InternalException("IcebergTableSet::CreateEntry called with empty name");
	}

	schema_versions.emplace(table_schema.schema_id, std::move(table_entry));
	return result;
}

idx_t IcebergTable::GetMaxSchemaId() {
	idx_t max_schema_id = 0;
	if (schema_versions.empty()) {
		throw CatalogException("No schema versions found for table '%s.%s'", schema.GetNamespaceKey(), name);
	}
	for (auto &schema : schema_versions) {
		if (schema.first > max_schema_id) {
			max_schema_id = schema.first;
		}
	}
	return max_schema_id;
}

idx_t IcebergTable::GetNextPartitionSpecId() {
	idx_t max_partition_spec_id = GetMetadata().default_spec_id;
	for (auto &partition_spec : GetMetadata().GetPartitionSpecs()) {
		auto &partition_spec_id = partition_spec.first;
		if (partition_spec_id > max_partition_spec_id) {
			max_partition_spec_id = partition_spec_id;
		}
	}
	return max_partition_spec_id + 1;
}

idx_t IcebergTable::GetNextPartitionFieldId() const {
	idx_t next_partition_field_id = 1000;
	if (GetMetadata().HasLastPartitionId()) {
		next_partition_field_id = GetMetadata().GetLastPartitionFieldId() + 1;
	}
	// Include specs added in this transaction, which are not yet reflected in last-partition-id.
	for (auto &entry : GetMetadata().GetPartitionSpecs()) {
		for (auto &field : entry.second.fields) {
			next_partition_field_id = MaxValue<idx_t>(next_partition_field_id, field.partition_field_id + 1);
		}
	}
	return next_partition_field_id;
}

idx_t IcebergTable::GetNextSortOrderId() {
	idx_t max_sort_order_id = 0;
	if (GetMetadata().default_sort_order_id.IsValid()) {
		max_sort_order_id = GetMetadata().default_sort_order_id.GetIndex();
	}
	for (auto &sort_order : GetMetadata().GetSortOrderSpecs()) {
		auto &sort_order_id = sort_order.first;
		if (sort_order_id > max_sort_order_id) {
			max_sort_order_id = sort_order_id;
		}
	}
	return max_sort_order_id + 1;
}

optional<int64_t> IcebergTable::GetExistingSpecId(IcebergPartitionSpec &spec) {
	for (auto &existing_spec : GetMetadata().GetPartitionSpecs()) {
		if (spec.Equals(existing_spec.second)) {
			return existing_spec.first;
		}
	}
	return std::nullopt;
}

optional<int64_t> IcebergTable::GetExistingSortOrderId(IcebergSortOrder &spec) {
	for (auto &existing_sort_order : GetMetadata().GetSortOrderSpecs()) {
		if (spec.Equals(existing_sort_order.second)) {
			return existing_sort_order.first;
		}
	}
	return std::nullopt;
}

static void VerifyTransformSource(const ParsedExpression &key, const IcebergTransform &transform,
                                  const IcebergColumnDefinition &source, const char *operation) {
	if (!transform.CanTransform(source.type)) {
		throw InvalidInputException("Cannot %s by '%s': the %s transform doesn't accept %s columns", operation,
		                            key.ToString(), transform.RawType(), source.type.ToString());
	}
}

static IcebergPartitionSpec BuildPartitionSpecFields(const vector<unique_ptr<ParsedExpression>> &partition_keys,
                                                     const IcebergTableSchema &schema, int32_t spec_id,
                                                     idx_t base_partition_field_id) {
	IcebergPartitionSpec new_spec(spec_id);

	for (auto &key : partition_keys) {
		vector<reference<const IcebergColumnDefinition>> source_columns;
		auto transform = IcebergTransform::FromExpression(*key, schema, source_columns);
		if (source_columns.size() != 1) {
			throw InvalidInputException("Multi-argument transforms are not supported yet!");
		}
		VerifyTransformSource(*key, transform, source_columns[0].get(), "partition");
		auto source_id = source_columns[0].get().id;

		IcebergPartitionSpecField field;
		field.transform = transform;
		field.source_id = source_id;
		field.partition_field_id = base_partition_field_id + new_spec.fields.size();
		field.SetPartitionSpecFieldName(schema.GetFullColumnName(source_id));
		new_spec.fields.push_back(std::move(field));
	}
	return new_spec;
}

IcebergPartitionSpec IcebergTable::BuildPartitionSpec(const vector<unique_ptr<ParsedExpression>> &partition_keys,
                                                      const IcebergTableSchema &schema, int32_t spec_id,
                                                      idx_t base_partition_field_id) {
	auto new_spec = BuildPartitionSpecFields(partition_keys, schema, spec_id, base_partition_field_id);
	new_spec.FinalizeFieldNames(schema, base_partition_field_id);

	return new_spec;
}

IcebergSortOrder IcebergTable::BuildSortOrder(ClientContext &context, const vector<OrderByNode> &orders,
                                              const IcebergTableSchema &schema, int32_t sort_order_id) {
	IcebergSortOrder new_sort_order(sort_order_id);
	auto &config = DBConfig::GetConfig(context);

	for (auto &order : orders) {
		vector<reference<const IcebergColumnDefinition>> source_columns;
		auto transform = IcebergTransform::FromExpression(*order.expression, schema, source_columns);
		if (source_columns.size() != 1) {
			throw InvalidInputException("Multi-argument transforms are not supported yet!");
		}
		VerifyTransformSource(*order.expression, transform, source_columns[0].get(), "sort");
		auto source_id = source_columns[0].get().id;

		auto direction = config.ResolveOrder(context, order.type);
		auto null_order = config.ResolveNullOrder(context, direction, order.null_order);

		IcebergSortOrderField field;
		field.source_id = source_id;
		field.transform = transform;
		field.direction = direction == OrderType::ASCENDING ? "asc" : "desc";
		field.null_order = null_order == OrderByNullType::NULLS_FIRST ? "nulls-first" : "nulls-last";
		new_sort_order.fields.push_back(std::move(field));
	}
	return new_sort_order;
}

IcebergSortOrder IcebergTable::BuildSortOrder(ClientContext &context,
                                              const vector<unique_ptr<ParsedExpression>> &sort_keys,
                                              const IcebergTableSchema &schema, int32_t sort_order_id) {
	vector<OrderByNode> orders;
	orders.reserve(sort_keys.size());
	for (auto &key : sort_keys) {
		orders.emplace_back(OrderType::ORDER_DEFAULT, OrderByNullType::ORDER_DEFAULT, key->Copy());
	}
	return BuildSortOrder(context, orders, schema, sort_order_id);
}

static void PreserveV1PartitionFields(IcebergPartitionSpec &spec, const IcebergPartitionSpec &previous,
                                      const IcebergTableSchema &schema, idx_t next_field_id) {
	auto requested_fields = std::move(spec.fields);
	case_insensitive_set_t names;
	// A void partition field cannot share a name with a column in the replacement schema.
	for (auto &field : schema.GetFullNames()) {
		names.insert(field.second);
	}
	for (auto &field : requested_fields) {
		names.insert(field.GetPartitionSpecFieldName());
	}
	for (auto &field : previous.fields) {
		auto match = std::find_if(requested_fields.begin(), requested_fields.end(),
		                          [&](const IcebergPartitionSpecField &requested) { return field.Equals(requested); });
		if (match != requested_fields.end()) {
			match->partition_field_id = field.partition_field_id;
			spec.fields.push_back(std::move(*match));
			requested_fields.erase(match);
		} else {
			// V1 readers use positions. Keep the slot and its ID when the field is retired.
			auto retired = field;
			retired.transform = IcebergTransform("void");
			auto name = field.GetPartitionSpecFieldName();
			while (!names.insert(name).second) {
				name += "_" + to_string(field.partition_field_id);
			}
			retired.SetPartitionSpecFieldName(name);
			spec.fields.push_back(std::move(retired));
		}
	}
	// An older default spec can be shorter than the table's allocation history.
	if (!requested_fields.empty() && next_field_id != 1000 + spec.fields.size()) {
		throw InvalidInputException("Cannot extend this Iceberg V1 partition spec with sequential field IDs without "
		                            "reusing a previously assigned ID. Upgrade to format-version 2 or higher.");
	}
	for (auto &field : requested_fields) {
		field.partition_field_id = next_field_id++;
		spec.fields.push_back(std::move(field));
	}
}

void IcebergTable::SetPartitionedBy(IcebergTransaction &transaction,
                                    const vector<unique_ptr<ParsedExpression>> &partition_keys,
                                    const IcebergTableSchema &schema) {
	auto &metadata = GetMetadataMutable();
	const auto first_new_field_id = GetNextPartitionFieldId();
	auto next_partition_field_id = first_new_field_id;
	auto new_spec_id = static_cast<int32_t>(GetNextPartitionSpecId());

	auto new_spec = BuildPartitionSpecFields(partition_keys, schema, new_spec_id, first_new_field_id);
	// V2+ tracks partition field IDs across specs, allowing equivalent historical fields to reuse IDs.
	// V1 did not require explicit field IDs: they were assigned by position starting at 1000 in each spec.
	// Its evolution rules preserve positions (using void transforms for removed fields), so the reference
	// implementation does not recycle historical fields in V1.
	if (metadata.iceberg_version >= 2) {
		for (auto &field : new_spec.fields) {
			optional_ptr<const IcebergPartitionSpecField> existing_field;
			// Like Iceberg's BaseUpdatePartitionSpec.recycleOrCreatePartitionField, match the source
			// ID and complete transform (including parameters). SET PARTITIONED BY supplies no
			// explicit partition field name, so retain the historical name along with its ID.
			for (auto &entry : metadata.GetPartitionSpecs()) {
				for (auto &candidate : entry.second.fields) {
					if (candidate.Equals(field) &&
					    (!existing_field || candidate.partition_field_id < existing_field->partition_field_id)) {
						existing_field = candidate;
					}
				}
			}
			// Preserve active fields even when older writers assigned multiple IDs to the same transform.
			for (auto &candidate : metadata.GetLatestPartitionSpec().fields) {
				if (candidate.Equals(field)) {
					existing_field = candidate;
					break;
				}
			}
			if (existing_field) {
				field = *existing_field;
			} else {
				field.partition_field_id = next_partition_field_id++;
			}
		}
	}
	new_spec.FinalizeFieldNames(schema, first_new_field_id);
	if (metadata.iceberg_version == 1) {
		PreserveV1PartitionFields(new_spec, metadata.GetLatestPartitionSpec(), schema, first_new_field_id);
	}

	// if spec definition already exists in a previous spec definition, set it to that spec id
	// (some catalog may allow duplicate definitions, others not)
	auto existing_spec_id = GetExistingSpecId(new_spec);
	auto &transaction_data = GetOrCreateTransactionData(transaction);
	if (existing_spec_id) {
		metadata.default_spec_id = *existing_spec_id;
		transaction_data.TableSetDefaultSpec();
		return;
	}

	metadata.partition_specs.emplace(new_spec_id, std::move(new_spec));
	metadata.default_spec_id = new_spec_id;
	transaction_data.TableAddPartitionSpec();
	transaction_data.TableSetDefaultSpec();
}

void IcebergTable::SetSortedBy(IcebergTransaction &transaction, const vector<OrderByNode> &orders,
                               const IcebergTableSchema &schema, bool first_sort_spec) {
	auto &metadata = GetMetadataMutable();
	idx_t new_sort_order_id = UNSORTED_SORT_ORDER_ID;
	if (!first_sort_spec && !orders.empty()) {
		new_sort_order_id = GetNextSortOrderId();
	}

	auto context = transaction.context.lock();
	auto new_sort_order = BuildSortOrder(*context, orders, schema, static_cast<int32_t>(new_sort_order_id));

	// if spec definition already exists in a previous spec definition, set it to that spec id
	// (some catalog may allow duplicate definitions, others not)
	auto existing_sort_order_id = GetExistingSortOrderId(new_sort_order);
	if (existing_sort_order_id) {
		metadata.default_sort_order_id = *existing_sort_order_id;
		if (!first_sort_spec) {
			auto &transaction_data = GetOrCreateTransactionData(transaction);
			transaction_data.TableSetDefaultSortOrder();
		}
		return;
	}

	metadata.sort_specs.emplace(new_sort_order_id, std::move(new_sort_order));
	metadata.default_sort_order_id = new_sort_order_id;
	if (!first_sort_spec) {
		auto &transaction_data = GetOrCreateTransactionData(transaction);
		transaction_data.TableAddSortOrder();
		transaction_data.TableSetDefaultSortOrder();
	}
}

optional_ptr<CatalogEntry> IcebergTable::GetSchemaVersion(optional_ptr<BoundAtClause> at) {
	if (GetMetadata().snapshots.empty()) {
		return schema_versions[GetMetadata().GetCurrentSchemaId()].get();
	}

	D_ASSERT(!schema_versions.empty());
	auto snapshot_lookup = IcebergSnapshotLookup::FromAtClause(at);
	auto snapshot_info = GetMetadata().GetSnapshot(snapshot_lookup);

	int32_t schema_id;
	if (!snapshot_lookup.IsLatest() && snapshot_info.snapshot) {
		schema_id = snapshot_info.snapshot->GetSchemaId();
	} else {
		schema_id = GetMetadata().GetCurrentSchemaId();
	}
	return schema_versions[schema_id].get();
}

idx_t IcebergTable::GetIcebergVersion() const {
	return GetMetadata().iceberg_version;
}

static void AddHTTPSecretsToOptions(SecretEntry &http_secret_entry, case_insensitive_map_t<Value> &options) {
	auto http_kv_secret = dynamic_cast<const KeyValueSecret &>(*http_secret_entry.secret);

	options["http_proxy"] =
	    http_kv_secret.TryGetValue("http_proxy").IsNull() ? "" : http_kv_secret.TryGetValue("http_proxy").ToString();
	options["verify_ssl"] = http_kv_secret.TryGetValue("verify_ssl").IsNull()
	                            ? Value::BOOLEAN(true)
	                            : http_kv_secret.TryGetValue("verify_ssl").DefaultCastAs(LogicalType::BOOLEAN);
}

void IcebergTable::LoadCredentials(ClientContext &context, optional_ptr<ClientContext> destination) const {
	VerifyReadEncryptionSupported();
	if (catalog.attach_options.access_mode != IRCAccessDelegationMode::VENDED_CREDENTIALS) {
		// assume secret already exists
		return;
	}
	LoadCredentials(context, GetVendedCredentials(context), destination);
}

//! Stores the secret of one vended credential. A credential of a storage type the Iceberg provider supports is built by
//! that provider and registered: the provider only arranges what the catalog returned, and SecretManager::CreateSecret
//! is refused when enable_external_access is false, which would fail every read of a table whose catalog vends
//! credentials. Any other credential is built by the provider of another extension, through the secret manager.
static void StoreVendedSecret(ClientContext &context, CreateSecretInput &info) {
	auto &secret_manager = SecretManager::Get(context);
	if (info.provider != Identifier(IcebergTableSecretProvider::Provider())) {
		(void)secret_manager.CreateSecret(context, info);
		return;
	}
	auto secret = IcebergTableSecretProvider::CreateSecret(context, info);
	if (!secret) {
		throw InternalException("The Iceberg secret provider did not return a secret for type: %s", info.type);
	}
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	(void)secret_manager.RegisterSecret(transaction, std::move(secret), info.on_conflict, info.persist_type,
	                                    info.storage_type.GetIdentifierName());
}

void IcebergTable::LoadCredentials(ClientContext &context, IRCAPITableCredentials table_credentials,
                                   optional_ptr<ClientContext> destination) const {
	auto &secret_context = destination ? *destination : context;
	IcebergTransaction::Get(secret_context, catalog);
	if (catalog.attach_options.access_mode != IRCAccessDelegationMode::VENDED_CREDENTIALS) {
		// assume secret already exists
		return;
	}
	// Get Credentials from IRC API
	auto &fs = FileSystem::GetFileSystem(context);
	auto metadata_path = GetMetadata().GetMetadataPath(fs);

	auto http_secret_entry = IcebergTableSecretProvider::GetHTTPSecretForCatalog(context, catalog);

	if (!table_credentials.config) {
		for (auto &info : table_credentials.storage_credentials) {
			if (http_secret_entry) {
				IcebergTableSecretProvider::AddHTTPSecretsToOptions(*http_secret_entry, info.options);
			}
			StoreVendedSecret(secret_context, info);
		}
		return;
	}

	auto &info = *table_credentials.config;
	D_ASSERT(info.scope.empty());
	auto log_table_name = CredentialLogTableName(context, *this);
	string storage_scope;
	const char *scope_source;
	auto data_path = GetMetadata().table_properties.find("write.data.path");
	if (data_path != GetMetadata().table_properties.end()) {
		storage_scope = GetMetadata().GetDataPath(fs);
		scope_source = "write.data.path";
	} else {
		storage_scope = GetMetadata().GetLocation();
		scope_source = "table location";
	}
	if (!storage_scope.empty()) {
		if (!StringUtil::EndsWith(storage_scope, "/")) {
			storage_scope += "/";
		}
		info.scope = {storage_scope};
	} else {
		string lc_storage_location = StringUtil::Lower(metadata_path);
		size_t metadata_pos = lc_storage_location.find("metadata");
		if (metadata_pos != string::npos) {
			info.scope = {metadata_path.substr(0, metadata_pos)};
			scope_source = "metadata path heuristic";
		} else {
			scope_source = "unscoped fallback";
			DUCKDB_LOG_INFO(context,
			                "Iceberg table '%s': creating config secret without a scope because no storage "
			                "scope could be derived from metadata path '%s'",
			                log_table_name, IcebergLogType::Redact(context, metadata_path));
		}
	}
	DUCKDB_LOG_DEBUG(context, "Iceberg table '%s': config secret '%s' uses scopes [%s] derived from %s", log_table_name,
	                 IcebergLogType::Redact(context, info.name.GetIdentifierName()),
	                 IcebergLogType::Redact(context, info.scope), scope_source);

	if (StringUtil::StartsWith(catalog.base_uri, "glue")) {
		auto &sigv4 = catalog.auth_handler->Cast<SIGV4Authorization>();
		auto secret_entry = IcebergCatalog::GetStorageSecret(context, sigv4.secret);
		auto kv_secret = dynamic_cast<const KeyValueSecret &>(*secret_entry->secret);

		//! Override the endpoint if 'glue' is the host of the catalog
		auto region = kv_secret.TryGetValue("region").ToString();
		auto endpoint = "s3." + region + ".amazonaws.com";
		info.options["endpoint"] = endpoint;
	} else if (StringUtil::StartsWith(catalog.base_uri, "s3tables")) {
		auto &sigv4 = catalog.auth_handler->Cast<SIGV4Authorization>();
		auto secret_entry = IcebergCatalog::GetStorageSecret(context, sigv4.secret);
		auto kv_secret = dynamic_cast<const KeyValueSecret &>(*secret_entry->secret);

		//! Override all the options if 's3tables' is the host of the catalog
		auto substrings = StringUtil::Split(catalog.GetWarehouse(), ":");
		D_ASSERT(substrings.size() == 6);
		auto region = substrings[3];
		auto endpoint = "s3." + region + ".amazonaws.com";

		info.options = {{"key_id", kv_secret.TryGetValue("key_id").ToString()},
		                {"secret", kv_secret.TryGetValue("secret").ToString()},
		                {"session_token", kv_secret.TryGetValue("session_token").IsNull()
		                                      ? ""
		                                      : kv_secret.TryGetValue("session_token").ToString()},
		                {"region", region},
		                {"endpoint", endpoint}};
	}

	if (http_secret_entry) {
		IcebergTableSecretProvider::AddHTTPSecretsToOptions(*http_secret_entry, info.options);
	}

	StoreVendedSecret(secret_context, info);
	// if there is no key_id, secret, token (S3/GCS) or account_name, connection_string (Azure) in the info,
	// log that vended credentials has not worked
	bool has_s3_creds = info.options.find("key_id") != info.options.end() ||
	                    info.options.find("secret") != info.options.end() ||
	                    info.options.find("token") != info.options.end();
	bool has_azure_creds = info.options.find("account_name") != info.options.end() ||
	                       info.options.find("connection_string") != info.options.end();
	bool has_gcs_creds = info.options.find("bearer_token") != info.options.end();
	if (!has_s3_creds && !has_azure_creds && !has_gcs_creds) {
		DUCKDB_LOG_INFO(context, "Failed to create valid secret from Vended Credentials for table '%s'",
		                log_table_name);
	}
}

optional_ptr<CatalogEntry> IcebergTable::GetLatestSchema() {
	return GetSchemaVersion(nullptr);
}

string IcebergTable::GetTableKey(const vector<string> &namespace_items, const string &table_name) {
	string key;
	// Quote components containing key syntax and double embedded quotes. This keeps boundaries unambiguous
	// and leaves qualified names readable in transaction errors and logs.
	auto append_component = [&](const string &component) {
		if (component.empty() || component.find_first_of(".\"") != string::npos) {
			key += SQLQuotedIdentifier::ToString(component);
		} else {
			key += component;
		}
	};
	for (auto &item : namespace_items) {
		append_component(item);
		key += '.';
	}
	append_component(table_name);
	return key;
}

string IcebergTable::GetTableKey() const {
	return GetTableKey(schema.namespace_items, name);
}

bool IcebergTable::HasTransactionUpdates() const {
	if (!transaction_data) {
		return false;
	}
	auto &data = *transaction_data;
	if (!data.updates.empty()) {
		return true;
	}
	if (!data.requirements.empty()) {
		return true;
	}
	if (data.assert_schema_id) {
		return true;
	}
	return false;
}

void IcebergTable::RefreshFromCatalog(ClientContext &context) {
	auto publication = catalog.table_request_cache.BeginLoad(GetTableKey());
	ApplyRefreshResult(context, IRCAPI::GetTable(context, catalog, schema, name, publication.get()), *publication);
}

void IcebergTable::ApplyRefreshResult(ClientContext &context, IcebergLoadTableResult get_table_result,
                                      LoadTableCachePublication &publication) {
	if (get_table_result.error_) {
		throw HTTPException(
		    StringUtil::Format("GetTableInformation endpoint returned response code %s with message \"%s\"",
		                       EnumUtil::ToString(get_table_result.status_), get_table_result.error_->_error.message));
	}
	auto load_table_result = get_table_result.result_;
	schema_versions.clear();
	dummy_entry.reset();
	InitializeFromCatalogResponse(context, load_table_result);
	initialization_source = nullptr;
	if (publication.TryPublish(std::move(get_table_result.result_), std::move(get_table_result.etag))) {
		initialization_source = load_table_result;
	}
}

IcebergTable IcebergTable::Copy() const {
	auto clone = IcebergTable(catalog, schema, name, GetMetadataOwner());
	clone.config = config;
	clone.initialization_source = initialization_source;
	for (auto &credential : storage_credentials) {
		clone.storage_credentials.push_back(credential.Copy());
	}
	return clone;
}

IcebergTableMetadata IcebergTable::CreateMetadataFromLog(ClientContext &context, timestamp_ms_t transaction_start_ms,
                                                         timestamp_ms_t metadata_cutoff_ms) const {
	auto &log = GetMetadata().metadata_log;

	optional_idx log_item_index;
	for (idx_t i = log.size(); i-- > 0;) {
		if (log[i].timestamp_ms <= metadata_cutoff_ms) {
			log_item_index = i;
			break;
		}
	}
	if (!log_item_index.IsValid()) {
		auto timestamp = duckdb::Cast::Operation<timestamp_ms_t, timestamp_t>(transaction_start_ms);
		throw InvalidConfigurationException(
		    "Cannot reconstruct table '%s' at the transaction start (%s) because its metadata-log has no entry from "
		    "that time or earlier, including the clock-skew allowance. Set iceberg_use_metadata_log = false to accept "
		    "the latest table state resolved by this transaction instead",
		    GetTableKey(), Timestamp::ToString(timestamp));
	}

	auto fs = make_shared_ptr<CachingFileSystemWrapper>(FileSystem::GetFileSystem(context), *context.db);
	auto metadata_file =
	    IcebergFileCredentialsCallback::GetFileInfo(context, *this, log[log_item_index.GetIndex()].metadata_file);
	auto parsed_metadata = IcebergTableMetadata::Parse(metadata_file, *fs, "");

	return IcebergTableMetadata::FromTableMetadata(parsed_metadata, GetMetadata().GetLocation());
}

IcebergTable IcebergTable::Copy(IcebergTransaction &iceberg_transaction) const {
	auto locked_context = iceberg_transaction.context.lock();
	auto &context = *locked_context;

	auto ret = Copy();
	auto transaction_start_ms = IcebergUtils::GetTransactionStartTimeMS(context);
	auto clock_skew_ms = DEFAULT_METADATA_LOG_CLOCK_SKEW_MS;
	Value val;
	if (context.TryGetCurrentSetting(METADATA_LOG_CLOCK_SKEW_CONFIG_VARIABLE, val) && !val.IsNull()) {
		clock_skew_ms = val.GetValue<int64_t>();
	}
	timestamp_ms_t metadata_cutoff_ms;
	if (!TryAddOperator::Operation(transaction_start_ms.value, clock_skew_ms, metadata_cutoff_ms.value)) {
		metadata_cutoff_ms.value = NumericLimits<int64_t>::Maximum();
	}

	if (GetMetadata().last_updated_ms <= metadata_cutoff_ms) {
		return ret;
	}
	bool use_metadata_log = true;
	if (context.TryGetCurrentSetting("iceberg_use_metadata_log", val)) {
		if (!val.IsNull() && val.type().id() == LogicalTypeId::BOOLEAN) {
			use_metadata_log = val.GetValue<bool>();
		}
	}

	if (!use_metadata_log) {
		return ret;
	}
	if (GetMetadata().metadata_log.empty()) {
		throw InvalidConfigurationException(
		    "Cannot reconstruct table '%s' at the transaction start because iceberg_use_metadata_log is enabled, "
		    "but the table metadata does not contain a metadata-log. Set iceberg_use_metadata_log = false to "
		    "accept the latest table state resolved by this transaction instead",
		    GetTableKey());
	}

	LoadCredentials(context);
	ret.table_metadata = make_shared_ptr<const IcebergTableMetadata>(
	    ret.CreateMetadataFromLog(context, transaction_start_ms, metadata_cutoff_ms));
	return ret;
}

void IcebergTable::InitSchemaVersions() {
	schema_versions.clear();
	auto &schemas = GetMetadata().GetSchemas();
	schemas.ForEachSchema([&](const IcebergTableSchema &schema) { CreateSchemaVersion(schema); });
}

const IcebergTableMetadata &IcebergTable::GetMetadata() const {
	return mutable_metadata ? *mutable_metadata : *table_metadata;
}

shared_ptr<const IcebergTableMetadata> IcebergTable::GetMetadataOwner() const {
	return mutable_metadata ? mutable_metadata : table_metadata;
}

IcebergTableMetadata &IcebergTable::GetMetadataMutable() {
	if (!mutable_metadata || mutable_metadata.use_count() != 1) {
		mutable_metadata = make_shared_ptr<IcebergTableMetadata>(GetMetadata().Copy());
		DUCKDB_LOG(catalog.GetDatabase(), IcebergLogType,
		           "Iceberg metadata phase=table_metadata_copy scope=table_mutation "
		           "table_metadata_copies=1 snapshots_copied=%llu",
		           mutable_metadata->snapshots.size());
	}
	return *mutable_metadata;
}

IcebergTable::IcebergTable(IcebergCatalog &catalog, IcebergSchemaEntry &schema, const string &name,
                           IcebergTableMetadata metadata)
    : IcebergTable(catalog, schema, name, make_shared_ptr<const IcebergTableMetadata>(std::move(metadata))) {
}

IcebergTable::IcebergTable(IcebergCatalog &catalog, IcebergSchemaEntry &schema, const string &name,
                           shared_ptr<const IcebergTableMetadata> metadata)
    : catalog(catalog), schema(schema), name(name), table_metadata(std::move(metadata)), original_name(name) {
}

IcebergTable::IcebergTable(IcebergCatalog &catalog, IcebergSchemaEntry &schema, const string &name,
                           shared_ptr<const IcebergLoadTableResponse> load_table_result)
    : IcebergTable(catalog, schema, name, IcebergTableMetadata::FromTableMetadata(load_table_result->result.metadata)) {
	SetLoadTableResult(std::move(load_table_result));
}

shared_ptr<IcebergTable> IcebergTable::CreatePlaceholder(IcebergCatalog &catalog, IcebergSchemaEntry &schema,
                                                         const string &name) {
	return make_shared_ptr<IcebergTable>(catalog, schema, name, IcebergTableMetadata(IcebergTableMetadataSchemas {}));
}

IcebergTransactionData &IcebergTable::GetOrCreateTransactionData(IcebergTransaction &transaction) {
	lock_guard<mutex> guard(transaction.lock);
	if (!transaction_data) {
		auto context = transaction.context.lock();
		transaction_data = make_uniq<IcebergTransactionData>(*context, transaction, *this);
	}
	return *transaction_data;
}

shared_ptr<const IcebergTableMetadata>
IcebergLoadTableResponse::GetMetadata(ClientContext &context, const IcebergTable &table, bool allow_fallback) const {
	// Resolve the callback on every initialization, even when the file's parsed contents are already cached.
	// Registration and authorization remain connection/transaction-specific.
	optional<OpenFileInfo> metadata_file;
	const bool use_metadata_file = table.catalog.attach_options.use_metadata_location && result.metadata_location;
	auto handle_file_error = [&](const std::exception &ex) {
		if (!allow_fallback) {
			throw;
		}
		DUCKDB_LOG(context, IcebergLogType,
		           "Could not load table metadata from metadata-location '%s': %s - falling back to the "
		           "metadata embedded in the catalog response",
		           *result.metadata_location, ex.what());
	};
	if (use_metadata_file) {
		try {
			metadata_file = IcebergFileCredentialsCallback::GetFileInfo(context, table, *result.metadata_location);
		} catch (std::exception &ex) {
			handle_file_error(ex);
		}
	}
	lock_guard<mutex> guard(lock);
	if (metadata && (!use_metadata_file || metadata_file)) {
		DUCKDB_LOG(context, IcebergLogType,
		           "Iceberg metadata phase=table_metadata_cache scope=catalog_initialization parsed_metadata_hits=1 "
		           "table_metadata_conversions=0 snapshots_converted=0");
		return metadata;
	}
	unique_ptr<rest_api_objects::TableMetadata> file_metadata;
	if (metadata_file) {
		try {
			auto &fs = FileSystem::GetFileSystem(context);
			auto caching_fs = make_shared_ptr<CachingFileSystemWrapper>(fs, *context.db);
			file_metadata = make_uniq<rest_api_objects::TableMetadata>(
			    IcebergTableMetadata::Parse(*metadata_file, *caching_fs, "none"));
		} catch (std::exception &ex) {
			handle_file_error(ex);
		}
	}
	auto parsed = make_shared_ptr<const IcebergTableMetadata>(IcebergTableMetadata::FromTableMetadata(
	    file_metadata ? *file_metadata : result.metadata, result.metadata.location.value_or("")));
	DUCKDB_LOG(context, IcebergLogType,
	           "Iceberg metadata phase=table_metadata_conversion scope=catalog_initialization "
	           "table_metadata_conversions=1 snapshots_converted=%llu",
	           parsed->snapshots.size());
	// A transient file failure does not establish the effective authoritative version. Retry on the next
	// read, and never substitute this fallback for a successfully parsed metadata-location payload.
	if (!use_metadata_file || file_metadata) {
		metadata = parsed;
	}
	return parsed;
}

void IcebergTable::InitializeFromCatalogResponse(ClientContext &context,
                                                 shared_ptr<const IcebergLoadTableResponse> load_table_result) {
	table_metadata = load_table_result->GetMetadata(context, *this);
	mutable_metadata.reset();
	SetLoadTableResult(std::move(load_table_result));
	D_ASSERT(!GetMetadata().GetSchemas().IsEmpty());
	InitSchemaVersions();
}

void IcebergTable::SetLoadTableResult(shared_ptr<const IcebergLoadTableResponse> response) {
	initialization_source = std::move(response);
	auto &load_table_result = initialization_source->result;
	config.clear();
	if (auto &val = load_table_result.config) {
		config = *val;
	}
	storage_credentials.clear();
	if (auto &credentials = load_table_result.storage_credentials) {
		for (auto &credential : *credentials) {
			storage_credentials.push_back(credential.Copy());
		}
	}
}

} // namespace duckdb
