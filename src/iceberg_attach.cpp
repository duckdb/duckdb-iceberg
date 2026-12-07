#include "iceberg_attach.hpp"
#include "catalog/iceberg_catalog_backend.hpp"
#include "catalog/iceberg_namespace_utils.hpp"
#include "catalog/jdbc/jdbc_catalog_backend.hpp"
#include "catalog/jdbc/jdbc_connection.hpp"
#include "catalog/jdbc/jdbc_schema.hpp"
#include "catalog/rest/iceberg_catalog.hpp"

#include "catalog/rest/storage/iceberg_authorization.hpp"
#include "catalog/rest/storage/authorization/oauth2.hpp"
#include "catalog/rest/storage/authorization/sigv4.hpp"
#include "catalog/rest/storage/authorization/none.hpp"
#include "catalog/rest/api/url_utils.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/common/json_document.hpp"
#include "rest_catalog/objects/list.hpp"
#include "regex"

namespace duckdb {

namespace {

static IcebergEndpointType EndpointTypeFromString(const string &input) {
	D_ASSERT(StringUtil::Lower(input) == input);

	static const case_insensitive_map_t<IcebergEndpointType> mapping {{"glue", IcebergEndpointType::AWS_GLUE},
	                                                                  {"s3_tables", IcebergEndpointType::AWS_S3TABLES}};

	for (auto &entry : mapping) {
		if (entry.first == input) {
			return entry.second;
		}
	}
	set<string> options;
	for (auto &entry : mapping) {
		options.insert(entry.first);
	}
	throw InvalidConfigurationException("Unrecognized 'endpoint_type' (%s), accepted options are: %s", input,
	                                    StringUtil::Join(options, ", "));
}

static string GlueRegionFromURI(const string &uri) {
	auto host = StringUtil::Lower(StripScheme(uri));
	host = host.substr(0, host.find_first_of("/?#"));
	// Match the whole authority, not a Glue hostname appearing in a path or a
	// subdomain of another service. Accept explicit ports and China endpoints.
	static const std::regex pattern("^glue\\.([a-z0-9-]+)\\.amazonaws\\.com(\\.cn)?(:[0-9]+)?$");
	std::smatch match;
	if (!std::regex_match(host, match, pattern)) {
		return string();
	}
	return match[1].str();
}

static void S3OrGlueAttachInternal(IcebergAttachOptions &input, const string &service, const string &region) {
	if (input.authorization_type != IcebergAuthorizationType::INVALID) {
		throw InvalidConfigurationException("'endpoint_type' can not be combined with 'authorization_type'");
	}

	input.authorization_type = IcebergAuthorizationType::SIGV4;
	if (input.catalog_uri.empty()) {
		input.catalog_uri = StringUtil::Format("%s.%s.amazonaws.com/iceberg", service, region);
	} else {
		input.options.emplace("sigv4_service", Value(service));
		input.options.emplace("sigv4_region", Value(region));
	}
}

namespace {

struct ParsedARN {
public:
	ParsedARN(const string &arn) {
		idx_t section = 0;
		idx_t start = 0;
		//! NOTE: we can't use StringUtil::Split because it doesn't keep empty items
		for (idx_t i = 0; i < arn.size() && section < 5; i++) {
			if (arn[i] == ':') {
				sections[section++] = arn.substr(start, i - start);
				start = i + 1;
			}
		}
		if (section < 5 || sections[0] != "arn") {
			throw InvalidInputException("Expected an AWS ARN of the form "
			                            "'arn:<partition>:<service>:<region>:<account-id>[:<resource>]', got '%s'",
			                            arn);
		}
		sections[5] = arn.substr(start);
		auto &partition = Partition();
		if (partition.empty()) {
			throw InvalidInputException("Invalid PARTITION Section of ARN: '%s'", partition);
		}
		auto &service = Service();
		if (service.empty()) {
			throw InvalidInputException("Invalid SERVICE Section of ARN: '%s'", service);
		}
		auto &resource = Resource();
		if (resource.empty()) {
			throw InvalidInputException("Invalid RESOURCE Section of ARN: '%s'", resource);
		}
	}

public:
	const string &Partition() {
		return sections[1];
	}
	const string &Service() {
		return sections[2];
	}
	const string &Region() {
		return sections[3];
	}
	const string &AccountID() {
		return sections[4];
	}
	const string &Resource() {
		return sections[5];
	}

private:
	array<string, 6> sections;
};

} // namespace

static void S3TablesAttach(IcebergAttachOptions &input) {
	ParsedARN arn(input.warehouse);

	// Populate sigv4_region so it can be used as a fallback region when creating storage secrets
	auto &region = arn.Region();
	if (region.empty()) {
		throw InvalidInputException("Can't ATTACH to S3Tables with an ARN(%s) that has an empty REGION section",
		                            input.warehouse);
	}
	input.options.emplace("sigv4_region", Value(region));
	S3OrGlueAttachInternal(input, "s3tables", region);
}

static bool SanityCheckGlueWarehouse(const string &warehouse) {
	// See: https://docs.aws.amazon.com/glue/latest/dg/connect-glu-iceberg-rest.html#prefix-catalog-path-parameters

	const std::regex patterns[] = {
	    std::regex("^:$"),                  // Default catalog ":" in current account
	    std::regex("^\\d{12}$"),            // Default catalog in a specific account
	    std::regex("^\\d{12}:[^:/]+$"),     // Specific catalog in a specific account
	    std::regex("^[^:]+/[^:]+$"),        // Nested catalog in the current account
	    std::regex("^\\d{12}:[^/]+/[^:]+$") // Nested catalog in a specific account
	};

	for (const auto &pattern : patterns) {
		if (std::regex_match(warehouse, pattern)) {
			return true;
		}
	}

	throw InvalidConfigurationException(
	    "Invalid Glue Catalog Format: '%s'. Expected format: ':', '12-digit account ID', "
	    "'catalog1/catalog2', or '12-digit accountId:catalog1/catalog2'.",
	    warehouse);
}

static void GlueAttach(ClientContext &context, IcebergAttachOptions &input) {
	SanityCheckGlueWarehouse(input.warehouse);

	string secret;
	auto secret_it = input.options.find("secret");
	if (secret_it != input.options.end()) {
		secret = secret_it->second.ToString();
	}

	// look up any s3 secret

	// if there is no secret, an error will be thrown
	auto secret_entry = IcebergCatalog::GetStorageSecret(context, secret);
	auto kv_secret = dynamic_cast<const KeyValueSecret &>(*secret_entry->secret);
	auto region = kv_secret.TryGetValue("region");

	if (region.IsNull()) {
		throw InvalidConfigurationException("Assumed catalog secret '%s' for catalog '%s' does not have a region",
		                                    secret_entry->secret->GetName().GetIdentifierName(), input.name);
	}
	S3OrGlueAttachInternal(input, "glue", region.ToString());
}

static void SetAWSCatalogOptions(IcebergAttachOptions &attach_options, case_insensitive_set_t &set_by_attach_options) {
	if (set_by_attach_options.find("remove_files_on_delete") == set_by_attach_options.end()) {
		attach_options.remove_files_on_delete = false;
	}
	if (set_by_attach_options.find("stage_create_tables") == set_by_attach_options.end()) {
		attach_options.stage_create_tables = false;
	}
	if (set_by_attach_options.find("purge_requested") == set_by_attach_options.end()) {
		attach_options.purge_requested = true;
	}
	// S3 Tables rejects uppercase namespace and table names, and Glue lowercases them
	if (set_by_attach_options.find("identifier_case") == set_by_attach_options.end()) {
		attach_options.identifier_case = IcebergIdentifierCase::LOWERCASE;
	}
}

} // namespace

namespace {

static void ParseAttachOptions(IcebergAttachOptions &attach_options, optional<Identifier> &default_schema,
                               const unordered_map<string, Value> &properties) {
	string authorization_type_string;
	string access_mode_string;
	attach_options.options.clear();
	//! First handle generic attach options
	for (auto &entry : properties) {
		auto &lower_name = entry.first;
		auto &argument = entry.second;
		if (lower_name == "type" || lower_name == "read_only") {
			continue;
		}

		if (lower_name == "endpoint_type" || lower_name == "catalog_type") {
			continue;
		} else if (lower_name == "schema_version") {
			attach_options.schema_version = argument.ToString();
		} else if (lower_name == "init_catalog_tables") {
			attach_options.init_catalog_tables = argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		} else if (lower_name == "authorization_type") {
			authorization_type_string = StringUtil::Lower(argument.ToString());
		} else if (lower_name == "access_delegation_mode") {
			access_mode_string = StringUtil::Lower(argument.ToString());
		} else if (lower_name == "uri") {
			attach_options.catalog_uri = argument.ToString();
		} else if (lower_name == "warehouse") {
			attach_options.warehouse = argument.ToString();
		} else if (lower_name == "prefix") {
			attach_options.prefix = argument.ToString();
		} else if (lower_name == "namespace_separator") {
			attach_options.namespace_separator = StringUtil::URLDecode(argument.ToString());
			if (attach_options.namespace_separator.empty()) {
				throw InvalidConfigurationException("'namespace_separator' cannot be empty");
			}
		} else if (lower_name == "default_region") {
			attach_options.default_region = argument.ToString();
		} else if (lower_name == "stage_create_tables") {
			auto result = argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
			attach_options.stage_create_tables = result;
		} else if (lower_name == "disable_multi_table_commit") {
			attach_options.disable_multi_table_commit = argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		} else if (lower_name == "skip_create_table_metadata_updates") {
			attach_options.skip_create_table_metadata_updates =
			    argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		} else if (lower_name == "remove_files_on_delete") {
			attach_options.remove_files_on_delete = argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		} else if (lower_name == "support_nested_namespaces") {
			attach_options.support_nested_namespaces = argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		} else if (lower_name == "purge_requested") {
			attach_options.purge_requested = argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		} else if (lower_name == "default_table_location_from_namespace") {
			attach_options.default_table_location_from_namespace =
			    argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		} else if (lower_name == "use_metadata_location") {
			attach_options.use_metadata_location = entry.second.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		} else if (lower_name == "table_resolution") {
			auto value = StringUtil::Lower(argument.ToString());
			if (value == "lazy") {
				attach_options.table_resolution = IcebergTableResolution::LAZY;
			} else if (value == "eager") {
				attach_options.table_resolution = IcebergTableResolution::EAGER;
			} else {
				throw InvalidConfigurationException(
				    "Unrecognized 'table_resolution' (%s), accepted options are: lazy, eager", value);
			}
		} else if (lower_name == "default_schema") {
			if (argument.IsNull()) {
				default_schema = std::nullopt;
				continue;
			}
			auto schema_name = argument.ToString();
			if (schema_name.empty()) {
				default_schema = std::nullopt;
				continue;
			}
			default_schema = Identifier(schema_name);
		} else if (lower_name == "default_schema_policy") {
			auto value = StringUtil::Lower(argument.ToString());
			if (value == "error") {
				attach_options.default_schema_policy = IcebergDefaultSchemaPolicy::THROW;
			} else if (value == "create") {
				attach_options.default_schema_policy = IcebergDefaultSchemaPolicy::CREATE;
			} else if (value == "unenforced") {
				attach_options.default_schema_policy = IcebergDefaultSchemaPolicy::UNENFORCED;
			} else {
				throw InvalidConfigurationException(
				    "Unrecognized 'default_schema_policy' (%s), accepted options are: error, create, unenforced",
				    value);
			}
		} else if (lower_name == "identifier_case") {
			auto value = StringUtil::Lower(argument.ToString());
			if (value == "preserve_case") {
				attach_options.identifier_case = IcebergIdentifierCase::PRESERVE_CASE;
			} else if (value == "lowercase") {
				attach_options.identifier_case = IcebergIdentifierCase::LOWERCASE;
			} else {
				throw InvalidConfigurationException(
				    "Unrecognized 'identifier_case' (%s), accepted options are: preserve_case, lowercase", value);
			}
		} else if (lower_name == "encode_entire_prefix") {
			attach_options.encode_entire_prefix = argument.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		} else if (lower_name == "max_table_staleness") {
			auto interval_option = argument.DefaultCastAs(LogicalType::INTERVAL);
			auto interval_value = interval_option.GetValue<interval_t>();
			int64_t interval_in_micros = 0;
			if (!Interval::TryGetMicro(interval_value, interval_in_micros)) {
				throw ConversionException("Could not get interval information from %s", interval_option.ToString());
			}
			if (interval_in_micros < 0) {
				throw InvalidConfigurationException("'max_table_staleness' cannot be negative");
			}
			attach_options.max_table_staleness_micros = interval_in_micros;
		} else {
			attach_options.options.emplace(entry);
		}
	}
	//! Then check the authorization type
	if (!authorization_type_string.empty()) {
		attach_options.authorization_type = IcebergAuthorization::TypeFromString(authorization_type_string);
	}
	if (!access_mode_string.empty()) {
		if (access_mode_string == "vended_credentials") {
			attach_options.access_mode = IRCAccessDelegationMode::VENDED_CREDENTIALS;
		} else if (access_mode_string == "none") {
			attach_options.access_mode = IRCAccessDelegationMode::NONE;
		} else {
			throw InvalidInputException(
			    "Unrecognized access mode '%s'. Supported options are 'vended_credentials' and 'none'",
			    access_mode_string);
		}
	}
}

static unique_ptr<IcebergAuthorization>
CreateAuthorization(AttachedDatabase &db, ClientContext &context, IcebergAttachOptions &attach_options,
                    optional_ptr<unordered_map<string, Value>> client_options = nullptr) {
	//! Finally, create the auth_handler class from the authorization_type and the remaining options
	unique_ptr<IcebergAuthorization> auth_handler;
	switch (attach_options.authorization_type) {
	case IcebergAuthorizationType::OAUTH2: {
		auth_handler = OAuth2Authorization::FromAttachOptions(db, context, attach_options, client_options);
		break;
	}
	case IcebergAuthorizationType::SIGV4: {
		auth_handler = SIGV4Authorization::FromAttachOptions(db, attach_options);
		break;
	}
	case IcebergAuthorizationType::NONE: {
		auth_handler = NoneAuthorization::FromAttachOptions(db, attach_options);
		break;
	}
	default:
		throw InternalException("Authorization Type (%s) not implemented",
		                        static_cast<int>(attach_options.authorization_type));
	}

	//! We throw if there are any additional options not handled by previous steps
	if (!attach_options.options.empty()) {
		set<string> unrecognized_options;
		for (auto &entry : attach_options.options) {
			unrecognized_options.insert(entry.first);
		}
		throw InvalidConfigurationException("Unhandled options found: %s",
		                                    StringUtil::Join(unrecognized_options, ", "));
	}

	// The URI can be supplied by an ICEBERG secret during authorization setup.
	StringUtil::RTrim(attach_options.catalog_uri, "/");
	if (attach_options.catalog_uri.empty()) {
		throw InvalidConfigurationException("Missing 'uri' option for Iceberg attach");
	}

	return auth_handler;
}

static bool AuthorizationChanged(const unordered_map<string, Value> &before,
                                 const unordered_map<string, Value> &after) {
	for (auto &entry : after) {
		if (!IsIcebergAuthorizationOption(entry.first)) {
			continue;
		}
		auto it = before.find(entry.first);
		if (it == before.end() || it->second.type() != entry.second.type() ||
		    it->second.ToString() != entry.second.ToString()) {
			return true;
		}
	}
	return false;
}

static bool IsRestOnlyOption(const string &name) {
	static const unordered_set<string> rest_only = {
	    "authorization_type", "oauth2_server_uri", "oauth2_scope",   "oauth2_grant_type",     "client_id",
	    "client_secret",      "token",             "refresh_token",  "expires_in",            "sigv4_region",
	    "sigv4_service",      "endpoint_type",     "access_delegation_mode", "prefix",        "encode_entire_prefix",
	    "extra_http_headers"};
	return rest_only.count(name) > 0;
}

static unique_ptr<IcebergCatalog> AttachJdbcCatalog(ClientContext &context, AttachedDatabase &db, const string &name,
                                                    AttachInfo &info, AttachOptions &options,
                                                    unordered_map<string, Value> &client_options,
                                                    IcebergAttachOptions &attach_options,
                                                    optional<Identifier> &default_schema) {
	for (const auto &entry : client_options) {
		if (IsRestOnlyOption(entry.first)) {
			throw InvalidConfigurationException("Option '%s' is only supported for REST catalogs, not CATALOG_TYPE 'jdbc'",
			                                    entry.first);
		}
	}

	// Apply JDBC defaults before parsing user-supplied options.
	attach_options.catalog_type = IcebergCatalogType::JDBC;
	attach_options.namespace_separator = ".";
	attach_options.support_nested_namespaces = true;
	attach_options.default_table_location_from_namespace = true;
	attach_options.stage_create_tables = true;
	attach_options.disable_multi_table_commit = false;
	attach_options.remove_files_on_delete = true;
	attach_options.purge_requested = false;
	attach_options.skip_create_table_metadata_updates = false;
	attach_options.use_metadata_location = true;

	ParseAttachOptions(attach_options, default_schema, client_options);

	// Resolve SECRET if provided
	auto secret_it = attach_options.options.find("secret");
	if (secret_it != attach_options.options.end()) {
		attach_options.secret = secret_it->second.ToString();
		attach_options.options.erase(secret_it);
	}
	if (!attach_options.secret.empty()) {
		auto secret_entry = IcebergCatalog::GetIcebergSecret(context, attach_options.secret);
		if (!secret_entry) {
			throw InvalidConfigurationException("No Iceberg secret found with name '%s'", attach_options.secret);
		}
		auto &kv = dynamic_cast<const KeyValueSecret &>(*secret_entry->secret);
		if (attach_options.catalog_uri.empty()) {
			auto val = kv.TryGetValue("uri");
			if (!val.IsNull()) {
				attach_options.catalog_uri = val.ToString();
			}
		}
		if (attach_options.warehouse.empty()) {
			auto val = kv.TryGetValue("warehouse");
			if (!val.IsNull()) {
				attach_options.warehouse = val.ToString();
			}
		}
	}

	if (!attach_options.options.empty()) {
		set<string> unrecognized;
		for (const auto &entry : attach_options.options) {
			unrecognized.insert(entry.first);
		}
		throw InvalidConfigurationException("Unhandled options found for JDBC catalog: %s",
		                                    StringUtil::Join(unrecognized, ", "));
	}

	// Ignore REST-only quirks on JDBC.
	attach_options.skip_create_table_metadata_updates = false;
	attach_options.use_metadata_location = true;

	if (attach_options.catalog_uri.empty()) {
		throw InvalidConfigurationException("Missing required 'uri' option for Iceberg JDBC catalog attach");
	}
	if (attach_options.warehouse.empty()) {
		throw InvalidConfigurationException("Missing required 'warehouse' option for Iceberg JDBC catalog attach");
	}

	auto requested_schema_version = JdbcSchema::ParseSchemaVersion(attach_options.schema_version);
	bool is_read_only = (options.access_mode == AccessMode::READ_ONLY);
	auto jdbc_conn = make_uniq<JdbcConnection>(context, attach_options.catalog_uri, is_read_only);
	auto resolved_schema_version = JdbcSchema::DetectOrInitialize(*jdbc_conn, requested_schema_version,
	                                                              attach_options.init_catalog_tables, is_read_only);

	string jdbc_catalog_name = info.path.empty() ? name : info.path;
	auto auth_handler = make_uniq<NoneAuthorization>(db);
	auto catalog =
	    make_uniq<IcebergCatalog>(db, options.access_mode, std::move(auth_handler), attach_options, default_schema);
	catalog->SetAttachOptions(options.options);
	catalog->namespace_separator = attach_options.namespace_separator;
	if (default_schema) {
		default_schema = Identifier(catalog->FoldIdentifier(default_schema->GetIdentifierName()));
		catalog->default_schema = default_schema;
	}
	catalog->SetBackend(make_uniq<JdbcCatalogBackend>(*catalog, std::move(jdbc_catalog_name), attach_options.warehouse,
	                                                  std::move(jdbc_conn), resolved_schema_version));
	return catalog;
}

} // namespace

unique_ptr<Catalog> IcebergAttach::Attach(optional_ptr<StorageExtensionInfo> storage_info, ClientContext &context,
                                          AttachedDatabase &db, const string &name, AttachInfo &info,
                                          AttachOptions &options) {
	IcebergAttachOptions attach_options;
	attach_options.name = name;
	optional<Identifier> default_schema;
	auto client_options = NormalizeIcebergAttachOptions(info.options);

	IcebergCatalogType catalog_type = IcebergCatalogType::REST;
	auto catalog_type_it = client_options.find("catalog_type");
	if (catalog_type_it != client_options.end()) {
		auto ct_str = StringUtil::Lower(catalog_type_it->second.ToString());
		if (ct_str == "rest") {
			catalog_type = IcebergCatalogType::REST;
		} else if (ct_str == "jdbc") {
			catalog_type = IcebergCatalogType::JDBC;
		} else {
			throw InvalidConfigurationException("Unrecognized 'catalog_type' (%s), accepted options are: rest, jdbc",
			                                    ct_str);
		}
	}

	unique_ptr<IcebergCatalog> catalog;
	if (catalog_type == IcebergCatalogType::JDBC) {
		if (client_options.count("default_schema_policy") && !client_options.count("default_schema")) {
			throw InvalidConfigurationException("DEFAULT_SCHEMA_POLICY requires DEFAULT_SCHEMA");
		}
		catalog = AttachJdbcCatalog(context, db, name, info, options, client_options, attach_options, default_schema);
		if (client_options.count("default_schema_policy") && !default_schema &&
		    attach_options.default_schema_policy != IcebergDefaultSchemaPolicy::UNENFORCED) {
			throw InvalidConfigurationException(
			    "DEFAULT_SCHEMA_POLICY 'error' or 'create' requires a non-empty DEFAULT_SCHEMA");
		}
	} else {
		attach_options.warehouse = info.path;
		// An empty ATTACH path leaves warehouse selection to the server.
		if (client_options.count("warehouse")) {
			throw InvalidConfigurationException(
			    "Specify the Iceberg warehouse as the ATTACH path, not a WAREHOUSE option, when using CATALOG_TYPE "
			    "'rest'");
		}
		if (!info.path.empty()) {
			client_options["warehouse"] = info.path;
		}
		ParseAttachOptions(attach_options, default_schema, client_options);
		if (client_options.count("default_schema_policy")) {
			if (!client_options.count("default_schema")) {
				throw InvalidConfigurationException("DEFAULT_SCHEMA_POLICY requires DEFAULT_SCHEMA");
			}
			// an empty DEFAULT_SCHEMA means no default schema, which leaves nothing to check or create
			if (!default_schema && attach_options.default_schema_policy != IcebergDefaultSchemaPolicy::UNENFORCED) {
				throw InvalidConfigurationException(
				    "DEFAULT_SCHEMA_POLICY 'error' or 'create' requires a non-empty DEFAULT_SCHEMA");
			}
		}
		for (auto &entry : info.options) {
			if (StringUtil::CIEquals(entry.first, "endpoint")) {
				DUCKDB_LOG_WARNING(context, "The Iceberg attach option 'endpoint' is deprecated; use 'uri' instead");
			}
		}
		string endpoint_type_string;
		auto endpoint_it = client_options.find("endpoint_type");
		if (endpoint_it != client_options.end()) {
			endpoint_type_string = StringUtil::Lower(endpoint_it->second.ToString());
		}
		case_insensitive_set_t set_by_attach_options;
		for (auto &entry : client_options) {
			set_by_attach_options.insert(entry.first);
		}
		StringUtil::RTrim(attach_options.catalog_uri, "/");
		IcebergEndpointType endpoint_type = IcebergEndpointType::INVALID;
		//! Explicit endpoint types also support custom endpoints.
		if (!endpoint_type_string.empty()) {
			endpoint_type = EndpointTypeFromString(endpoint_type_string);
			switch (endpoint_type) {
			case IcebergEndpointType::AWS_GLUE: {
				GlueAttach(context, attach_options);
				endpoint_type = IcebergEndpointType::AWS_GLUE;
				SetAWSCatalogOptions(attach_options, set_by_attach_options);
				break;
			}
			case IcebergEndpointType::AWS_S3TABLES: {
				S3TablesAttach(attach_options);
				endpoint_type = IcebergEndpointType::AWS_S3TABLES;
				SetAWSCatalogOptions(attach_options, set_by_attach_options);
				break;
			}
			default:
				throw InternalException("Endpoint type (%s) not implemented", endpoint_type_string);
			}
		} else {
			auto glue_region = GlueRegionFromURI(attach_options.catalog_uri);
			if (!glue_region.empty()) {
				endpoint_type = IcebergEndpointType::AWS_GLUE;
				SetAWSCatalogOptions(attach_options, set_by_attach_options);
				// URL-based attaches may already specify authorization and signing
				// options. Only supply defaults, using the URL's region.
				if (attach_options.authorization_type == IcebergAuthorizationType::INVALID) {
					attach_options.authorization_type = IcebergAuthorizationType::SIGV4;
				}
				if (attach_options.authorization_type == IcebergAuthorizationType::SIGV4) {
					attach_options.options.emplace("sigv4_service", Value("glue"));
					attach_options.options.emplace("sigv4_region", Value(glue_region));
				}
			}
		}

		if (attach_options.authorization_type == IcebergAuthorizationType::INVALID) {
			attach_options.authorization_type = IcebergAuthorizationType::OAUTH2;
		}
		// Catalog-specific presets are fallbacks, below the server's defaults.
		auto fallback_options = attach_options.options;
		fallback_options["authorization_type"] =
		    attach_options.authorization_type == IcebergAuthorizationType::SIGV4
		        ? "sigv4"
		        : (attach_options.authorization_type == IcebergAuthorizationType::NONE ? "none" : "oauth2");
		if (endpoint_type != IcebergEndpointType::INVALID) {
			fallback_options["stage_create_tables"] = Value::BOOLEAN(false);
			fallback_options["remove_files_on_delete"] = Value::BOOLEAN(false);
			fallback_options["purge_requested"] = Value::BOOLEAN(true);
		}
		auto auth_handler = CreateAuthorization(db, context, attach_options, &client_options);
		// The bootstrap URI may have come from a secret or an endpoint preset.
		client_options["uri"] = attach_options.catalog_uri;
		catalog =
		    make_uniq<IcebergCatalog>(db, options.access_mode, std::move(auth_handler), attach_options, default_schema);
		catalog->SetAttachOptions(options.options);

		// /config is requested exactly once, using the bootstrap URI/warehouse/auth.
		// A server prefix or URI override applies only to subsequent requests.
		auto config_warehouse = attach_options.warehouse;
		if (endpoint_type == IcebergEndpointType::AWS_GLUE && config_warehouse == ":") {
			config_warehouse.clear();
		}
		auto config = IRCAPI::GetCatalogConfig(context, *catalog, config_warehouse);
		// OAuth2 SECRET was expanded into client properties by CreateAuthorization.
		// Do not retain the now-consumed secret selector in the fallback layer.
		if (attach_options.authorization_type == IcebergAuthorizationType::OAUTH2) {
			fallback_options.erase("secret");
		}
		auto bootstrap_options = fallback_options;
		MergeIcebergOptions(bootstrap_options, client_options);
		auto resolved_options = fallback_options;
		MergeIcebergOptions(resolved_options, NormalizeIcebergCatalogOptions(config.defaults));
		MergeIcebergOptions(resolved_options, client_options);
		MergeIcebergOptions(resolved_options, NormalizeIcebergCatalogOptions(config.overrides));
		// A catalog can advertise properties for multiple auth managers. Only the
		// selected manager's properties apply after negotiation.
		auto authorization_type = IcebergAuthorization::TypeFromString(
		    StringUtil::Lower(resolved_options.at("authorization_type").ToString()));
		if (authorization_type != attach_options.authorization_type) {
			// A secret selector belongs to the bootstrap auth manager (e.g. an S3
			// secret for SigV4), not to a different manager selected by /config.
			resolved_options.erase("secret");
		}
		FilterIcebergAuthorizationOptions(resolved_options, authorization_type);
		ParseAttachOptions(attach_options, default_schema, resolved_options);
		if (AuthorizationChanged(bootstrap_options, resolved_options)) {
			catalog->auth_handler = CreateAuthorization(db, context, attach_options);
		} else {
			// Already validated/consumed by the bootstrap authorization handler.
			attach_options.options.clear();
		}
		catalog->attach_options = attach_options;
		if (default_schema) {
			default_schema = Identifier(catalog->FoldIdentifier(default_schema->GetIdentifierName()));
		}
		catalog->default_schema = default_schema;
		catalog->Configure(context, config, endpoint_type);
	}
	auto policy = attach_options.default_schema_policy;
	if (!default_schema) {
		return std::move(catalog);
	}
	auto &schema_name = default_schema->GetIdentifierName();
	switch (policy) {
	case IcebergDefaultSchemaPolicy::UNENFORCED:
		// no round trip here: IcebergSchemaSet verifies the default schema on its first lookup
		return std::move(catalog);
	case IcebergDefaultSchemaPolicy::THROW:
		if (!catalog->GetBackend().SchemaExists(context, schema_name)) {
			throw InvalidConfigurationException(
			    "default_schema '%s' does not exist. ATTACH with no DEFAULT_SCHEMA to successfully attach, or with "
			    "DEFAULT_SCHEMA_POLICY 'create' to create it",
			    schema_name);
		}
		return std::move(catalog);
	case IcebergDefaultSchemaPolicy::CREATE: {
		// check before creating: a create of an existing namespace costs a 409 plus a re-check
		if (catalog->GetBackend().SchemaExists(context, schema_name)) {
			return std::move(catalog);
		}
		if (options.access_mode == AccessMode::READ_ONLY) {
			throw InvalidConfigurationException("default_schema '%s' does not exist, and DEFAULT_SCHEMA_POLICY "
			                                    "'create' cannot create it on a READ_ONLY attach",
			                                    schema_name);
		}
		rest_api_objects::CreateNamespaceRequest request;
		request._namespace.value = IcebergNamespaceUtils::ParseSchemaName(schema_name);
		request.properties = case_insensitive_map_t<string>();
		catalog->GetBackend().CreateSchema(context, request);
		return std::move(catalog);
	}
	}
	throw InternalException("Unknown IcebergDefaultSchemaPolicy");
}

} // namespace duckdb
