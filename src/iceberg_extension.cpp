#include "iceberg_extension.hpp"
#include "catalog/metastore/iceberg_metastore_backend.hpp"
#include "catalog/rest/iceberg_client_commit_verifier.hpp"
#include "catalog/rest/iceberg_rest_backend.hpp"
#include "execution/operator/iceberg_insert_overwrite.hpp"
#include "execution/operator/iceberg_written_files.hpp"

#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception/http_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/cast/default_casts.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "duckdb/catalog/default/default_functions.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb.hpp"

#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/transaction/iceberg_transaction_manager.hpp"
#include "function/iceberg_functions.hpp"
#include "catalog/rest/api/catalog_api.hpp"
#include "catalog/rest/storage/authorization/oauth2.hpp"
#include "catalog/rest/storage/authorization/sigv4.hpp"
#include "catalog/rest/storage/iceberg_table_secret_provider.hpp"
#include "common/iceberg_utils.hpp"
#include "iceberg_logging.hpp"
#include "iceberg_attach.hpp"
#include "iceberg_options.hpp"
#include "common/iceberg_default.hpp"
#include "common/iceberg_fixed_type.hpp"
#include "function/copy/iceberg_copy_function.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "planning/iceberg_planner.hpp"
#include "grammar/iceberg_insert_overwrite_grammar.hpp"

namespace duckdb {

static void SetDefaultFormatVersion(ClientContext &context, SetScope scope, Value &parameter) {
	auto version = parameter.GetValue<uint64_t>();
	if (version == 1) {
		throw NotImplementedException("Writing Iceberg tables with format-version 1 is not supported, use 2, 3 or 4");
	}
	if (version < 2 || version > MAX_ICEBERG_APPEND_VERSION) {
		throw InvalidConfigurationException("'%s' must be 2, 3 or 4, got %llu", DEFAULT_FORMAT_VERSION_CONFIG_VARIABLE,
		                                    version);
	}
}

static void SetPartitionOverwriteMode(ClientContext &context, SetScope scope, Value &parameter) {
	if (parameter.IsNull()) {
		throw InvalidConfigurationException("'%s' must be 'static' or 'dynamic', got NULL",
		                                    PARTITION_OVERWRITE_MODE_CONFIG_VARIABLE);
	}
	IcebergInsertOverwrite::ParseMode(parameter.GetValue<string>());
}

static void SetMetadataLogClockSkew(ClientContext &context, SetScope scope, Value &parameter) {
	if (parameter.IsNull() || parameter.GetValue<int64_t>() < 0) {
		throw InvalidConfigurationException("'%s' must be a non-negative number of milliseconds",
		                                    METADATA_LOG_CLOCK_SKEW_CONFIG_VARIABLE);
	}
}

static void SetMaxReservedManifestEntries(ClientContext &context, SetScope scope, Value &parameter) {
	if (parameter.IsNull() || parameter.GetValue<uint64_t>() == 0 ||
	    parameter.GetValue<uint64_t>() > MAX_MAX_RESERVED_MANIFEST_ENTRIES) {
		throw InvalidConfigurationException("'%s' must be between 1 and %llu (the maximum), got %s",
		                                    MAX_RESERVED_MANIFEST_ENTRIES_CONFIG_VARIABLE,
		                                    MAX_MAX_RESERVED_MANIFEST_ENTRIES, parameter.ToString());
	}
}

static void SetUnsafeStructNullDefaultInterpretation(ClientContext &context, SetScope scope, Value &parameter) {
	auto &value = IcebergDefault::InterpretStructNullAsEmpty();
	if (parameter.IsNull()) {
		value = false;
		return;
	}
	auto interpretation = parameter.GetValue<string>();
	if (interpretation != "{}") {
		throw InvalidConfigurationException("'%s' must be NULL or '{}', got '%s'",
		                                    UNSAFE_STRUCT_NULL_DEFAULT_INTERP_CONFIG_VARIABLE, interpretation);
	}
	value = true;
}

static unique_ptr<TransactionManager> CreateTransactionManager(optional_ptr<StorageExtensionInfo> storage_info,
                                                               AttachedDatabase &db, Catalog &catalog) {
	auto &ic_catalog = catalog.Cast<IcebergCatalog>();
	return make_uniq<IcebergTransactionManager>(db, ic_catalog);
}

class IRCStorageExtension : public StorageExtension {
public:
	IRCStorageExtension() {
		attach = IcebergAttach::Attach;
		create_transaction_manager = CreateTransactionManager;
	}
};

static void LoadRequiredExtension(DatabaseInstance &instance, const string &extension_name) {
	try {
		ExtensionHelper::AutoLoadExtension(instance, extension_name);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		throw MissingExtensionException("The iceberg extension requires the %s extension, but it could not be "
		                                "loaded. Try running \"INSTALL %s; LOAD %s;\" first.\nCause: %s",
		                                extension_name, extension_name, extension_name, error.RawMessage());
	}
	if (!instance.ExtensionIsLoaded(extension_name)) {
		throw MissingExtensionException("The iceberg extension requires the %s extension to be loaded!",
		                                extension_name);
	}
}

static void LoadInternal(ExtensionLoader &loader) {
	auto &instance = loader.GetDatabaseInstance();
	LoadRequiredExtension(instance, "parquet");
	LoadRequiredExtension(instance, "avro");

	auto &config = DBConfig::GetConfig(instance);

	config.AddExtensionOption(VERSION_GUESSING_CONFIG_VARIABLE,
	                          "Enable globbing the filesystem (if possible) to find the latest version metadata. This "
	                          "could result in reading an uncommitted version.",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false));
	config.AddExtensionOption(
	    SKIP_PUFFIN_VERIFICATION_CONFIG_VARIABLE,
	    "When true (default), trust the deletion-vector offset and length recorded in the manifest and skip "
	    "structural Puffin footer verification. Set to false to require a valid Puffin footer; this rejects "
	    "Delta deletion-vector files referenced by UniForm and legacy DuckDB bare-blob files.",
	    LogicalType::BOOLEAN, Value::BOOLEAN(DEFAULT_SKIP_PUFFIN_VERIFICATION), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption(IcebergClientCommitVerifier::SETTING_NAME,
	                          "DEBUG SETTING: also apply every table commit sent to a REST catalog client-side, and "
	                          "verify that the result matches the table metadata the catalog produced",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false));
	config.AddExtensionOption(
	    IcebergMetastoreBackend::FAULT_SETTING,
	    "DEBUG SETTING: in metastore catalogs (e.g. SQL), fail after a successful change with a "
	    "lost response ('lose_response'), and also fail checking what was applied ('unreachable')",
	    LogicalType::VARCHAR, Value());
	config.AddExtensionOption("iceberg_test_force_token_expiry",
	                          "DEBUG SETTING: force OAuth2 token expiry for testing automatic refresh",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false));
	config.AddExtensionOption(
	    DEFAULT_FORMAT_VERSION_CONFIG_VARIABLE,
	    "The Iceberg format version used when creating a new table without an explicit 'format-version' property. "
	    "Valid values are 2, 3 and 4.",
	    LogicalType::UBIGINT, Value::UBIGINT(DEFAULT_ICEBERG_FORMAT_VERSION), SetDefaultFormatVersion);
	config.AddExtensionOption(
	    "iceberg_use_metadata_log",
	    "Use metadata-log to select table metadata as of the transaction start for snapshot isolation. "
	    "Disable to accept the latest table metadata resolved by the transaction instead",
	    LogicalType::BOOLEAN, Value::BOOLEAN(true), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption(
	    METADATA_LOG_CLOCK_SKEW_CONFIG_VARIABLE,
	    "Clock-skew allowance in milliseconds when iceberg_use_metadata_log is enabled. Table metadata up to this "
	    "far after transaction start is considered visible. Set to 0 for strict timestamp comparisons.",
	    LogicalType::BIGINT, Value::BIGINT(DEFAULT_METADATA_LOG_CLOCK_SKEW_MS), SetMetadataLogClockSkew,
	    SetScope::GLOBAL);
	config.AddExtensionOption(
	    ROOT_MANIFEST_MAX_INLINED_DATA_FILES,
	    "Maximum number of live data files to inline in a V4 root manifest on append. Set to 0 to write all data "
	    "files to leaf manifests.",
	    LogicalType::UBIGINT, Value::UBIGINT(DEFAULT_ROOT_MANIFEST_MAX_INLINED_DATA_FILES));
	config.AddExtensionOption(
	    MAX_RESERVED_MANIFEST_ENTRIES_CONFIG_VARIABLE,
	    "The maximum number of manifest entries the manifest-list file counts may reserve up front for a single "
	    "manifest. Scanning a manifest that declares more entries fails; the setting can be raised up to 100000000.",
	    LogicalType::UBIGINT, Value::UBIGINT(DEFAULT_MAX_RESERVED_MANIFEST_ENTRIES), SetMaxReservedManifestEntries);
	config.AddExtensionOption(
	    IcebergWrittenFiles::SETTING,
	    "Add the data files each Iceberg write stages to the temporary table "
	    "iceberg_written_files, with their operation and written_at time, in the write's transaction",
	    LogicalType::BOOLEAN, Value::BOOLEAN(false));
	config.AddExtensionOption(
	    PARTITION_OVERWRITE_MODE_CONFIG_VARIABLE,
	    "Which rows INSERT OVERWRITE replaces in an Iceberg table: 'static' replaces the rows that match the static "
	    "values of its PARTITION clause, every row when there are none; 'dynamic' replaces the partitions that "
	    "receive rows",
	    LogicalType::VARCHAR, Value("static"), SetPartitionOverwriteMode);
	config.AddExtensionOption(ENABLE_MANIFEST_CACHE_CONFIG_VARIABLE,
	                          "Cache immutable parsed Iceberg manifests and delete candidate indexes",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(true));
	config.AddExtensionOption(ENABLE_TABLE_STATISTICS_CONFIG_VARIABLE,
	                          "Give the optimizer the distinct counts recorded in a table's statistics files",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(DEFAULT_ENABLE_TABLE_STATISTICS));
	config.AddExtensionOption("iceberg_use_server_side_scan_planning",
	                          "Whether or not to use server-side scanning planning (if available)",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption(
	    ENABLE_MULTI_FILE_SCAN_TASKS_CONFIG_VARIABLE,
	    "Execute eligible delete-free iceberg_scan_tasks descriptor lists through one Parquet multi-file scan.",
	    LogicalType::BOOLEAN, Value::BOOLEAN(DEFAULT_ENABLE_MULTI_FILE_SCAN_TASKS), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption(
	    ENABLE_SCAN_SERIALIZATION_CONFIG_VARIABLE,
	    "Enable statement-local serialization of catalog-backed Iceberg scans for logical-plan copying. When disabled, "
	    "copy-based optimizations retain the original plan.",
	    LogicalType::BOOLEAN, Value::BOOLEAN(DEFAULT_ENABLE_SCAN_SERIALIZATION), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption(
	    "iceberg_logging_post_body_truncate_limit",
	    "Maximum number of characters of a REST catalog POST body to include in Iceberg log messages. "
	    "Bodies longer than this are truncated with a trailing '... (truncated)' marker. Set to 0 to omit the body.",
	    LogicalType::UBIGINT, Value::UBIGINT(10000));
	config.AddExtensionOption(
	    "iceberg_equality_delete_fast_filter",
	    "Apply byte-comparable equality deletes through a shared columnar flat hash filter instead of a bound "
	    "expression per delete row. Unsupported types retain the upstream expression path.",
	    LogicalType::BOOLEAN, Value::BOOLEAN(true), nullptr, SetScope::GLOBAL);
	config.AddExtensionOption(
	    UNSAFE_STRUCT_NULL_DEFAULT_INTERP_CONFIG_VARIABLE,
	    "DANGEROUS TESTING-ONLY SETTING: interpret a null Iceberg STRUCT default as an empty struct whose fields "
	    "use their own defaults. The only non-null value accepted is '{}'.",
	    LogicalType::VARCHAR, Value(LogicalType::VARCHAR), SetUnsafeStructNullDefaultInterpretation, SetScope::GLOBAL);
#ifdef ICEBERG_ENABLE_EQUALITY_DELETE_WRITES
	config.AddExtensionOption(
	    ENABLE_EQUALITY_DELETES_CONFIG_VARIABLE,
	    "DANGEROUS TESTING-ONLY SETTING: when enabled, a DELETE on a v2 or v3 Iceberg table whose WHERE clause is a "
	    "pure "
	    "conjunction of equality predicates writes an Iceberg equality-delete file. Used to exercise the "
	    "equality-delete read path.",
	    LogicalType::BOOLEAN, Value::BOOLEAN(false));
#endif

	// Iceberg Types
	IcebergFixedType::Register(loader);

	// Iceberg Table Functions
	for (auto &fun : IcebergFunctions::GetTableFunctions(loader)) {
		loader.RegisterFunction(std::move(fun));
	}

	// Iceberg Scalar Functions
	for (auto &fun : IcebergFunctions::GetScalarFunctions()) {
		loader.RegisterFunction(fun);
	}

	// Iceberg COPY Function
	loader.RegisterFunction(IcebergCopyFunction::Create());
	loader.RegisterFunction(IcebergFunctions::GetMumblingCopyFunction());

	SecretType secret_type;
	secret_type.name = "iceberg";
	secret_type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	secret_type.default_provider = "config";

	loader.RegisterSecretType(secret_type);
	CreateSecretFunction secret_function = {"iceberg", "config", OAuth2Authorization::CreateCatalogSecretFunction};
	OAuth2Authorization::SetCatalogSecretParameters(secret_function);
	loader.RegisterFunction(secret_function);
	IcebergTableSecretProvider::Register(loader);

	auto &log_manager = instance.GetLogManager();
	log_manager.RegisterLogType(make_uniq<IcebergLogType>());
	log_manager.RegisterLogType(make_uniq<IcebergDataFileWrittenLogType>());
	StorageExtension::Register(config, "iceberg", make_shared_ptr<IRCStorageExtension>());
	PlannerExtension::Register(config, IcebergPlanner::Create());
	RegisterIcebergInsertOverwrite(instance);
}

void IcebergExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}
string IcebergExtension::Name() {
	return "iceberg";
}

} // namespace duckdb

extern "C" {
DUCKDB_CPP_EXTENSION_ENTRY(iceberg, loader) {
	LoadInternal(loader);
}
}
