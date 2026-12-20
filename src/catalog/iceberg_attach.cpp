#include "catalog/iceberg_attach.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/common/types/value.hpp"

#include "catalog/metastore/sql/iceberg_sql_metastore.hpp"
#include "catalog/iceberg_catalog.hpp"
#include "catalog/rest/iceberg_rest_backend.hpp"
#include "iceberg_logging.hpp"

namespace duckdb {

IcebergAttachInput::IcebergAttachInput(ClientContext &context, AttachedDatabase &db, const string &name,
                                       AttachInfo &info, AttachOptions &options)
    : context(context), db(db), name(name), info(info), options(options) {
}

namespace {

template <class T>
struct AttachOptionValue {
	const char *spelling;
	T value;
};

static constexpr AttachOptionValue<IcebergTableResolution> TABLE_RESOLUTIONS[] = {
    {"lazy", IcebergTableResolution::LAZY}, {"eager", IcebergTableResolution::EAGER}};
static constexpr AttachOptionValue<IcebergDefaultSchemaPolicy> DEFAULT_SCHEMA_POLICIES[] = {
    {"error", IcebergDefaultSchemaPolicy::THROW},
    {"create", IcebergDefaultSchemaPolicy::CREATE},
    {"unenforced", IcebergDefaultSchemaPolicy::UNENFORCED}};
static constexpr AttachOptionValue<IcebergIdentifierCase> IDENTIFIER_CASES[] = {
    {"preserve_case", IcebergIdentifierCase::PRESERVE_CASE}, {"lowercase", IcebergIdentifierCase::LOWERCASE}};

template <class T, size_t N>
static T ParseEnumOption(const string &name, const Value &argument, const AttachOptionValue<T> (&options)[N]) {
	auto value = StringUtil::Lower(argument.ToString());
	for (auto &option : options) {
		if (value == option.spelling) {
			return option.value;
		}
	}
	auto accepted = StringUtil::Join(options, ", ", [](const auto &option) { return option.spelling; });
	throw InvalidConfigurationException("Unrecognized '%s' (%s), accepted options are: %s", name, value, accepted);
}

} // namespace

bool IcebergAttachInput::ParseGenericOption(const string &lower_name, const Value &argument) {
	if (lower_name == "table_resolution") {
		attach_options.table_resolution = ParseEnumOption(lower_name, argument, TABLE_RESOLUTIONS);
	} else if (lower_name == "default_schema") {
		if (argument.IsNull()) {
			default_schema = std::nullopt;
			return true;
		}
		auto schema_name = argument.ToString();
		if (schema_name.empty()) {
			default_schema = std::nullopt;
			return true;
		}
		default_schema = Identifier(schema_name);
	} else if (lower_name == "default_schema_policy") {
		attach_options.default_schema_policy = ParseEnumOption(lower_name, argument, DEFAULT_SCHEMA_POLICIES);
	} else if (lower_name == "identifier_case") {
		attach_options.identifier_case = ParseEnumOption(lower_name, argument, IDENTIFIER_CASES);
	} else {
		return false;
	}
	return true;
}

void IcebergAttachInput::VerifyDefaultSchemaPolicy() const {
	if (!client_options.count("default_schema_policy")) {
		return;
	}
	if (!client_options.count("default_schema")) {
		throw InvalidConfigurationException("DEFAULT_SCHEMA_POLICY requires DEFAULT_SCHEMA");
	}
	// an empty DEFAULT_SCHEMA means no default schema, which leaves nothing to check or create
	if (!default_schema && attach_options.default_schema_policy != IcebergDefaultSchemaPolicy::UNENFORCED) {
		throw InvalidConfigurationException(
		    "DEFAULT_SCHEMA_POLICY 'error' or 'create' requires a non-empty DEFAULT_SCHEMA");
	}
}

namespace {

using IcebergBackendFactory = unique_ptr<IcebergCatalogBackend> (*)(IcebergAttachInput &input);

//! A value of the CATALOG_TYPE option, and the backend it attaches
struct IcebergCatalogTypeEntry {
	const char *name;
	IcebergBackendFactory create;
};

unique_ptr<IcebergCatalogBackend> CreateRestBackend(IcebergAttachInput &input) {
	auto backend = make_uniq<IcebergRestBackend>(Identifier(input.name));
	backend->Attach(input);
	return std::move(backend);
}

const IcebergCatalogTypeEntry CATALOG_TYPES[] = {{"rest", CreateRestBackend},
                                                 {"sql", IcebergSqlMetastore::CreateBackend},
                                                 {"jdbc", IcebergSqlMetastore::CreateBackend}};

//! Takes the CATALOG_TYPE option out of the ATTACH options, and returns the backend factory it selects (REST by
//! default)
IcebergBackendFactory TakeBackendFactory(unordered_map<string, Value> &client_options) {
	auto entry = client_options.find("catalog_type");
	if (entry == client_options.end()) {
		return CreateRestBackend;
	}
	auto catalog_type = StringUtil::Lower(entry->second.ToString());
	client_options.erase(entry);
	for (auto &type : CATALOG_TYPES) {
		if (catalog_type == type.name) {
			return type.create;
		}
	}
	auto accepted =
	    StringUtil::Join(CATALOG_TYPES, ", ", [](const IcebergCatalogTypeEntry &type) { return type.name; });
	throw InvalidConfigurationException("Unrecognized 'catalog_type' (%s), accepted options are: %s", catalog_type,
	                                    accepted);
}

} // namespace

//! Sets the catalog's default schema, and checks that it exists (or creates it) as DEFAULT_SCHEMA_POLICY says
static void SetDefaultSchema(ClientContext &context, IcebergCatalog &catalog, IcebergAttachInput &input,
                             AttachOptions &options) {
	auto default_schema = input.default_schema;
	if (default_schema) {
		default_schema = Identifier(catalog.FoldIdentifier(default_schema->GetIdentifierName()));
	}
	catalog.default_schema = default_schema;
	auto policy = input.attach_options.default_schema_policy;
	if (!default_schema) {
		return;
	}
	auto &schema_name = default_schema->GetIdentifierName();
	auto &catalog_backend = catalog.GetBackend();
	auto ns = catalog_backend.ParseNamespace(schema_name);
	switch (policy) {
	case IcebergDefaultSchemaPolicy::UNENFORCED:
		// no round trip here: IcebergSchemaSet verifies the default schema on its first lookup
		return;
	case IcebergDefaultSchemaPolicy::THROW:
		if (!catalog_backend.NamespaceExists(context, ns)) {
			throw InvalidConfigurationException(
			    "default_schema '%s' does not exist. ATTACH with no DEFAULT_SCHEMA to successfully attach, or with "
			    "DEFAULT_SCHEMA_POLICY 'create' to create it",
			    schema_name);
		}
		return;
	case IcebergDefaultSchemaPolicy::CREATE: {
		// check before creating: a create of an existing namespace costs a 409 plus a re-check
		if (catalog_backend.NamespaceExists(context, ns)) {
			return;
		}
		if (options.access_mode == AccessMode::READ_ONLY) {
			throw InvalidConfigurationException("default_schema '%s' does not exist, and DEFAULT_SCHEMA_POLICY "
			                                    "'create' cannot create it on a READ_ONLY attach",
			                                    schema_name);
		}
		catalog_backend.CreateNamespace(context, ns);
		return;
	}
	}
	throw InternalException("Unknown IcebergDefaultSchemaPolicy");
}

unique_ptr<Catalog> IcebergAttach::Attach(optional_ptr<StorageExtensionInfo> storage_info, ClientContext &context,
                                          AttachedDatabase &db, const string &name, AttachInfo &info,
                                          AttachOptions &options) {
	IcebergAttachInput input(context, db, name, info, options);
	input.client_options = NormalizeIcebergAttachOptions(info.options);
	auto create_backend = TakeBackendFactory(input.client_options);
	auto backend = create_backend(input);
	auto catalog =
	    make_uniq<IcebergCatalog>(db, options.access_mode, input.attach_options, info.path, std::move(backend));
	catalog->SetAttachOptions(options.options);
	try {
		SetDefaultSchema(context, *catalog, input, options);
	} catch (std::exception &ex) {
		// The attach fails: release what the backend acquired (e.g. the database a SQL catalog is stored in)
		ErrorData error(ex);
		DUCKDB_LOG(context, IcebergLogType, "Iceberg %s '%s' could not be attached, releasing its resources: %s",
		           catalog->GetBackend().Name(), name, error.RawMessage());
		catalog->OnDetach(context);
		throw;
	}
	return std::move(catalog);
}

} // namespace duckdb
