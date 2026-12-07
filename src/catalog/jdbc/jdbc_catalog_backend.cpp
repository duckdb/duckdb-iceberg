#include "catalog/jdbc/jdbc_catalog_backend.hpp"

#include "catalog/iceberg_metadata_committer.hpp"
#include "catalog/iceberg_namespace_utils.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/iceberg_table_metadata_cache.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/logging/logger.hpp"
#include "iceberg_logging.hpp"
#include "maintenance/expire_snapshots_cleanup.hpp"

#include <filesystem>
#include <set>
#include <unordered_set>

namespace duckdb {

namespace {

struct JdbcCasConflictException : public std::runtime_error {
	string error_type;
	JdbcCasConflictException(string type, const string &msg)
	    : std::runtime_error(msg), error_type(std::move(type)) {
	}
};

rest_api_objects::IcebergErrorResponse MakeError(int32_t code, const string &type, const string &message) {
	rest_api_objects::IcebergErrorResponse err;
	err._error.code = code;
	err._error.type = type;
	err._error.message = message;
	return err;
}

CommitResult MakeConflictResult(const string &error_type, const string &message) {
	CommitResult res;
	res.success = false;
	res.status = HTTPStatusCode::Conflict_409;
	res.reason = "Conflict";
	res.error_ = MakeError(409, error_type, message);
	return res;
}

string StripTrailingSlashes(string path) {
	while (!path.empty() && (path.back() == '/' || path.back() == '\\')) {
		path.pop_back();
	}
	return path;
}

void BestEffortDeleteFiles(ClientContext &context, FileSystem &fs, const vector<string> &paths) {
	if (paths.empty()) {
		return;
	}
	unordered_set<string> seen;
	vector<string> unique_paths;
	unique_paths.reserve(paths.size());
	for (const auto &p : paths) {
		if (!p.empty() && seen.insert(p).second) {
			unique_paths.push_back(p);
		}
	}
	if (unique_paths.empty()) {
		return;
	}
	try {
		fs.RemoveFiles(unique_paths);
	} catch (std::exception &ex) {
		DUCKDB_LOG(context, IcebergLogType, "JDBC catalog best-effort cleanup failed for %llu file(s): %s",
		           static_cast<uint64_t>(unique_paths.size()), ex.what());
	}
}

void BestEffortDeleteFile(ClientContext &context, FileSystem &fs, const string &path) {
	if (path.empty()) {
		return;
	}
	BestEffortDeleteFiles(context, fs, {path});
}

int64_t CurrentEpochMs() {
	return Timestamp::GetEpochMs(Timestamp::GetCurrentTimestamp());
}

string NormalizeWarehousePath(string path) {
	path = StripTrailingSlashes(std::move(path));
	if (!path.empty() && !FileSystem::IsRemoteFile(path) && !StringUtil::StartsWith(path, "file://")) {
		std::error_code ec;
		auto abs_path = std::filesystem::absolute(std::filesystem::path(path), ec);
		if (!ec) {
			return StripTrailingSlashes(abs_path.string());
		}
	}
	return path;
}

} // namespace

JdbcCatalogBackend::JdbcCatalogBackend(IcebergCatalog &catalog, string catalog_name, string warehouse,
                                       unique_ptr<JdbcConnection> connection, JdbcSchemaVersion schema_version)
    : catalog(catalog), catalog_name(std::move(catalog_name)), warehouse(NormalizeWarehousePath(std::move(warehouse))),
      connection(std::move(connection)), schema_version(schema_version) {
}

string JdbcCatalogBackend::JoinNamespace(const vector<string> &ns) const {
	return IcebergNamespaceUtils::JoinNamespace(ns, catalog.namespace_separator);
}

vector<string> JdbcCatalogBackend::SplitNamespace(const string &joined) const {
	return IcebergNamespaceUtils::SplitNamespace(joined, catalog.namespace_separator);
}

string JdbcCatalogBackend::TableTypePredicate() const {
	if (schema_version == JdbcSchemaVersion::V1) {
		return " AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL)";
	}
	return "";
}

string JdbcCatalogBackend::ResolveTableLocation(const vector<string> &ns, const string &table_name,
                                                const string &explicit_location) const {
	if (!explicit_location.empty()) {
		return StripTrailingSlashes(explicit_location);
	}
	if (catalog.attach_options.default_table_location_from_namespace) {
		auto joined_ns = JoinNamespace(ns);
		auto sql = StringUtil::Format("SELECT property_value FROM %s WHERE catalog_name = $1 AND namespace = $2 AND "
		                              "lower(property_key) = 'location'",
		                              connection->QualifiedTable("iceberg_namespace_properties"));
		auto res = connection->Query(sql, {Value(catalog_name), Value(joined_ns)});
		if (!res->HasError() && res->RowCount() > 0 && !res->Collection().GetValue(0, 0).IsNull()) {
			auto ns_loc = StripTrailingSlashes(res->Collection().GetValue(0, 0).ToString());
			if (!ns_loc.empty()) {
				return ns_loc + "/" + table_name;
			}
		}
	}
	auto ns_path = StringUtil::Join(ns, "/");
	return warehouse + "/" + ns_path + "/" + table_name;
}

optional<string> JdbcCatalogBackend::LookupMetadataLocationLocked(JdbcConnection &tx, const string &joined_ns,
                                                                  const string &name,
                                                                  const string &expected_type) const {
	string type_clause;
	if (schema_version == JdbcSchemaVersion::V1) {
		if (expected_type == "TABLE") {
			type_clause = " AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL)";
		} else if (expected_type == "VIEW") {
			type_clause = " AND iceberg_type = 'VIEW'";
		}
	} else if (expected_type == "VIEW") {
		return nullopt;
	}
	auto sql = StringUtil::Format(
	    "SELECT metadata_location FROM %s WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3%s",
	    tx.QualifiedTable("iceberg_tables"), type_clause);
	auto res = tx.QueryLocked(sql, {Value(catalog_name), Value(joined_ns), Value(name)});
	if (res->HasError()) {
		throw IOException("JDBC catalog lookup failed: %s", res->GetError());
	}
	if (res->RowCount() == 0 || res->Collection().GetValue(0, 0).IsNull()) {
		return nullopt;
	}
	return res->Collection().GetValue(0, 0).ToString();
}

optional<string> JdbcCatalogBackend::LookupMetadataLocation(const string &joined_ns, const string &name,
                                                            const string &expected_type) const {
	string type_clause;
	if (schema_version == JdbcSchemaVersion::V1) {
		if (expected_type == "TABLE") {
			type_clause = " AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL)";
		} else if (expected_type == "VIEW") {
			type_clause = " AND iceberg_type = 'VIEW'";
		}
	} else if (expected_type == "VIEW") {
		return nullopt;
	}
	auto sql = StringUtil::Format(
	    "SELECT metadata_location FROM %s WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3%s",
	    connection->QualifiedTable("iceberg_tables"), type_clause);
	auto res = connection->Query(sql, {Value(catalog_name), Value(joined_ns), Value(name)});
	if (res->HasError()) {
		throw IOException("JDBC catalog lookup failed: %s", res->GetError());
	}
	if (res->RowCount() == 0 || res->Collection().GetValue(0, 0).IsNull()) {
		return nullopt;
	}
	return res->Collection().GetValue(0, 0).ToString();
}

//===--------------------------------------------------------------------===//
// Capabilities
//===--------------------------------------------------------------------===//

bool JdbcCatalogBackend::SupportsMultiTableCommit() const {
	return !catalog.attach_options.disable_multi_table_commit;
}

bool JdbcCatalogBackend::SupportsTableCommit() const {
	return true;
}

bool JdbcCatalogBackend::SupportsViews() const {
	return schema_version == JdbcSchemaVersion::V1;
}

bool JdbcCatalogBackend::SupportsListViews() const {
	return schema_version == JdbcSchemaVersion::V1;
}

bool JdbcCatalogBackend::SupportsCreateViews() const {
	return schema_version == JdbcSchemaVersion::V1;
}

bool JdbcCatalogBackend::SupportsNestedNamespaces() const {
	return catalog.attach_options.support_nested_namespaces;
}

bool JdbcCatalogBackend::SupportsStagedCreate() const {
	return catalog.attach_options.stage_create_tables;
}

bool JdbcCatalogBackend::SupportsNamespaceProperties() const {
	return true;
}

bool JdbcCatalogBackend::SupportsVendedCredentials() const {
	return false;
}

bool JdbcCatalogBackend::SupportsServerSideScanPlanning() const {
	return false;
}

string JdbcCatalogBackend::GetEndpointDescription() const {
	return StringUtil::Format("jdbc:%s (%s)", catalog_name, connection->ParsedUri().target);
}

//===--------------------------------------------------------------------===//
// Namespaces
//===--------------------------------------------------------------------===//

IcebergListSchemasResult JdbcCatalogBackend::ListSchemas(ClientContext &context, const vector<string> &parent) {
	auto ns_tbl = connection->QualifiedTable("iceberg_namespace_properties");
	auto tbl_tbl = connection->QualifiedTable("iceberg_tables");

	string sql;
	vector<Value> params;
	params.push_back(Value(catalog_name));
	if (parent.empty()) {
		sql = StringUtil::Format("SELECT DISTINCT namespace FROM %s WHERE catalog_name = $1 "
		                         "UNION "
		                         "SELECT DISTINCT table_namespace FROM %s WHERE catalog_name = $1",
		                         ns_tbl, tbl_tbl);
	} else {
		auto parent_joined = JoinNamespace(parent);
		auto escaped_prefix = JdbcSqlDialect::EscapeLikePattern(parent_joined + catalog.namespace_separator) + "%";
		params.push_back(Value(escaped_prefix));
		sql = StringUtil::Format(
		    "SELECT DISTINCT namespace FROM %s WHERE catalog_name = $1 AND namespace LIKE $2 ESCAPE '\\' "
		    "UNION "
		    "SELECT DISTINCT table_namespace FROM %s WHERE catalog_name = $1 AND table_namespace LIKE $2 ESCAPE '\\'",
		    ns_tbl, tbl_tbl);
	}

	auto res = connection->Query(sql, params);
	if (res->HasError()) {
		throw IOException("JDBC catalog ListSchemas failed: %s", res->GetError());
	}

	std::set<vector<string>> unique_namespaces;
	for (idx_t row = 0; row < res->RowCount(); row++) {
		if (res->Collection().GetValue(0, row).IsNull()) {
			continue;
		}
		auto joined = res->Collection().GetValue(0, row).ToString();
		if (joined.empty()) {
			continue;
		}
		auto parts = SplitNamespace(joined);
		if (parts.empty()) {
			continue;
		}
		if (!SupportsNestedNamespaces() && parts.size() > parent.size() + 1) {
			parts.resize(parent.size() + 1);
		}
		unique_namespaces.insert(std::move(parts));
	}

	IcebergListSchemasResult schemas;
	schemas.reserve(unique_namespaces.size());
	for (auto &parts : unique_namespaces) {
		IRCAPISchema entry;
		entry.catalog_name = catalog.GetName().GetIdentifierName();
		entry.items = parts;
		schemas.push_back(std::move(entry));
	}
	return schemas;
}

bool JdbcCatalogBackend::SchemaExists(ClientContext &context, const vector<string> &ns) {
	if (ns.empty()) {
		return false;
	}
	auto joined = JoinNamespace(ns);
	auto ns_tbl = connection->QualifiedTable("iceberg_namespace_properties");
	auto tbl_tbl = connection->QualifiedTable("iceberg_tables");
	auto sql = StringUtil::Format("SELECT 1 FROM %s WHERE catalog_name = $1 AND namespace = $2 "
	                              "UNION ALL "
	                              "SELECT 1 FROM %s WHERE catalog_name = $1 AND table_namespace = $2 "
	                              "LIMIT 1",
	                              ns_tbl, tbl_tbl);
	auto res = connection->Query(sql, {Value(catalog_name), Value(joined)});
	if (res->HasError()) {
		throw IOException("JDBC catalog SchemaExists failed: %s", res->GetError());
	}
	return res->RowCount() > 0;
}

APIResult<unique_ptr<const rest_api_objects::GetNamespaceResponse>>
JdbcCatalogBackend::GetSchemaProperties(ClientContext &context, const vector<string> &ns) {
	APIResult<unique_ptr<const rest_api_objects::GetNamespaceResponse>> ret;
	if (!SchemaExists(context, ns)) {
		ret.status_ = HTTPStatusCode::NotFound_404;
		ret.error_ = MakeError(404, "NoSuchNamespaceException",
		                       StringUtil::Format("Namespace does not exist: %s", StringUtil::Join(ns, ".")));
		return ret;
	}
	auto joined = JoinNamespace(ns);
	auto sql = StringUtil::Format(
	    "SELECT property_key, property_value FROM %s WHERE catalog_name = $1 AND namespace = $2",
	    connection->QualifiedTable("iceberg_namespace_properties"));
	auto res = connection->Query(sql, {Value(catalog_name), Value(joined)});
	if (res->HasError()) {
		throw IOException("JDBC catalog GetSchemaProperties failed: %s", res->GetError());
	}

	auto response = make_uniq<rest_api_objects::GetNamespaceResponse>();
	response->_namespace.value = ns;
	response->properties.emplace();
	for (idx_t row = 0; row < res->RowCount(); row++) {
		if (res->Collection().GetValue(0, row).IsNull()) {
			continue;
		}
		auto key = res->Collection().GetValue(0, row).ToString();
		auto val = res->Collection().GetValue(1, row).IsNull() ? "" : res->Collection().GetValue(1, row).ToString();
		response->properties->emplace(std::move(key), std::move(val));
	}
	ret.status_ = HTTPStatusCode::OK_200;
	ret.result_ = std::move(response);
	return ret;
}

bool JdbcCatalogBackend::CreateSchema(ClientContext &context, const rest_api_objects::CreateNamespaceRequest &request) {
	auto joined = JoinNamespace(request._namespace.value);
	bool created = false;
	connection->ExecuteInTransaction([&](JdbcConnection &tx) {
		auto ns_tbl = tx.QualifiedTable("iceberg_namespace_properties");
		auto tbl_tbl = tx.QualifiedTable("iceberg_tables");
		auto check_sql = StringUtil::Format("SELECT 1 FROM %s WHERE catalog_name = $1 AND namespace = $2 "
		                                    "UNION ALL "
		                                    "SELECT 1 FROM %s WHERE catalog_name = $1 AND table_namespace = $2 "
		                                    "LIMIT 1",
		                                    ns_tbl, tbl_tbl);
		auto exists = tx.QueryLocked(check_sql, {Value(catalog_name), Value(joined)});
		if (exists->HasError()) {
			throw IOException("JDBC catalog CreateSchema check failed: %s", exists->GetError());
		}
		if (exists->RowCount() > 0) {
			created = false;
			return;
		}

		auto upsert_sql = tx.Dialect().UpsertNamespacePropertySQL(tx.DbAlias());
		auto sentinel_res =
		    tx.QueryLocked(upsert_sql, {Value(catalog_name), Value(joined), Value(JdbcSchema::NAMESPACE_EXISTS_KEY),
		                                Value(JdbcSchema::NAMESPACE_EXISTS_VALUE)});
		if (sentinel_res->HasError()) {
			throw IOException("JDBC catalog CreateSchema failed: %s", sentinel_res->GetError());
		}
		if (request.properties) {
			for (const auto &kv : *request.properties) {
				auto prop_res =
				    tx.QueryLocked(upsert_sql, {Value(catalog_name), Value(joined), Value(kv.first), Value(kv.second)});
				if (prop_res->HasError()) {
					throw IOException("JDBC catalog CreateSchema property insert failed: %s", prop_res->GetError());
				}
			}
		}
		created = true;
	});
	return created;
}

void JdbcCatalogBackend::DropSchema(ClientContext &context, const vector<string> &ns) {
	auto joined = JoinNamespace(ns);
	auto escaped_prefix = JdbcSqlDialect::EscapeLikePattern(joined + catalog.namespace_separator) + "%";
	connection->ExecuteInTransaction([&](JdbcConnection &tx) {
		auto ns_tbl = tx.QualifiedTable("iceberg_namespace_properties");
		auto tbl_tbl = tx.QualifiedTable("iceberg_tables");

		auto tbl_check = tx.QueryLocked(
		    StringUtil::Format("SELECT COUNT(*) FROM %s WHERE catalog_name = $1 AND "
		                       "(table_namespace = $2 OR table_namespace LIKE $3 ESCAPE '\\')",
		                       tbl_tbl),
		    {Value(catalog_name), Value(joined), Value(escaped_prefix)});
		if (tbl_check->HasError()) {
			throw IOException("JDBC catalog DropSchema table check failed: %s", tbl_check->GetError());
		}
		if (tbl_check->RowCount() > 0 && tbl_check->Collection().GetValue(0, 0).GetValue<int64_t>() > 0) {
			throw CatalogException("Namespace \"%s\" is not empty", StringUtil::Join(ns, "."));
		}

		auto child_check = tx.QueryLocked(
		    StringUtil::Format(
		        "SELECT COUNT(*) FROM %s WHERE catalog_name = $1 AND namespace LIKE $2 ESCAPE '\\'", ns_tbl),
		    {Value(catalog_name), Value(escaped_prefix)});
		if (child_check->HasError()) {
			throw IOException("JDBC catalog DropSchema child namespace check failed: %s", child_check->GetError());
		}
		if (child_check->RowCount() > 0 && child_check->Collection().GetValue(0, 0).GetValue<int64_t>() > 0) {
			throw CatalogException("Cannot drop schema \"%s\": child namespaces exist", StringUtil::Join(ns, "."));
		}

		auto del_res = tx.QueryLocked(
		    StringUtil::Format("DELETE FROM %s WHERE catalog_name = $1 AND namespace = $2", ns_tbl),
		    {Value(catalog_name), Value(joined)});
		if (del_res->HasError()) {
			throw IOException("JDBC catalog DropSchema failed: %s", del_res->GetError());
		}
	});
}

void JdbcCatalogBackend::UpdateSchemaProperties(ClientContext &context, const vector<string> &ns,
                                                const rest_api_objects::UpdateNamespacePropertiesRequest &request) {
	auto joined = JoinNamespace(ns);
	connection->ExecuteInTransaction([&](JdbcConnection &tx) {
		auto ns_tbl = tx.QualifiedTable("iceberg_namespace_properties");
		auto tbl_tbl = tx.QualifiedTable("iceberg_tables");
		auto exists = tx.QueryLocked(
		    StringUtil::Format("SELECT 1 FROM %s WHERE catalog_name = $1 AND namespace = $2 "
		                       "UNION ALL "
		                       "SELECT 1 FROM %s WHERE catalog_name = $1 AND table_namespace = $2 "
		                       "LIMIT 1",
		                       ns_tbl, tbl_tbl),
		    {Value(catalog_name), Value(joined)});
		if (exists->HasError()) {
			throw IOException("JDBC catalog UpdateSchemaProperties existence check failed: %s", exists->GetError());
		}
		if (exists->RowCount() == 0) {
			throw CatalogException("Namespace '%s' does not exist", StringUtil::Join(ns, "."));
		}

		auto upsert_sql = tx.Dialect().UpsertNamespacePropertySQL(tx.DbAlias());
		// Ensure sentinel exists so removing all user properties never deletes the namespace.
		auto sentinel_res =
		    tx.QueryLocked(upsert_sql, {Value(catalog_name), Value(joined), Value(JdbcSchema::NAMESPACE_EXISTS_KEY),
		                                Value(JdbcSchema::NAMESPACE_EXISTS_VALUE)});
		if (sentinel_res->HasError()) {
			throw IOException("JDBC catalog UpdateSchemaProperties sentinel upsert failed: %s",
			                  sentinel_res->GetError());
		}

		if (request.removals) {
			auto del_sql = StringUtil::Format(
			    "DELETE FROM %s WHERE catalog_name = $1 AND namespace = $2 AND property_key = $3", ns_tbl);
			for (const auto &key : *request.removals) {
				if (key == JdbcSchema::NAMESPACE_EXISTS_KEY) {
					continue;
				}
				auto del_res = tx.QueryLocked(del_sql, {Value(catalog_name), Value(joined), Value(key)});
				if (del_res->HasError()) {
					throw IOException("JDBC catalog UpdateSchemaProperties delete failed: %s", del_res->GetError());
				}
			}
		}
		if (request.updates) {
			for (const auto &kv : *request.updates) {
				auto up_res =
				    tx.QueryLocked(upsert_sql, {Value(catalog_name), Value(joined), Value(kv.first), Value(kv.second)});
				if (up_res->HasError()) {
					throw IOException("JDBC catalog UpdateSchemaProperties upsert failed: %s", up_res->GetError());
				}
			}
		}
	});
}

//===--------------------------------------------------------------------===//
// Tables
//===--------------------------------------------------------------------===//

IcebergListTablesResult JdbcCatalogBackend::ListTables(ClientContext &context, const vector<string> &ns,
                                                       bool allow_forbidden) {
	auto joined = JoinNamespace(ns);
	auto sql = StringUtil::Format("SELECT table_name FROM %s WHERE catalog_name = $1 AND table_namespace = $2%s "
	                              "ORDER BY table_name",
	                              connection->QualifiedTable("iceberg_tables"), TableTypePredicate());
	auto res = connection->Query(sql, {Value(catalog_name), Value(joined)});
	if (res->HasError()) {
		throw IOException("JDBC catalog ListTables failed: %s", res->GetError());
	}
	vector<rest_api_objects::TableIdentifier> identifiers;
	identifiers.reserve(res->RowCount());
	for (idx_t row = 0; row < res->RowCount(); row++) {
		rest_api_objects::TableIdentifier id;
		id._namespace.value = ns;
		id.name = res->Collection().GetValue(0, row).ToString();
		identifiers.push_back(std::move(id));
	}
	return identifiers;
}

bool JdbcCatalogBackend::TableExists(ClientContext &context, const vector<string> &ns, const string &table_name) {
	return LookupMetadataLocation(JoinNamespace(ns), table_name, "TABLE").has_value();
}

IcebergLoadTableResult JdbcCatalogBackend::LoadTable(ClientContext &context, const vector<string> &ns,
                                                     const string &table_name,
                                                     const shared_ptr<const IcebergLoadTableResponse> &cached_result,
                                                     const string &etag) {
	IcebergLoadTableResult ret;
	auto joined = JoinNamespace(ns);
	auto metadata_location = LookupMetadataLocation(joined, table_name, "TABLE");
	if (!metadata_location) {
		ret.status_ = HTTPStatusCode::NotFound_404;
		ret.error_ = MakeError(
		    404, "NoSuchTableException",
		    StringUtil::Format("Table does not exist: %s.%s", StringUtil::Join(ns, "."), table_name));
		return ret;
	}

	if (cached_result && !etag.empty() && etag == *metadata_location) {
		ret.status_ = HTTPStatusCode::NotModified_304;
		ret.result_ = cached_result;
		ret.etag = *metadata_location;
		return ret;
	}

	auto &fs = FileSystem::GetFileSystem(context);
	auto parsed = IcebergMetadataCommitter::ReadTableMetadata(fs, *metadata_location);

	rest_api_objects::LoadTableResult load_res;
	load_res.metadata_location = *metadata_location;
	load_res.metadata = std::move(parsed.metadata);
	ret.status_ = HTTPStatusCode::OK_200;
	ret.result_ = make_shared_ptr<const IcebergLoadTableResponse>(std::move(load_res));
	ret.etag = *metadata_location;
	return ret;
}

rest_api_objects::LoadTableResult JdbcCatalogBackend::CreateTable(ClientContext &context, const vector<string> &ns,
                                                                  const IcebergCreateTableRequest &request) {
	auto joined = JoinNamespace(ns);
	if (!SchemaExists(context, ns)) {
		throw CatalogException("Namespace '%s' does not exist", StringUtil::Join(ns, "."));
	}
	const auto &table_name = request.GetName();
	auto resolved_location = ResolveTableLocation(ns, table_name, request.GetLocation());
	int64_t now_ms = CurrentEpochMs();

	auto metadata = IcebergMetadataCommitter::InitializeTableMetadata(request, resolved_location, now_ms);

	auto &fs = FileSystem::GetFileSystem(context);
	if (!FileSystem::IsRemoteFile(resolved_location) || StringUtil::StartsWith(resolved_location, "file://")) {
		string local_loc = StringUtil::StartsWith(resolved_location, "file://") ? resolved_location.substr(7)
		                                                                        : resolved_location;
		fs.CreateDirectoriesRecursive(local_loc + "/metadata");
		fs.CreateDirectoriesRecursive(local_loc + "/data");
	}

	if (catalog.attach_options.stage_create_tables) {
		// Staged create: check for conflict, return initialized metadata without inserting into iceberg_tables yet.
		if (LookupMetadataLocation(joined, table_name, "").has_value()) {
			throw CatalogException("Table \"%s\" already exists", table_name);
		}
		rest_api_objects::LoadTableResult load_res;
		load_res.metadata = std::move(metadata);
		return load_res;
	}

	// Non-staged create: write 00000-<uuid>[.gz].metadata.json and INSERT into iceberg_tables immediately.
	auto codec = IcebergMetadataCommitter::ResolveCompressionCodec(metadata.properties);
	auto meta_location = IcebergMetadataCommitter::BuildMetadataFilePath(resolved_location, 0, codec);
	auto meta_json = IcebergMetadataCommitter::SerializeTableMetadata(metadata);

	IcebergMetadataCommitter::WriteMetadataFile(fs, meta_location, meta_json, codec);

	try {
		connection->ExecuteInTransaction([&](JdbcConnection &tx) {
			auto tbl = tx.QualifiedTable("iceberg_tables");
			string sql;
			if (schema_version == JdbcSchemaVersion::V1) {
				sql = StringUtil::Format(
				    "INSERT INTO %s (catalog_name, table_namespace, table_name, metadata_location, "
				    "previous_metadata_location, iceberg_type) VALUES ($1, $2, $3, $4, NULL, 'TABLE')",
				    tbl);
			} else {
				sql = StringUtil::Format("INSERT INTO %s (catalog_name, table_namespace, table_name, "
				                         "metadata_location, previous_metadata_location) VALUES ($1, $2, $3, $4, NULL)",
				                         tbl);
			}
			auto res = tx.QueryLocked(sql, {Value(catalog_name), Value(joined), Value(table_name), Value(meta_location)});
			if (res->HasError()) {
				if (JdbcSqlDialect::IsUniqueConstraintError(res->GetError())) {
					throw CatalogException("Table \"%s\" already exists", table_name);
				}
				throw IOException("JDBC catalog CreateTable insert failed: %s", res->GetError());
			}
		});
	} catch (...) {
		BestEffortDeleteFile(context, fs, meta_location);
		throw;
	}

	rest_api_objects::LoadTableResult load_res;
	load_res.metadata_location = meta_location;
	load_res.metadata = std::move(metadata);
	return load_res;
}

CommitResult JdbcCatalogBackend::CommitTable(ClientContext &context, const vector<string> &ns, const string &table_name,
                                             const rest_api_objects::CommitTableRequest &request) {
	rest_api_objects::CommitTransactionRequest tx_req;
	auto change = request.Copy();
	if (!change.identifier) {
		change.identifier.emplace();
		change.identifier->_namespace.value = ns;
		change.identifier->name = table_name;
	}
	tx_req.table_changes.push_back(std::move(change));
	return CommitMultiTable(context, tx_req);
}

CommitResult JdbcCatalogBackend::CommitMultiTable(ClientContext &context,
                                                  const rest_api_objects::CommitTransactionRequest &request) {
	if (request.table_changes.empty()) {
		CommitResult ok;
		ok.success = true;
		ok.status = HTTPStatusCode::OK_200;
		return ok;
	}

	struct PreparedTableCommit {
		string joined_ns;
		string table_name;
		optional<string> old_metadata_location;
		TableCommitPlan plan;
	};

	auto &fs = FileSystem::GetFileSystem(context);
	int64_t now_ms = CurrentEpochMs();
	vector<PreparedTableCommit> prepared;
	prepared.reserve(request.table_changes.size());
	vector<string> written_files;

	try {
		for (const auto &change : request.table_changes) {
			if (!change.identifier) {
				throw InvalidInputException("CommitTableRequest is missing table identifier");
			}
			const auto &ns = change.identifier->_namespace.value;
			const auto &tname = change.identifier->name;
			auto joined_ns = JoinNamespace(ns);

			auto current_loc = LookupMetadataLocation(joined_ns, tname, "TABLE");
			optional<ParsedTableMetadata> parsed_current;
			optional<rest_api_objects::TableMetadata> current_meta;
			if (current_loc) {
				parsed_current = IcebergMetadataCommitter::ReadTableMetadata(fs, *current_loc);
				current_meta = parsed_current->metadata.Copy();
			} else {
				// Also check if a view with the same name exists (prevent table/view collision).
				if (LookupMetadataLocation(joined_ns, tname, "").has_value()) {
					BestEffortDeleteFiles(context, fs, written_files);
					return MakeConflictResult("AlreadyExistsException",
					                          StringUtil::Format("Entry '%s.%s' already exists", joined_ns, tname));
				}
			}

			auto req_check = IcebergMetadataCommitter::CheckTableRequirements(current_meta, change.requirements);
			if (!req_check.ok) {
				BestEffortDeleteFiles(context, fs, written_files);
				return MakeConflictResult(req_check.error_type, req_check.error_message);
			}

			auto plan = IcebergMetadataCommitter::ApplyTableUpdates(parsed_current, change.updates, now_ms);
			IcebergMetadataCommitter::WriteMetadataFile(fs, plan.new_metadata_location, plan.new_metadata_json,
			                                            plan.compression_codec);
			written_files.push_back(plan.new_metadata_location);

			prepared.push_back(PreparedTableCommit {std::move(joined_ns), tname, std::move(current_loc),
			                                        std::move(plan)});
		}
	} catch (...) {
		BestEffortDeleteFiles(context, fs, written_files);
		throw;
	}

	// Execute all CAS UPDATE / staged INSERT statements in a single SQL transaction.
	try {
		connection->ExecuteInTransaction([&](JdbcConnection &tx) {
			auto tbl = tx.QualifiedTable("iceberg_tables");
			for (const auto &item : prepared) {
				if (!item.old_metadata_location) {
					string insert_sql;
					if (schema_version == JdbcSchemaVersion::V1) {
						insert_sql = StringUtil::Format(
						    "INSERT INTO %s (catalog_name, table_namespace, table_name, metadata_location, "
						    "previous_metadata_location, iceberg_type) VALUES ($1, $2, $3, $4, NULL, 'TABLE')",
						    tbl);
					} else {
						insert_sql = StringUtil::Format(
						    "INSERT INTO %s (catalog_name, table_namespace, table_name, metadata_location, "
						    "previous_metadata_location) VALUES ($1, $2, $3, $4, NULL)",
						    tbl);
					}
					auto res = tx.QueryLocked(insert_sql, {Value(catalog_name), Value(item.joined_ns),
					                                       Value(item.table_name),
					                                       Value(item.plan.new_metadata_location)});
					if (res->HasError()) {
						if (JdbcSqlDialect::IsUniqueConstraintError(res->GetError())) {
							throw JdbcCasConflictException("AlreadyExistsException",
							                               StringUtil::Format("Table '%s.%s' already exists",
							                                                  item.joined_ns, item.table_name));
						}
						throw IOException("JDBC catalog staged insert failed: %s", res->GetError());
					}
				} else {
					auto update_sql = StringUtil::Format(
					    "UPDATE %s SET metadata_location = $1, previous_metadata_location = $2 "
					    "WHERE catalog_name = $3 AND table_namespace = $4 AND table_name = $5 "
					    "AND metadata_location = $2%s",
					    tbl, TableTypePredicate());
					auto res = tx.QueryLocked(
					    update_sql, {Value(item.plan.new_metadata_location), Value(*item.old_metadata_location),
					                 Value(catalog_name), Value(item.joined_ns), Value(item.table_name)});
					if (res->HasError()) {
						throw IOException("JDBC catalog CAS update failed: %s", res->GetError());
					}
					if (JdbcSqlDialect::ExtractAffectedRowCount(*res) != 1) {
						throw JdbcCasConflictException(
						    "CommitFailedException",
						    StringUtil::Format("Concurrent modification detected for table '%s.%s'", item.joined_ns,
						                       item.table_name));
					}
				}
			}
		});
	} catch (const JdbcCasConflictException &conflict) {
		// Clean 0-row CAS miss or duplicate key rolled back cleanly — safe to delete new metadata files.
		BestEffortDeleteFiles(context, fs, written_files);
		return MakeConflictResult(conflict.error_type, conflict.what());
	} catch (std::exception &ex) {
		// Uncertain commit error (CommitStateUnknown protocol, §5):
		// Re-read metadata_location for all affected tables to determine whether the commit landed.
		bool all_match_new = true;
		bool all_match_old = true;
		bool reread_ok = true;
		try {
			for (const auto &item : prepared) {
				auto actual = LookupMetadataLocation(item.joined_ns, item.table_name, "TABLE");
				if (!actual || *actual != item.plan.new_metadata_location) {
					all_match_new = false;
				}
				if (actual != item.old_metadata_location) {
					all_match_old = false;
				}
			}
		} catch (...) {
			reread_ok = false;
		}

		if (reread_ok && all_match_new) {
			// Commit actually succeeded! Proceed to post-commit cleanup and return success.
			if (catalog.attach_options.remove_files_on_delete) {
				for (const auto &item : prepared) {
					BestEffortDeleteFiles(context, fs, item.plan.pruned_metadata_files);
				}
			}
			CommitResult ok;
			ok.success = true;
			ok.status = HTTPStatusCode::OK_200;
			return ok;
		}
		if (reread_ok && all_match_old) {
			// Commit definitively did not take effect; safe to clean up newly written metadata files.
			BestEffortDeleteFiles(context, fs, written_files);
			throw;
		}
		// Commit state is genuinely unknown — preserve newly written metadata files to prevent corruption.
		throw TransactionException("Commit state unknown for JDBC Iceberg catalog '%s': %s", catalog_name, ex.what());
	}

	// Post-commit metadata-log pruning cleanup (write.metadata.delete-after-commit.enabled).
	if (catalog.attach_options.remove_files_on_delete) {
		for (const auto &item : prepared) {
			BestEffortDeleteFiles(context, fs, item.plan.pruned_metadata_files);
		}
	}

	CommitResult ok;
	ok.success = true;
	ok.status = HTTPStatusCode::OK_200;
	return ok;
}

void JdbcCatalogBackend::DropTable(ClientContext &context, const vector<string> &ns, const string &table_name,
                                   bool purge_requested) {
	auto joined = JoinNamespace(ns);
	auto meta_loc = LookupMetadataLocation(joined, table_name, "TABLE");
	if (!meta_loc) {
		throw CatalogException("Table \"%s\" does not exist", table_name);
	}

	vector<string> files_to_purge;
	if (purge_requested && catalog.attach_options.remove_files_on_delete) {
		try {
			auto &fs = FileSystem::GetFileSystem(context);
			auto parsed = IcebergMetadataCommitter::ReadTableMetadata(fs, *meta_loc);
			auto before = IcebergTableMetadata::FromTableMetadata(parsed.metadata);
			vector<IcebergSnapshot> all_snapshots;
			for (const auto &entry : before.snapshots) {
				all_snapshots.push_back(entry.second);
			}
			if (!all_snapshots.empty()) {
				IcebergTableMetadata empty_after(before.GetSchemas());
				auto planned = PlanExpiredSnapshotFiles(context, before, all_snapshots, empty_after);
				files_to_purge.insert(files_to_purge.end(), planned.data_files.begin(), planned.data_files.end());
				files_to_purge.insert(files_to_purge.end(), planned.manifests.begin(), planned.manifests.end());
				files_to_purge.insert(files_to_purge.end(), planned.manifest_lists.begin(),
				                      planned.manifest_lists.end());
				files_to_purge.insert(files_to_purge.end(), planned.statistics_files.begin(),
				                      planned.statistics_files.end());
			}
			if (parsed.metadata.metadata_log) {
				for (const auto &ml : parsed.metadata.metadata_log->value) {
					files_to_purge.push_back(ml.metadata_file);
				}
			}
			files_to_purge.push_back(*meta_loc);
		} catch (std::exception &ex) {
			DUCKDB_LOG(context, IcebergLogType, "JDBC catalog DropTable purge planning failed for '%s.%s': %s", joined,
			           table_name, ex.what());
		}
	}

	connection->ExecuteInTransaction([&](JdbcConnection &tx) {
		auto sql = StringUtil::Format(
		    "DELETE FROM %s WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3%s",
		    tx.QualifiedTable("iceberg_tables"), TableTypePredicate());
		auto res = tx.QueryLocked(sql, {Value(catalog_name), Value(joined), Value(table_name)});
		if (res->HasError()) {
			throw IOException("JDBC catalog DropTable failed: %s", res->GetError());
		}
		if (JdbcSqlDialect::ExtractAffectedRowCount(*res) == 0) {
			throw CatalogException("Table \"%s\" does not exist", table_name);
		}
	});

	if (!files_to_purge.empty()) {
		auto &fs = FileSystem::GetFileSystem(context);
		BestEffortDeleteFiles(context, fs, files_to_purge);
	}
}

void JdbcCatalogBackend::RenameTable(ClientContext &context, const rest_api_objects::RenameTableRequest &request) {
	auto src_ns = JoinNamespace(request.source._namespace.value);
	auto dst_ns = JoinNamespace(request.destination._namespace.value);
	const auto &src_name = request.source.name;
	const auto &dst_name = request.destination.name;

	if (!SchemaExists(context, request.destination._namespace.value)) {
		throw CatalogException("Namespace '%s' does not exist",
		                       StringUtil::Join(request.destination._namespace.value, "."));
	}

	connection->ExecuteInTransaction([&](JdbcConnection &tx) {
		if (LookupMetadataLocationLocked(tx, dst_ns, dst_name, "").has_value()) {
			throw CatalogException("Table \"%s\" already exists", dst_name);
		}
		auto sql = StringUtil::Format("UPDATE %s SET table_namespace = $1, table_name = $2 "
		                              "WHERE catalog_name = $3 AND table_namespace = $4 AND table_name = $5%s",
		                              tx.QualifiedTable("iceberg_tables"), TableTypePredicate());
		auto res = tx.QueryLocked(sql, {Value(dst_ns), Value(dst_name), Value(catalog_name), Value(src_ns),
		                                Value(src_name)});
		if (res->HasError()) {
			if (JdbcSqlDialect::IsUniqueConstraintError(res->GetError())) {
				throw CatalogException("Table \"%s\" already exists", dst_name);
			}
			throw IOException("JDBC catalog RenameTable failed: %s", res->GetError());
		}
		if (JdbcSqlDialect::ExtractAffectedRowCount(*res) == 0) {
			throw CatalogException("Table \"%s\" does not exist", src_name);
		}
	});
}

//===--------------------------------------------------------------------===//
// Views (V1)
//===--------------------------------------------------------------------===//

IcebergListViewsResult JdbcCatalogBackend::ListViews(ClientContext &context, const vector<string> &ns) {
	if (schema_version == JdbcSchemaVersion::V0) {
		return vector<rest_api_objects::TableIdentifier>();
	}
	auto joined = JoinNamespace(ns);
	auto sql = StringUtil::Format(
	    "SELECT table_name FROM %s WHERE catalog_name = $1 AND table_namespace = $2 AND iceberg_type = 'VIEW' "
	    "ORDER BY table_name",
	    connection->QualifiedTable("iceberg_tables"));
	auto res = connection->Query(sql, {Value(catalog_name), Value(joined)});
	if (res->HasError()) {
		throw IOException("JDBC catalog ListViews failed: %s", res->GetError());
	}
	vector<rest_api_objects::TableIdentifier> identifiers;
	identifiers.reserve(res->RowCount());
	for (idx_t row = 0; row < res->RowCount(); row++) {
		rest_api_objects::TableIdentifier id;
		id._namespace.value = ns;
		id.name = res->Collection().GetValue(0, row).ToString();
		identifiers.push_back(std::move(id));
	}
	return identifiers;
}

IcebergLoadViewResult JdbcCatalogBackend::LoadView(ClientContext &context, const vector<string> &ns,
                                                   const string &view_name) {
	IcebergLoadViewResult ret;
	if (schema_version == JdbcSchemaVersion::V0) {
		ret.status_ = HTTPStatusCode::NotFound_404;
		ret.error_ = MakeError(404, "NoSuchViewException", "Views are not supported on JDBC schema V0");
		return ret;
	}
	auto metadata_location = LookupMetadataLocation(JoinNamespace(ns), view_name, "VIEW");
	if (!metadata_location) {
		ret.status_ = HTTPStatusCode::NotFound_404;
		ret.error_ = MakeError(
		    404, "NoSuchViewException",
		    StringUtil::Format("View does not exist: %s.%s", StringUtil::Join(ns, "."), view_name));
		return ret;
	}
	auto &fs = FileSystem::GetFileSystem(context);
	auto parsed = IcebergMetadataCommitter::ReadViewMetadata(fs, *metadata_location);
	auto load_res = make_uniq<rest_api_objects::LoadViewResult>();
	load_res->metadata_location = *metadata_location;
	load_res->metadata = std::move(parsed.metadata);
	ret.status_ = HTTPStatusCode::OK_200;
	ret.result_ = std::move(load_res);
	return ret;
}

void JdbcCatalogBackend::CreateView(ClientContext &context, const vector<string> &ns,
                                    const rest_api_objects::CreateViewRequest &request) {
	if (schema_version == JdbcSchemaVersion::V0) {
		throw InvalidConfigurationException("Iceberg views require JDBC catalog schema V1 (iceberg_type column)");
	}
	auto joined = JoinNamespace(ns);
	if (!SchemaExists(context, ns)) {
		throw CatalogException("Namespace '%s' does not exist", StringUtil::Join(ns, "."));
	}
	auto resolved_location = ResolveTableLocation(ns, request.name, request.location.value_or(""));
	int64_t now_ms = CurrentEpochMs();

	auto view_meta = IcebergMetadataCommitter::InitializeViewMetadata(request, resolved_location, now_ms);
	auto codec = IcebergMetadataCommitter::ResolveCompressionCodec(view_meta.properties);
	auto meta_location = IcebergMetadataCommitter::BuildMetadataFilePath(resolved_location, 0, codec);
	auto meta_json = IcebergMetadataCommitter::SerializeViewMetadata(view_meta);

	auto &fs = FileSystem::GetFileSystem(context);
	IcebergMetadataCommitter::WriteMetadataFile(fs, meta_location, meta_json, codec);

	try {
		connection->ExecuteInTransaction([&](JdbcConnection &tx) {
			auto sql = StringUtil::Format(
			    "INSERT INTO %s (catalog_name, table_namespace, table_name, metadata_location, "
			    "previous_metadata_location, iceberg_type) VALUES ($1, $2, $3, $4, NULL, 'VIEW')",
			    tx.QualifiedTable("iceberg_tables"));
			auto res =
			    tx.QueryLocked(sql, {Value(catalog_name), Value(joined), Value(request.name), Value(meta_location)});
			if (res->HasError()) {
				if (JdbcSqlDialect::IsUniqueConstraintError(res->GetError())) {
					throw CatalogException("View \"%s\" already exists", request.name);
				}
				throw IOException("JDBC catalog CreateView failed: %s", res->GetError());
			}
		});
	} catch (...) {
		BestEffortDeleteFile(context, fs, meta_location);
		throw;
	}
}

void JdbcCatalogBackend::DropView(ClientContext &context, const vector<string> &ns, const string &view_name) {
	if (schema_version == JdbcSchemaVersion::V0) {
		throw InvalidConfigurationException("Iceberg views require JDBC catalog schema V1 (iceberg_type column)");
	}
	auto joined = JoinNamespace(ns);
	connection->ExecuteInTransaction([&](JdbcConnection &tx) {
		auto sql = StringUtil::Format(
		    "DELETE FROM %s WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3 AND "
		    "iceberg_type = 'VIEW'",
		    tx.QualifiedTable("iceberg_tables"));
		auto res = tx.QueryLocked(sql, {Value(catalog_name), Value(joined), Value(view_name)});
		if (res->HasError()) {
			throw IOException("JDBC catalog DropView failed: %s", res->GetError());
		}
		if (JdbcSqlDialect::ExtractAffectedRowCount(*res) == 0) {
			throw CatalogException("View \"%s\" does not exist", view_name);
		}
	});
}

//===--------------------------------------------------------------------===//
// Credentials
//===--------------------------------------------------------------------===//

APIResult<IRCAPICredentials> JdbcCatalogBackend::GetTableCredentials(ClientContext &context, const vector<string> &ns,
                                                                     const string &table_name) {
	APIResult<IRCAPICredentials> ret;
	ret.status_ = HTTPStatusCode::OK_200;
	return ret;
}

} // namespace duckdb
