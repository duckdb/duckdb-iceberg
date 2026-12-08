#include "catalog/jdbc/jdbc_connection.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/secret/secret_manager.hpp"

#include <chrono>
#include <filesystem>
#include <thread>

namespace duckdb {

namespace {

string CanonicalizeLocalPath(const string &path) {
	if (path.empty() || path == ":memory:") {
		return path;
	}
	std::error_code ec;
	auto canonical = std::filesystem::weakly_canonical(std::filesystem::path(path), ec);
	if (!ec) {
		return canonical.string();
	}
	return path;
}

} // namespace

JdbcConnection::JdbcConnection(ClientContext &parent_context, const string &uri, bool read_only)
    : parsed_uri(JdbcSqlDialect::ParseUri(uri)), dialect(parsed_uri.dialect), read_only(read_only) {
	CheckSelfAttach(parent_context);

	DBConfig private_config;
	for (const char *setting_name : {"extension_directory", "allow_unsigned_extensions",
	                                 "autoinstall_known_extensions", "autoload_known_extensions"}) {
		Value setting_val;
		if (parent_context.TryGetCurrentSetting(setting_name, setting_val) && !setting_val.IsNull()) {
			try {
				private_config.SetOptionByName(setting_name, setting_val);
			} catch (...) {
			}
		}
	}

	private_db = make_uniq<DuckDB>(nullptr, &private_config);
	conn = make_uniq<Connection>(*private_db);

	LoadRequiredExtension();
	PropagateSecrets(parent_context);
	AttachBackingDatabase();
}

JdbcConnection::~JdbcConnection() {
	lock_guard<mutex> guard(conn_mutex);
	if (conn && !db_alias.empty()) {
		// Best-effort detach before destroying the private instance.
		try {
			conn->Query("DETACH " + dialect.QuoteIdentifier(db_alias));
		} catch (...) {
		}
	}
	conn.reset();
	private_db.reset();
}

void JdbcConnection::CheckSelfAttach(ClientContext &parent_context) const {
	if (parsed_uri.dialect != JdbcDialectType::DUCKDB || parsed_uri.is_in_memory) {
		return;
	}
	auto target_canonical = CanonicalizeLocalPath(parsed_uri.target);
	auto &db_manager = DatabaseManager::Get(*parent_context.db);
	auto databases = db_manager.GetDatabases(parent_context);
	for (auto &attached : databases) {
		if (!attached || attached->IsSystem() || attached->IsTemporary()) {
			continue;
		}
		auto &catalog = attached->GetCatalog();
		if (catalog.InMemory()) {
			continue;
		}
		auto db_path = catalog.GetDBPath();
		if (db_path.empty() || db_path == ":memory:") {
			continue;
		}
		if (CanonicalizeLocalPath(db_path) == target_canonical) {
			throw InvalidConfigurationException(
			    "Cannot attach Iceberg JDBC catalog to DuckDB file '%s' because it is already attached in this "
			    "DuckDB instance. Use a separate database file or 'duckdb::memory:' for the JDBC catalog.",
			    parsed_uri.target);
		}
	}
}

void JdbcConnection::PropagateSecrets(ClientContext &parent_context) {
	if (parsed_uri.dialect != JdbcDialectType::POSTGRES && parsed_uri.dialect != JdbcDialectType::MYSQL) {
		return;
	}
	string secret_type = (parsed_uri.dialect == JdbcDialectType::POSTGRES) ? "postgres" : "mysql";
	auto parent_tx = CatalogTransaction::GetSystemCatalogTransaction(parent_context);
	auto &parent_sm = parent_context.db->GetSecretManager();
	auto all_secrets = parent_sm.AllSecrets(parent_tx);

	vector<unique_ptr<KeyValueSecret>> secrets_to_register;
	for (auto &entry : all_secrets) {
		if (!entry.secret || !StringUtil::CIEquals(entry.secret->GetType().GetIdentifierName(), secret_type)) {
			continue;
		}
		auto *kv = dynamic_cast<const KeyValueSecret *>(entry.secret.get());
		if (!kv) {
			continue;
		}
		secrets_to_register.push_back(make_uniq<KeyValueSecret>(*kv));
	}
	if (secrets_to_register.empty()) {
		return;
	}

	auto &private_sm = private_db->instance->GetSecretManager();
	conn->context->RunFunctionInTransaction([&]() {
		auto private_tx = CatalogTransaction::GetSystemCatalogTransaction(*conn->context);
		for (auto &cloned : secrets_to_register) {
			private_sm.RegisterSecret(private_tx, std::move(cloned), OnCreateConflict::REPLACE_ON_CONFLICT,
			                          SecretPersistType::TEMPORARY, SecretManager::TEMPORARY_STORAGE_NAME);
		}
	});
}

void JdbcConnection::LoadRequiredExtension() {
	if (parsed_uri.required_extension.empty()) {
		return;
	}
	auto res = conn->Query("LOAD " + parsed_uri.required_extension);
	if (res->HasError()) {
		throw InvalidConfigurationException("JDBC catalog URI requires the '%s' extension. Run INSTALL %s; LOAD %s; "
		                                    "(underlying error: %s)",
		                                    parsed_uri.required_extension, parsed_uri.required_extension,
		                                    parsed_uri.required_extension, res->GetError());
	}
}

string JdbcConnection::EscapeSQLString(const string &input) {
	string out;
	out.reserve(input.size() + 4);
	for (char c : input) {
		if (c == '\'') {
			out += "''";
		} else {
			out.push_back(c);
		}
	}
	return out;
}

void JdbcConnection::AttachBackingDatabase() {
	if (parsed_uri.dialect == JdbcDialectType::DUCKDB && parsed_uri.is_in_memory) {
		db_alias = "";
		return;
	}

	db_alias = "__iceberg_jdbc_db";
	vector<string> attach_opts;
	if (!parsed_uri.attach_type.empty()) {
		attach_opts.push_back("TYPE " + parsed_uri.attach_type);
	}
	if (read_only) {
		attach_opts.push_back("READ_ONLY");
	}
	string opts_sql = attach_opts.empty() ? "" : (" (" + StringUtil::Join(attach_opts, ", ") + ")");
	string attach_sql = StringUtil::Format("ATTACH '%s' AS %s%s", EscapeSQLString(parsed_uri.target),
	                                       dialect.QuoteIdentifier(db_alias), opts_sql);

	auto res = conn->Query(attach_sql);
	if (res->HasError()) {
		throw InvalidConfigurationException("Failed to attach JDBC catalog backing database '%s': %s",
		                                    parsed_uri.target, res->GetError());
	}
}

unique_ptr<QueryResult> JdbcConnection::Query(const string &sql, const vector<Value> &params) {
	lock_guard<mutex> guard(conn_mutex);
	return QueryLocked(sql, params);
}

unique_ptr<QueryResult> JdbcConnection::QueryLocked(const string &sql, const vector<Value> &params) {
	if (params.empty()) {
		return conn->Query(sql);
	}
	auto prepared = conn->Prepare(sql);
	if (prepared->HasError()) {
		return make_uniq<QueryResult>(prepared->GetErrorObject());
	}
	auto mutable_params = params;
	return prepared->Execute(mutable_params);
}

void JdbcConnection::ExecuteInTransaction(const std::function<void(JdbcConnection &)> &fn) {
	static constexpr idx_t MAX_LOCK_RETRIES = 5;
	lock_guard<mutex> guard(conn_mutex);

	for (idx_t attempt = 0;; attempt++) {
		auto begin_res = conn->Query("BEGIN TRANSACTION");
		if (begin_res->HasError()) {
			throw IOException("JDBC catalog failed to begin SQL transaction: %s", begin_res->GetError());
		}
		try {
			fn(*this);
			auto commit_res = conn->Query("COMMIT");
			if (commit_res->HasError()) {
				auto err = commit_res->GetError();
				conn->Query("ROLLBACK");
				if (attempt < MAX_LOCK_RETRIES && JdbcSqlDialect::IsTransientLockError(err)) {
					std::this_thread::sleep_for(std::chrono::milliseconds(20 << attempt));
					continue;
				}
				throw IOException("JDBC catalog failed to commit SQL transaction: %s", err);
			}
			return;
		} catch (std::exception &ex) {
			conn->Query("ROLLBACK");
			if (attempt < MAX_LOCK_RETRIES && JdbcSqlDialect::IsTransientLockError(ex.what())) {
				std::this_thread::sleep_for(std::chrono::milliseconds(20 << attempt));
				continue;
			}
			throw;
		}
	}
}

} // namespace duckdb
