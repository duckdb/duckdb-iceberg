#pragma once

#include "catalog/jdbc/jdbc_sql_dialect.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"

#include <functional>

namespace duckdb {

//! Owns a private DuckDB DatabaseInstance and a mutex-guarded Connection for executing
//! metadata SQL against the JDBC backing database (DuckDB, SQLite, Postgres, or MySQL).
//!
//! Using a private DatabaseInstance guarantees:
//! 1. Commit-time safety (no recursive re-entry or deadlock with the user's MetaTransaction).
//! 2. Complete invisibility from the user's duckdb_databases() / SHOW ALL TABLES.
//! 3. Clean teardown on DETACH / backend destruction.
class JdbcConnection {
public:
	JdbcConnection(ClientContext &parent_context, const string &uri, bool read_only);
	~JdbcConnection();

	JdbcConnection(const JdbcConnection &) = delete;
	JdbcConnection &operator=(const JdbcConnection &) = delete;

	const JdbcSqlDialect &Dialect() const {
		return dialect;
	}
	const ParsedJdbcUri &ParsedUri() const {
		return parsed_uri;
	}
	const string &DbAlias() const {
		return db_alias;
	}
	string QualifiedTable(const string &table_name) const {
		return dialect.QualifiedTable(db_alias, table_name);
	}
	bool IsReadOnly() const {
		return read_only;
	}

	//! Execute a single parameterized query (acquires internal mutex).
	unique_ptr<QueryResult> Query(const string &sql, const vector<Value> &params = {});

	//! Execute a parameterized query assuming the caller already holds the connection mutex
	//! (e.g., inside ExecuteInTransaction).
	unique_ptr<QueryResult> QueryLocked(const string &sql, const vector<Value> &params = {});

	//! Execute `fn` inside an explicit SQL BEGIN / COMMIT transaction on the backing DB.
	//! Automatically rolls back on exception and retries transient SQLite lock errors with short backoff.
	void ExecuteInTransaction(const std::function<void(JdbcConnection &)> &fn);

private:
	void CheckSelfAttach(ClientContext &parent_context) const;
	void PropagateSecrets(ClientContext &parent_context);
	void LoadRequiredExtension();
	void AttachBackingDatabase();
	static string EscapeSQLString(const string &input);

	ParsedJdbcUri parsed_uri;
	JdbcSqlDialect dialect;
	bool read_only;
	string db_alias;

	mutex conn_mutex;
	unique_ptr<DuckDB> private_db;
	unique_ptr<Connection> conn;
};

} // namespace duckdb
