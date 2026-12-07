#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/main/query_result.hpp"

namespace duckdb {

enum class JdbcDialectType : uint8_t { DUCKDB = 0, SQLITE = 1, POSTGRES = 2, MYSQL = 3 };

struct ParsedJdbcUri {
	JdbcDialectType dialect = JdbcDialectType::DUCKDB;
	//! Normalized target passed to ATTACH (file path or connection string).
	string target;
	//! DuckDB ATTACH TYPE string ("", "SQLITE", "POSTGRES", "MYSQL").
	string attach_type;
	//! DuckDB extension name required to attach this dialect (empty for native DuckDB).
	string required_extension;
	bool is_in_memory = false;
};

class JdbcSqlDialect {
public:
	explicit JdbcSqlDialect(JdbcDialectType dialect);

	static ParsedJdbcUri ParseUri(const string &uri);

	JdbcDialectType Type() const {
		return dialect;
	}

	string QuoteIdentifier(const string &ident) const;
	string QualifiedTable(const string &db_alias, const string &table_name) const;

	//! Escape '\', '%', '_' for LIKE ... ESCAPE '\'.
	static string EscapeLikePattern(const string &input);

	//! SQL returning a single row/value > 0 if `table_name` exists in `db_alias`.
	string TableExistsQuery(const string &db_alias, const string &table_name) const;

	//! SQL returning a single row/value > 0 if `iceberg_tables` has an `iceberg_type` column.
	string HasIcebergTypeColumnQuery(const string &db_alias) const;

	//! Parameterized upsert SQL for iceberg_namespace_properties ($1..$4: catalog_name, namespace, key, value).
	string UpsertNamespacePropertySQL(const string &db_alias) const;

	//! Extract affected row count from a DuckDB QueryResult after UPDATE or DELETE.
	static int64_t ExtractAffectedRowCount(QueryResult &result);

	//! Classify error messages from backing SQL engines.
	static bool IsUniqueConstraintError(const string &message);
	static bool IsTransientLockError(const string &message);

private:
	JdbcDialectType dialect;
};

} // namespace duckdb
