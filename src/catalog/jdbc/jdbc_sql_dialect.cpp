#include "catalog/jdbc/jdbc_sql_dialect.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

JdbcSqlDialect::JdbcSqlDialect(JdbcDialectType dialect) : dialect(dialect) {
}

ParsedJdbcUri JdbcSqlDialect::ParseUri(const string &uri) {
	if (uri.empty()) {
		throw InvalidConfigurationException("Missing 'uri' option for Iceberg JDBC catalog attach");
	}
	auto lower = StringUtil::Lower(uri);
	ParsedJdbcUri parsed;

	if (StringUtil::StartsWith(lower, "duckdb:")) {
		parsed.dialect = JdbcDialectType::DUCKDB;
		parsed.target = uri.substr(7);
		if (parsed.target.empty() || parsed.target == ":memory:") {
			parsed.target = ":memory:";
			parsed.is_in_memory = true;
		}
		return parsed;
	}
	if (StringUtil::StartsWith(lower, "jdbc:sqlite:")) {
		parsed.dialect = JdbcDialectType::SQLITE;
		parsed.target = uri.substr(12);
		parsed.attach_type = "SQLITE";
		parsed.required_extension = "sqlite";
		parsed.is_in_memory = (parsed.target == ":memory:");
		return parsed;
	}
	if (StringUtil::StartsWith(lower, "sqlite:")) {
		parsed.dialect = JdbcDialectType::SQLITE;
		parsed.target = uri.substr(7);
		parsed.attach_type = "SQLITE";
		parsed.required_extension = "sqlite";
		parsed.is_in_memory = (parsed.target == ":memory:");
		return parsed;
	}
	if (StringUtil::StartsWith(lower, "jdbc:postgresql://")) {
		parsed.dialect = JdbcDialectType::POSTGRES;
		parsed.target = "postgresql://" + uri.substr(18);
		parsed.attach_type = "POSTGRES";
		parsed.required_extension = "postgres";
		return parsed;
	}
	if (StringUtil::StartsWith(lower, "postgresql:")) {
		parsed.dialect = JdbcDialectType::POSTGRES;
		auto rest = uri.substr(11);
		parsed.target = StringUtil::StartsWith(rest, "//") ? ("postgresql:" + rest) : rest;
		parsed.attach_type = "POSTGRES";
		parsed.required_extension = "postgres";
		return parsed;
	}
	if (StringUtil::StartsWith(lower, "postgres:")) {
		parsed.dialect = JdbcDialectType::POSTGRES;
		auto rest = uri.substr(9);
		parsed.target = StringUtil::StartsWith(rest, "//") ? ("postgres:" + rest) : rest;
		parsed.attach_type = "POSTGRES";
		parsed.required_extension = "postgres";
		return parsed;
	}
	if (StringUtil::StartsWith(lower, "jdbc:mysql://")) {
		parsed.dialect = JdbcDialectType::MYSQL;
		parsed.target = uri.substr(13);
		parsed.attach_type = "MYSQL";
		parsed.required_extension = "mysql";
		return parsed;
	}
	if (StringUtil::StartsWith(lower, "mysql:")) {
		parsed.dialect = JdbcDialectType::MYSQL;
		parsed.target = uri.substr(6);
		parsed.attach_type = "MYSQL";
		parsed.required_extension = "mysql";
		return parsed;
	}

	throw InvalidConfigurationException(
	    "Unsupported JDBC catalog URI '%s'. Supported URI prefixes are: 'duckdb:', 'sqlite:', 'jdbc:sqlite:', "
	    "'postgres:', 'postgresql:', 'jdbc:postgresql://', 'mysql:', 'jdbc:mysql://'",
	    uri);
}

string JdbcSqlDialect::QuoteIdentifier(const string &ident) const {
	// DuckDB's own SQL parser parses all queries executed through the private DuckDB Connection,
	// so double-quoted identifiers work across all attached catalogs in DuckDB.
	string result = "\"";
	for (char c : ident) {
		if (c == '"') {
			result += "\"\"";
		} else {
			result += c;
		}
	}
	result += "\"";
	return result;
}

string JdbcSqlDialect::QualifiedTable(const string &db_alias, const string &table_name) const {
	if (db_alias.empty()) {
		return QuoteIdentifier(table_name);
	}
	return QuoteIdentifier(db_alias) + "." + QuoteIdentifier(table_name);
}

string JdbcSqlDialect::EscapeLikePattern(const string &input) {
	string out;
	out.reserve(input.size() * 2);
	for (char c : input) {
		if (c == '\\' || c == '%' || c == '_') {
			out.push_back('\\');
		}
		out.push_back(c);
	}
	return out;
}

string JdbcSqlDialect::TableExistsQuery(const string &db_alias, const string &table_name) const {
	// DuckDB exposes duckdb_tables() across all attached databases (duckdb, sqlite, postgres, mysql).
	string db_filter = db_alias.empty() ? "current_database()" : StringUtil::Format("'%s'", db_alias);
	return StringUtil::Format(
	    "SELECT COUNT(*) FROM duckdb_tables() WHERE database_name = %s AND lower(table_name) = lower('%s')", db_filter,
	    table_name);
}

string JdbcSqlDialect::HasIcebergTypeColumnQuery(const string &db_alias) const {
	// DuckDB exposes duckdb_columns() uniformly across duckdb, sqlite, postgres, and mysql attached catalogs.
	string db_filter = db_alias.empty() ? "current_database()" : StringUtil::Format("'%s'", db_alias);
	return StringUtil::Format("SELECT COUNT(*) FROM duckdb_columns() WHERE database_name = %s AND "
	                          "lower(table_name) = 'iceberg_tables' AND lower(column_name) = 'iceberg_type'",
	                          db_filter);
}

string JdbcSqlDialect::UpsertNamespacePropertySQL(const string &db_alias) const {
	auto tbl = QualifiedTable(db_alias, "iceberg_namespace_properties");
	return StringUtil::Format("INSERT INTO %s (catalog_name, namespace, property_key, property_value) "
	                          "VALUES ($1, $2, $3, $4) "
	                          "ON CONFLICT (catalog_name, namespace, property_key) "
	                          "DO UPDATE SET property_value = excluded.property_value",
	                          tbl);
}

int64_t JdbcSqlDialect::ExtractAffectedRowCount(QueryResult &result) {
	if (result.RowCount() == 0 || result.ColumnCount() == 0) {
		return 0;
	}
	auto val = result.Collection().GetValue(0, 0);
	if (val.IsNull()) {
		return 0;
	}
	return val.GetValue<int64_t>();
}

bool JdbcSqlDialect::IsUniqueConstraintError(const string &message) {
	auto lower = StringUtil::Lower(message);
	return lower.find("duplicate key") != string::npos || lower.find("unique constraint") != string::npos ||
	       lower.find("primary key constraint") != string::npos || lower.find("constraint failed") != string::npos ||
	       lower.find("23505") != string::npos;
}

bool JdbcSqlDialect::IsTransientLockError(const string &message) {
	auto lower = StringUtil::Lower(message);
	return lower.find("database is locked") != string::npos || lower.find("sqlite_busy") != string::npos ||
	       lower.find("database table is locked") != string::npos || lower.find("deadlock") != string::npos;
}

} // namespace duckdb
