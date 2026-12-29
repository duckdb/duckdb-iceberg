//===----------------------------------------------------------------------===//
//                         DuckDB
//
// catalog/iceberg_catalog_error.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/enums/http_status_code.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string.hpp"

namespace duckdb {

struct IcebergNamespace;
struct IcebergEntryId;

//! The outcome categories of a backend operation. Retry, cleanup and outcome logic only look at the category; protocol
//! details (HTTP status codes, REST error types) are kept on the IcebergCatalogError for its message and logs.
enum class IcebergCatalogStatus : uint8_t {
	//! The operation succeeded. An IcebergCatalogResult without an error has this status; an IcebergCatalogError never
	//! does (HTTP 200, 204 and 304 map to it)
	OK,
	//! The namespace or entry doesn't exist
	NOT_FOUND,
	//! The entry exists, but isn't an Iceberg table
	NOT_ICEBERG,
	//! Not visible to this principal. A refused listing is not an empty one
	FORBIDDEN,
	//! A create of an entry or namespace that already exists
	ALREADY_EXISTS,
	//! A requirement of a commit failed and nothing was published; the commit may be retried
	CONFLICT,
	//! A namespace to drop still holds entries
	NOT_EMPTY,
	//! The change may have been published (e.g. a server error, a lost connection)
	UNKNOWN_OUTCOME,
	//! The backend can't do this
	UNSUPPORTED,
	//! Any other definite failure
	FAILED
};

//! The catalog operation that failed. The commit operations are the changes a transaction publishes; read operations
//! (listing, loading entries, vending credentials) are added as their errors are built by IcebergCatalogError.
enum class IcebergCatalogOperation : uint8_t {
	//! An error whose message was formatted by its caller (see the ErrorData constructor)
	UNKNOWN,
	//! The commit of table updates, of one or of several tables
	COMMIT_TABLES,
	//! The commit of the first version of a table the transaction creates
	COMMIT_CREATED_TABLE,
	//! The statement-time request that creates (or stage-creates) a table
	CREATE_TABLE,
	DROP_TABLE,
	RENAME_TABLE,
	CREATE_NAMESPACE,
	DROP_NAMESPACE,
	UPDATE_NAMESPACE_PROPERTIES,
	CREATE_VIEW,
	DROP_VIEW,
	LOAD_TABLE
};

enum class IcebergCatalogSubjectKind : uint8_t { NONE, TABLE, VIEW, NAMESPACE };

//! What a catalog error is about, if known
struct IcebergCatalogSubject {
public:
	static IcebergCatalogSubject None();
	static IcebergCatalogSubject Table(const IcebergEntryId &id);
	static IcebergCatalogSubject View(const IcebergEntryId &id);
	static IcebergCatalogSubject Namespace(const IcebergNamespace &ns);

public:
	IcebergCatalogSubjectKind kind = IcebergCatalogSubjectKind::NONE;
	//! The name of the entry (without its namespace), or the namespace
	string name;
	//! The namespace-qualified name of the entry, or the namespace
	string qualified_name;
};

//! What the REST catalog returned for a failed request
struct IcebergRESTErrorDetails {
	//! Zero if no response was received
	uint16_t http_status = 0;
	//! The HTTP reason phrase
	string reason;
	//! The 'type' and 'message' of the IcebergErrorResponse, if the body was one
	string error_type;
	string server_message;
	//! Set when the request failed without a response
	string request_error;
};

//! A categorized failure of a catalog backend. It records what failed (the operation and its subject) and the
//! backend's own details separately, and builds the user-facing message from them in one place, so the same failure
//! reads the same on every catalog:
//!   <primary message from category, operation and subject> <backend details>
//! e.g. 'Conflict with a concurrent Iceberg commit (REST catalog returned HTTP 409 CommitFailedException: ...)'.
//! Backends create errors through their factory (FromREST, FromMetastore) and never format messages themselves.
//! Errors that are not built this way yet (e.g. of read operations) wrap a caller-formatted ErrorData.
class IcebergCatalogError {
public:
	//! An error whose message (and exception type) its caller formatted
	IcebergCatalogError(IcebergCatalogStatus status, ErrorData error, string error_type = string());

public:
	//! The error of a failed REST request
	static IcebergCatalogError FromREST(IcebergCatalogOperation operation, IcebergCatalogSubject subject,
	                                    IcebergRESTErrorDetails details);
	//! The error of a metastore catalog (e.g. the SQL catalog). 'catalog_type' names it in messages (e.g. "SQL
	//! Catalog"), 'detail' is the metastore's own explanation, if any
	static IcebergCatalogError FromMetastore(const string &catalog_type, IcebergCatalogStatus status,
	                                         IcebergCatalogOperation operation, IcebergCatalogSubject subject,
	                                         string detail = string());
	//! The category of an HTTP response status
	static IcebergCatalogStatus StatusOfHTTP(HTTPStatusCode status);
	//! The HTTP status code a thrown REST error carries in its extra info, or zero if it carries none
	static uint16_t HTTPStatusOf(const ErrorData &error);

public:
	//! Recategorizes the error once the backend found out more (e.g. a conflict on a create that turned out to be a
	//! table that exists already)
	void Reclassify(IcebergCatalogStatus status, IcebergCatalogOperation operation, IcebergCatalogSubject subject);

	IcebergCatalogStatus Status() const {
		return status;
	}
	IcebergCatalogOperation Operation() const {
		return operation;
	}
	const IcebergCatalogSubject &Subject() const {
		return subject;
	}
	//! The backend's own name for the error (e.g. the type of a REST error response), for logs
	const string &ErrorType() const;
	//! The user-facing message
	string Message() const;
	//! The error as raised: the message, its exception type, and for REST the HTTP status in its extra info
	ErrorData ToErrorData() const;
	[[noreturn]] void Throw() const;

private:
	enum class Source : uint8_t { CALLER, REST, METASTORE };

	IcebergCatalogError(Source source, IcebergCatalogStatus status, IcebergCatalogOperation operation,
	                    IcebergCatalogSubject subject);
	string PrimaryMessage() const;
	string Details() const;
	string OperationDescription() const;
	ExceptionType GetExceptionType() const;

private:
	Source source;
	IcebergCatalogStatus status;
	IcebergCatalogOperation operation;
	IcebergCatalogSubject subject;
	//! Source::CALLER: the error as its caller formatted it
	ErrorData caller_error;
	//! Source::REST
	IcebergRESTErrorDetails rest;
	//! Source::METASTORE: the catalog type, and the metastore's explanation
	string catalog_type;
	string detail;
	//! Source::CALLER
	string caller_error_type;
};

} // namespace duckdb
