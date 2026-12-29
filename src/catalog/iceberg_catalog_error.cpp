#include "catalog/iceberg_catalog_error.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/to_string.hpp"

#include "catalog/iceberg_catalog_types.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// IcebergCatalogSubject
//===--------------------------------------------------------------------===//

IcebergCatalogSubject IcebergCatalogSubject::None() {
	return IcebergCatalogSubject();
}

IcebergCatalogSubject IcebergCatalogSubject::Table(const IcebergEntryId &id) {
	IcebergCatalogSubject result;
	result.kind = IcebergCatalogSubjectKind::TABLE;
	result.name = id.name;
	result.qualified_name = id.ToString();
	return result;
}

IcebergCatalogSubject IcebergCatalogSubject::View(const IcebergEntryId &id) {
	auto result = Table(id);
	result.kind = IcebergCatalogSubjectKind::VIEW;
	return result;
}

IcebergCatalogSubject IcebergCatalogSubject::Namespace(const IcebergNamespace &ns) {
	IcebergCatalogSubject result;
	result.kind = IcebergCatalogSubjectKind::NAMESPACE;
	result.name = ns.ToString();
	result.qualified_name = result.name;
	return result;
}

//===--------------------------------------------------------------------===//
// Construction
//===--------------------------------------------------------------------===//

namespace {

constexpr const char *REST_CATALOG_TYPE = "REST Catalog";
constexpr const char *STATUS_CODE_KEY = "status_code";
constexpr const char *REASON_KEY = "reason";

bool IsClientError(uint16_t http_status) {
	return http_status >= 400 && http_status < 500;
}

//! The operations whose failure can leave the outcome of a commit unknown
bool IsCommitOperation(IcebergCatalogOperation operation) {
	switch (operation) {
	case IcebergCatalogOperation::UNKNOWN:
	case IcebergCatalogOperation::CREATE_TABLE:
	case IcebergCatalogOperation::LOAD_TABLE:
		return false;
	default:
		return true;
	}
}

} // namespace

IcebergCatalogError::IcebergCatalogError(IcebergCatalogStatus status, ErrorData error, string error_type)
    : source(Source::CALLER), status(status), operation(IcebergCatalogOperation::UNKNOWN),
      caller_error(std::move(error)), caller_error_type(std::move(error_type)) {
}

IcebergCatalogError::IcebergCatalogError(Source source, IcebergCatalogStatus status, IcebergCatalogOperation operation,
                                         IcebergCatalogSubject subject)
    : source(source), status(status), operation(operation), subject(std::move(subject)) {
}

IcebergCatalogStatus IcebergCatalogError::StatusOfHTTP(HTTPStatusCode status) {
	switch (status) {
	case HTTPStatusCode::OK_200:
	case HTTPStatusCode::NoContent_204:
	case HTTPStatusCode::NotModified_304:
		return IcebergCatalogStatus::OK;
	case HTTPStatusCode::NotFound_404:
		return IcebergCatalogStatus::NOT_FOUND;
	case HTTPStatusCode::Unauthorized_401:
	case HTTPStatusCode::Forbidden_403:
		return IcebergCatalogStatus::FORBIDDEN;
	case HTTPStatusCode::Conflict_409:
		return IcebergCatalogStatus::CONFLICT;
	case HTTPStatusCode::NotImplemented_501:
	case HTTPStatusCode::NotAcceptable_406:
		return IcebergCatalogStatus::UNSUPPORTED;
	default:
		break;
	}
	if (IsClientError(static_cast<uint16_t>(status))) {
		return IcebergCatalogStatus::FAILED;
	}
	//! A server error, or no response at all: the request may have taken effect
	return IcebergCatalogStatus::UNKNOWN_OUTCOME;
}

IcebergCatalogError IcebergCatalogError::FromREST(IcebergCatalogOperation operation, IcebergCatalogSubject subject,
                                                  IcebergRESTErrorDetails details) {
	IcebergCatalogStatus status;
	if (!details.request_error.empty() || details.http_status == 0) {
		status = IcebergCatalogStatus::UNKNOWN_OUTCOME;
	} else if (IsCommitOperation(operation) && !IsClientError(details.http_status)) {
		//! Only a 4xx is a definite rejection of a change: anything else may have been applied
		status = IcebergCatalogStatus::UNKNOWN_OUTCOME;
	} else {
		status = StatusOfHTTP(static_cast<HTTPStatusCode>(details.http_status));
	}
	if (status == IcebergCatalogStatus::CONFLICT) {
		// What a 409 means for the requests of the spec that create or drop a single entry
		switch (operation) {
		case IcebergCatalogOperation::DROP_NAMESPACE:
			status = IcebergCatalogStatus::NOT_EMPTY;
			break;
		case IcebergCatalogOperation::CREATE_TABLE:
		case IcebergCatalogOperation::CREATE_VIEW:
		case IcebergCatalogOperation::RENAME_TABLE:
			status = IcebergCatalogStatus::ALREADY_EXISTS;
			break;
		default:
			break;
		}
	}
	StringUtil::Trim(details.server_message);
	IcebergCatalogError result(Source::REST, status, operation, std::move(subject));
	result.rest = std::move(details);
	result.catalog_type = REST_CATALOG_TYPE;
	return result;
}

IcebergCatalogError IcebergCatalogError::FromMetastore(const string &catalog_type, IcebergCatalogStatus status,
                                                       IcebergCatalogOperation operation, IcebergCatalogSubject subject,
                                                       string detail) {
	IcebergCatalogError result(Source::METASTORE, status, operation, std::move(subject));
	result.catalog_type = catalog_type;
	result.detail = std::move(detail);
	return result;
}

uint16_t IcebergCatalogError::HTTPStatusOf(const ErrorData &error) {
	auto &extra = error.ExtraInfo();
	auto entry = extra.find(STATUS_CODE_KEY);
	if (entry == extra.end()) {
		return 0;
	}
	try {
		auto code = std::stoi(entry->second);
		return code > 0 && code < 1000 ? static_cast<uint16_t>(code) : 0;
	} catch (std::exception &) {
		return 0;
	}
}

void IcebergCatalogError::Reclassify(IcebergCatalogStatus status_p, IcebergCatalogOperation operation_p,
                                     IcebergCatalogSubject subject_p) {
	status = status_p;
	operation = operation_p;
	subject = std::move(subject_p);
}

//===--------------------------------------------------------------------===//
// Message
//===--------------------------------------------------------------------===//

string IcebergCatalogError::OperationDescription() const {
	auto with_subject = [&](const string &action) {
		return subject.qualified_name.empty() ? action : action + " " + subject.qualified_name;
	};
	switch (operation) {
	case IcebergCatalogOperation::COMMIT_TABLES:
		if (subject.kind == IcebergCatalogSubjectKind::TABLE) {
			return "commit to table " + subject.qualified_name;
		}
		return "commit the table changes";
	case IcebergCatalogOperation::COMMIT_CREATED_TABLE:
	case IcebergCatalogOperation::CREATE_TABLE:
		return with_subject("create table");
	case IcebergCatalogOperation::DROP_TABLE:
		return with_subject("drop table");
	case IcebergCatalogOperation::RENAME_TABLE:
		return with_subject("rename table");
	case IcebergCatalogOperation::CREATE_NAMESPACE:
		return with_subject("create schema");
	case IcebergCatalogOperation::DROP_NAMESPACE:
		return with_subject("drop schema");
	case IcebergCatalogOperation::UPDATE_NAMESPACE_PROPERTIES:
		return subject.qualified_name.empty() ? "update the schema properties"
		                                      : "update the properties of schema " + subject.qualified_name;
	case IcebergCatalogOperation::CREATE_VIEW:
		return with_subject("create view");
	case IcebergCatalogOperation::DROP_VIEW:
		return with_subject("drop view");
	case IcebergCatalogOperation::LOAD_TABLE:
		return with_subject("load table");
	case IcebergCatalogOperation::UNKNOWN:
		break;
	}
	return "complete the catalog request";
}

string IcebergCatalogError::Details() const {
	if (source == Source::METASTORE) {
		return detail.empty() ? string() : " (" + detail + ")";
	}
	if (source != Source::REST) {
		return string();
	}
	if (!rest.request_error.empty()) {
		return " (REST request failed: " + rest.request_error + ")";
	}
	string result = " (REST catalog returned HTTP " + to_string(rest.http_status);
	if (!rest.error_type.empty()) {
		result += " " + rest.error_type;
	} else if (rest.server_message.empty() && !rest.reason.empty()) {
		result += " " + rest.reason;
	}
	if (!rest.server_message.empty()) {
		result += ": " + rest.server_message;
	}
	return result + ")";
}

string IcebergCatalogError::PrimaryMessage() const {
	const auto &name = subject.name;
	const auto &qualified_name = subject.qualified_name;
	const auto kind = subject.kind;
	switch (status) {
	case IcebergCatalogStatus::CONFLICT:
		return "Conflict with a concurrent Iceberg commit";
	case IcebergCatalogStatus::ALREADY_EXISTS:
		switch (kind) {
		case IcebergCatalogSubjectKind::TABLE:
			return StringUtil::Format("Table with name \"%s\" already exists", name);
		case IcebergCatalogSubjectKind::VIEW:
			return StringUtil::Format("A table or view with name \"%s\" already exists", name);
		case IcebergCatalogSubjectKind::NAMESPACE:
			return StringUtil::Format("Schema with name \"%s\" already exists", name);
		case IcebergCatalogSubjectKind::NONE:
			break;
		}
		break;
	case IcebergCatalogStatus::NOT_FOUND:
		switch (operation) {
		case IcebergCatalogOperation::COMMIT_CREATED_TABLE:
			// The namespace existed when the table was created in it
			return StringUtil::Format("Cannot create table %s: Namespace does not exist (it was dropped concurrently)",
			                          qualified_name);
		case IcebergCatalogOperation::CREATE_TABLE:
			return StringUtil::Format("Cannot create table %s: Namespace does not exist", qualified_name);
		case IcebergCatalogOperation::CREATE_NAMESPACE:
		case IcebergCatalogOperation::CREATE_VIEW:
			// The created entry is not what is missing
			return "Failed to " + OperationDescription();
		default:
			break;
		}
		switch (kind) {
		case IcebergCatalogSubjectKind::TABLE:
			return StringUtil::Format("Table with name \"%s\" does not exist", qualified_name);
		case IcebergCatalogSubjectKind::VIEW:
			return StringUtil::Format("View with name \"%s\" does not exist", qualified_name);
		case IcebergCatalogSubjectKind::NAMESPACE:
			return StringUtil::Format("Schema with name \"%s\" does not exist", qualified_name);
		case IcebergCatalogSubjectKind::NONE:
			return "Failed to " + OperationDescription() + ": an entry it changes does not exist";
		}
		break;
	case IcebergCatalogStatus::NOT_EMPTY:
		if (kind == IcebergCatalogSubjectKind::NAMESPACE) {
			return StringUtil::Format("Namespace %s is not empty", qualified_name);
		}
		break;
	case IcebergCatalogStatus::FORBIDDEN:
		return "Not authorized to " + OperationDescription();
	case IcebergCatalogStatus::UNSUPPORTED:
		return "Failed to " + OperationDescription() + ": the catalog does not support the request";
	default:
		break;
	}
	return "Failed to " + OperationDescription();
}

string IcebergCatalogError::Message() const {
	if (source == Source::CALLER) {
		return caller_error.RawMessage();
	}
	if (status == IcebergCatalogStatus::UNKNOWN_OUTCOME && IsCommitOperation(operation)) {
		// The details explain what failed; they are part of the sentence
		string what = "the commit";
		string details;
		if (source == Source::METASTORE) {
			if (subject.kind != IcebergCatalogSubjectKind::NONE) {
				what = "the change of " + subject.qualified_name;
			}
			if (!detail.empty()) {
				details = " with \"" + detail + "\"";
			}
		} else {
			details = Details();
		}
		return StringUtil::Format("Iceberg %s commit state unknown: %s failed%s, and whether it was applied could not "
		                          "be determined. The files the commit wrote are kept.",
		                          catalog_type, what, details);
	}
	return PrimaryMessage() + Details();
}

const string &IcebergCatalogError::ErrorType() const {
	return source == Source::CALLER ? caller_error_type : rest.error_type;
}

ExceptionType IcebergCatalogError::GetExceptionType() const {
	if (source == Source::REST) {
		return ExceptionType::HTTP;
	}
	switch (status) {
	case IcebergCatalogStatus::NOT_FOUND:
	case IcebergCatalogStatus::NOT_ICEBERG:
	case IcebergCatalogStatus::ALREADY_EXISTS:
	case IcebergCatalogStatus::NOT_EMPTY:
		return ExceptionType::CATALOG;
	case IcebergCatalogStatus::CONFLICT:
		return ExceptionType::TRANSACTION;
	case IcebergCatalogStatus::UNKNOWN_OUTCOME:
		return ExceptionType::IO;
	case IcebergCatalogStatus::UNSUPPORTED:
		return ExceptionType::NOT_IMPLEMENTED;
	case IcebergCatalogStatus::FORBIDDEN:
		return ExceptionType::PERMISSION;
	default:
		return ExceptionType::INVALID_INPUT;
	}
}

ErrorData IcebergCatalogError::ToErrorData() const {
	if (source == Source::CALLER) {
		return caller_error;
	}
	ErrorData result(GetExceptionType(), Message());
	if (source == Source::REST) {
		// The status lets the commit tell a definite rejection from an unknown outcome without parsing messages
		if (rest.http_status != 0) {
			result.SetExtraInfo(STATUS_CODE_KEY, to_string(rest.http_status));
		}
		if (!rest.reason.empty()) {
			result.SetExtraInfo(REASON_KEY, rest.reason);
		}
		if (!rest.error_type.empty()) {
			result.SetExtraInfo("error_type", rest.error_type);
		}
	}
	return result;
}

void IcebergCatalogError::Throw() const {
	ToErrorData().Throw();
}

} // namespace duckdb
