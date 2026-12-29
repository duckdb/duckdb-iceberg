#include "storage/metadata/iceberg_schema_json.hpp"
#include "catalog/rest/iceberg_rest_commit.hpp"

#include "duckdb/common/json_document.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/logging/logger.hpp"

#include "catalog/rest/api/catalog_api.hpp"
#include "common/iceberg_type.hpp"
#include "catalog/rest/iceberg_client_commit_verifier.hpp"
#include "catalog/rest/iceberg_rest_backend.hpp"
#include "catalog/rest/iceberg_table_metadata_cache.hpp"
#include "catalog/transaction/iceberg_client_commit.hpp"
#include "common/iceberg_constants.hpp"
#include "iceberg_logging.hpp"
#include "rest_catalog/objects/list.hpp"

namespace duckdb {

template <class RESTObject>
static string RESTObjectToJSONString(const RESTObject &object) {
	JSONWriter writer;
	writer.SetRoot(object.ToJSON(writer));
	return writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);
}

IcebergRestCommit::IcebergRestCommit(IcebergRestBackend &backend, ClientContext &context, IcebergCommitPlan &plan)
    : backend(backend), context(context), plan(plan) {
}

void IcebergRestCommit::Run() {
	CreateNamespaces();
	UpdateNamespaceProperties();
	CommitTables();
	DropViews();
	CreateViews();
	DropNamespaces();
}

//===--------------------------------------------------------------------===//
// Namespaces
//===--------------------------------------------------------------------===//

void IcebergRestCommit::CreateNamespaces() {
	auto namespaces = plan.CreatedNamespaces();
	for (idx_t i = 0; i < namespaces.size(); i++) {
		auto &ns = namespaces[i];
		rest_api_objects::CreateNamespaceRequest request;
		request._namespace.value = ns.levels;
		request.properties = case_insensitive_map_t<string>();
		auto create_body = RESTObjectToJSONString(request);

		bool created = IRCAPI::CommitNamespaceCreate(context, backend, ns.ToString(), create_body);
		plan.OnNamespaceCreated(i, !created);
	}
}

void IcebergRestCommit::UpdateNamespaceProperties() {
	for (auto &update : plan.NamespacePropertyUpdates()) {
		rest_api_objects::UpdateNamespacePropertiesRequest request;
		request.removals = std::move(update.removals);
		request.updates = std::move(update.updates);
		auto body = RESTObjectToJSONString(request);

		IRCAPI::CommitNamespacePropertiesUpdate(context, backend, body, update.ns.levels);
	}
}

void IcebergRestCommit::DropNamespaces() {
	auto namespaces = plan.DroppedNamespaces();
	for (idx_t i = 0; i < namespaces.size(); i++) {
		IRCAPI::CommitNamespaceDrop(context, backend, namespaces[i].levels);
		plan.OnNamespaceDropped(i);
	}
	plan.OnNamespacesDropped();
}

//===--------------------------------------------------------------------===//
// Tables
//===--------------------------------------------------------------------===//

void IcebergRestCommit::CommitTables() {
	switch (plan.changes.table_change) {
	case IcebergTableChangeKind::NONE:
		return;
	case IcebergTableChangeKind::UPDATE:
		CommitTableUpdates();
		return;
	case IcebergTableChangeKind::DROP: {
		auto table = plan.DroppedTable();
		IRCAPI::CommitTableDelete(context, backend, table.ns.levels, table.name);
		plan.OnTableDropped(context);
		return;
	}
	case IcebergTableChangeKind::RENAME: {
		auto table = plan.RenamedTable();
		rest_api_objects::RenameTableRequest request;
		request.source._namespace.value = table.ns.levels;
		request.source.name = table.name;
		request.destination._namespace.value = table.ns.levels;
		request.destination.name = plan.NewTableName();
		IRCAPI::CommitTableRename(context, backend, table, plan.NewTableName(), RESTObjectToJSONString(request));
		plan.OnTableRenamed();
		return;
	}
	}
	throw InternalException("Unknown IcebergTableChangeKind");
}

void IcebergRestCommit::CommitTableUpdates() {
	if (!plan.HasTableUpdates()) {
		return;
	}
	// Nessie ignores removal of main. Without a new snapshot it would retain the old rows under the new schema.
	auto nessie = backend.catalog_properties.find("nessie.is-nessie-catalog");
	if (nessie != backend.catalog_properties.end() && StringUtil::CIEquals(nessie->second, "true") &&
	    plan.ReplacesTableWithoutNewSnapshot()) {
		throw NotImplementedException(
		    "Nessie cannot commit CREATE OR REPLACE TABLE without a new snapshot because it does not support "
		    "removing the current snapshot. Use CREATE OR REPLACE TABLE AS SELECT (with WHERE false for an "
		    "empty replacement) or insert into the replacement in the same transaction.");
	}
	const bool multi_table = backend.CanUseMultiTableCommit(plan.changes);
	IcebergCommitRetryLoop::Run(context, plan, [&](IcebergStagedCommit &staged) {
		return multi_table ? PublishTransaction(staged) : PublishTable(staged);
	});
	plan.OnTablesUpdated(context);
}

static rest_api_objects::CommitTableRequest ToCommitTableRequest(IcebergTableChange &&change) {
	rest_api_objects::CommitTableRequest request;
	request.identifier = rest_api_objects::TableIdentifier();
	request.identifier->_namespace.value = std::move(change.id.ns.levels);
	request.identifier->name = std::move(change.id.name);
	request.requirements = std::move(change.requirements);
	request.updates = std::move(change.updates);
	return request;
}

//! The verifier of the 'iceberg_verify_client_commit' setting, prepared with the changes of 'staged'
static unique_ptr<IcebergClientCommitVerifier> PrepareVerifier(ClientContext &context, IcebergRestBackend &backend,
                                                               const IcebergStagedCommit &staged) {
	if (!IcebergClientCommitVerifier::IsEnabled(context)) {
		return nullptr;
	}
	auto verifier = make_uniq<IcebergClientCommitVerifier>(context, backend);
	for (auto &change : staged.changes) {
		verifier->Prepare(change);
	}
	return verifier;
}

//! The tables of a staged commit, and whether it creates them, for categorizing its failure
struct IcebergRestCommit::CommittedTables {
	vector<IcebergEntryId> updated;
	vector<IcebergEntryId> created;
};

IcebergRestCommit::CommittedTables IcebergRestCommit::GetCommittedTables(const IcebergStagedCommit &staged) {
	CommittedTables result;
	for (auto &change : staged.changes) {
		if (IcebergClientCommit::CreatesTable(change)) {
			result.created.push_back(change.id);
		} else {
			result.updated.push_back(change.id);
		}
	}
	return result;
}

//! Whether the catalog reports the table or namespace, or nullopt if it can't be determined
template <class CHECK>
static optional<bool> TryVerify(ClientContext &context, const CHECK &check) {
	try {
		return check();
	} catch (std::exception &ex) {
		DUCKDB_LOG(context, IcebergLogType, "Could not determine the cause of a failed commit: %s", ex.what());
		return nullopt;
	}
}

IcebergCatalogError IcebergRestCommit::CommitError(const CommitResult &result, const CommittedTables &tables) {
	auto subject = IcebergCatalogSubject::None();
	if (tables.created.size() + tables.updated.size() == 1) {
		subject = IcebergCatalogSubject::Table(tables.created.empty() ? tables.updated[0] : tables.created[0]);
	}
	auto error = result.Error(IcebergCatalogOperation::COMMIT_TABLES, subject);
	// Catalogs answer a failed requirement with a 409 and a missing table or namespace with a 404, whatever the cause.
	// For the tables the commit creates, the catalog's current state tells which it was.
	switch (error.Status()) {
	case IcebergCatalogStatus::CONFLICT:
		for (auto &id : tables.created) {
			auto exists = TryVerify(
			    context, [&]() { return IRCAPI::VerifyTableExistence(context, backend, id.ns.levels, id.name); });
			if (exists && *exists) {
				// Another transaction created a table with the same name first
				error.Reclassify(IcebergCatalogStatus::ALREADY_EXISTS, IcebergCatalogOperation::COMMIT_CREATED_TABLE,
				                 IcebergCatalogSubject::Table(id));
				break;
			}
		}
		break;
	case IcebergCatalogStatus::NOT_FOUND:
		for (auto &id : tables.created) {
			auto exists =
			    TryVerify(context, [&]() { return IRCAPI::VerifySchemaExistence(context, backend, id.ns.levels); });
			if (exists && !*exists) {
				// Another transaction dropped the namespace the table was created in
				error.Reclassify(IcebergCatalogStatus::NOT_FOUND, IcebergCatalogOperation::COMMIT_CREATED_TABLE,
				                 IcebergCatalogSubject::Table(id));
				return error;
			}
		}
		if (error.Subject().kind == IcebergCatalogSubjectKind::NONE) {
			for (auto &id : tables.updated) {
				auto exists = TryVerify(
				    context, [&]() { return IRCAPI::VerifyTableExistence(context, backend, id.ns.levels, id.name); });
				if (exists && !*exists) {
					error.Reclassify(IcebergCatalogStatus::NOT_FOUND, IcebergCatalogOperation::COMMIT_TABLES,
					                 IcebergCatalogSubject::Table(id));
					break;
				}
			}
		}
		break;
	default:
		break;
	}
	return error;
}

optional<IcebergCatalogError> IcebergRestCommit::PublishTransaction(IcebergStagedCommit &staged) {
	auto verifier = PrepareVerifier(context, backend, staged);
	auto tables = GetCommittedTables(staged);
	rest_api_objects::CommitTransactionRequest request;
	for (auto &change : staged.changes) {
		request.table_changes.push_back(ToCommitTableRequest(std::move(change)));
	}
	auto body = RESTObjectToJSONString(request);
	plan.TableUpdatePublished().reset();
	auto result = IRCAPI::CommitMultiTableUpdate(context, backend, body);
	if (result.Success()) {
		if (verifier) {
			verifier->Verify(nullptr);
		}
		return nullopt;
	}
	return CommitError(result, tables);
}

optional<IcebergCatalogError> IcebergRestCommit::PublishTable(IcebergStagedCommit &staged) {
	D_ASSERT(backend.supported_urls.count("POST /v1/{prefix}/namespaces/{namespace}/tables/{table}"));
	if (staged.changes.size() != 1) {
		throw InternalException("Single-table Iceberg commit requires exactly one staged table");
	}
	auto verifier = PrepareVerifier(context, backend, staged);
	auto tables = GetCommittedTables(staged);
	auto table_change = ToCommitTableRequest(std::move(staged.changes[0]));
	auto &identifier = *table_change.identifier;
	auto body = RESTObjectToJSONString(table_change);
	plan.TableUpdatePublished().reset();
	auto result = IRCAPI::CommitTableUpdate(context, backend, identifier._namespace.value, identifier.name, body);
	if (result.Success()) {
		if (verifier) {
			verifier->Verify(&result.body);
		}
		return nullopt;
	}
	return CommitError(result, tables);
}

//===--------------------------------------------------------------------===//
// Views
//===--------------------------------------------------------------------===//

void IcebergRestCommit::DropViews() {
	for (auto &view : plan.DroppedViews()) {
		IRCAPI::CommitViewDelete(context, backend, view.ns.levels, view.name);
	}
	plan.OnViewsDropped();
}

//! The CreateViewRequest of a new view
static string CreateViewRequestJSON(const IcebergNewView &view) {
	JSONWriter writer;
	auto root_object = writer.CreateObject();
	writer.SetRoot(root_object);

	// name
	root_object.AddString("name", view.id.name.c_str());

	// schema — the view's output column types
	auto schema_obj = writer.CreateObject();
	root_object.Add("schema", schema_obj);
	schema_obj.AddString("type", "struct");
	schema_obj.Add("schema-id", writer.CreateSignedInteger(0));
	auto fields_arr = writer.CreateArray();
	schema_obj.Add("fields", fields_arr);
	idx_t next_field_id = 1;
	for (idx_t i = 0; i < view.column_types.size(); i++) {
		auto field = IcebergSchemaJSON::CreateIcebergRestType(
		    view.column_names[i], view.column_types[i], false, "", Value(),
		    [&next_field_id]() { return next_field_id++; }, 2);
		fields_arr.Append(field.ToJSON(writer));
	}
	auto identifier_field_ids = writer.CreateArray();
	schema_obj.Add("identifier-field-ids", identifier_field_ids);
	(void)identifier_field_ids;

	// view-version
	auto version_obj = writer.CreateObject();
	root_object.Add("view-version", version_obj);
	version_obj.Add("version-id", writer.CreateSignedInteger(1));
	version_obj.Add("timestamp-ms",
	                writer.CreateUnsignedInteger(Timestamp::GetEpochMs(Timestamp::GetCurrentTimestamp())));
	version_obj.Add("schema-id", writer.CreateSignedInteger(0));

	// summary
	auto summary_obj = writer.CreateObject();
	version_obj.Add("summary", summary_obj);
	summary_obj.AddString("engine-name", "DuckDB");

	// default-namespace
	auto ns_arr = writer.CreateArray();
	version_obj.Add("default-namespace", ns_arr);
	for (auto &ns_item : view.default_namespace.levels) {
		ns_arr.AppendString(ns_item);
	}

	// Omit default-catalog: unqualified references belong to this REST catalog,
	// even when another session attaches it using a different local name.

	// representations
	auto repr_arr = writer.CreateArray();
	version_obj.Add("representations", repr_arr);
	auto repr_obj = writer.CreateObject();
	repr_arr.Append(repr_obj);
	repr_obj.AddString("type", IcebergConstants::ViewSQLRepresentationType);
	repr_obj.AddString("sql", view.sql.c_str());
	repr_obj.AddString("dialect", IcebergConstants::ViewDuckDBDialect);

	// properties (empty)
	root_object.Add("properties", writer.CreateObject());

	return writer.ToString();
}

void IcebergRestCommit::CreateViews() {
	auto views = plan.CreatedViews();
	if (views.empty()) {
		return;
	}
	for (auto &view : views) {
		IRCAPI::CommitNewView(context, backend, view.id, CreateViewRequestJSON(view));
	}
	plan.OnViewsCreated();
}

//===--------------------------------------------------------------------===//
// Outcome and abort
//===--------------------------------------------------------------------===//

// 4xx = definitive rejection (commit did not land) -> delete the orphan. 5xx / no HTTP status
// (connection error/timeout) = outcome unknown (may have landed) -> keep files. The status is in the extra info of
// the error (IcebergCatalogError::Throw and HTTPException put it there).
bool IcebergRestCommit::CommitOutcomeUnknown(const ErrorData &error) {
	auto status = IcebergCatalogError::HTTPStatusOf(error);
	return status < 400 || status >= 500;
}

//! Whether the catalog still holds the table version that the create request returned.
static bool IsCreatedVersion(const rest_api_objects::LoadTableResult &current,
                             const rest_api_objects::LoadTableResult &created) {
	if (!current.metadata_location || !created.metadata_location) {
		//! Without a metadata location, a commit by another transaction cannot be ruled out.
		return false;
	}
	if (*current.metadata_location != *created.metadata_location) {
		return false;
	}
	return current.metadata.table_uuid == created.metadata.table_uuid;
}

void IcebergRestCommit::DropCreatedTables(IcebergRestBackend &backend, ClientContext &context,
                                          IcebergCommitPlan &plan) {
	for (auto &table : plan.CreatedTables()) {
		auto table_name = IcebergLogType::Redact(context, table.id.ToString());
		try {
			//! The table has been visible to other transactions since it was created, so it is dropped only while
			//! the catalog still holds the version that the create request returned.
			auto current = IcebergLoadTableRequest(table.id.ns.levels, table.id.name).Execute(context, backend);
			if (current.error_) {
				DUCKDB_LOG(context, IcebergLogType,
				           "Iceberg Transaction Cleanup, did not drop table '%s': loading it returned %s", table_name,
				           EnumUtil::ToString(current.status_));
				continue;
			}
			auto &created = table.created->Cast<IcebergLoadTableResponse>();
			if (!IsCreatedVersion(current.result_->result, created.result)) {
				DUCKDB_LOG(context, IcebergLogType,
				           "Iceberg Transaction Cleanup, did not drop table '%s': the catalog does not report the "
				           "version this transaction created",
				           table_name);
				continue;
			}
			IRCAPI::CommitTableDelete(context, backend, table.id.ns.levels, table.id.name);
			DUCKDB_LOG(context, IcebergLogType, "Iceberg Transaction Cleanup, dropped table '%s'", table_name);
		} catch (std::exception &ex) {
			DUCKDB_LOG(context, IcebergLogType, "Iceberg Transaction Cleanup, failed to drop table '%s': %s",
			           table_name, ex.what());
		}
	}
}

} // namespace duckdb
