#include "storage/metadata/iceberg_table_metadata_io.hpp"
#include "catalog/metastore/iceberg_metastore_backend.hpp"

#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/uuid.hpp"

#include "catalog/metastore/iceberg_metastore_commit_run.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// IcebergMetastoreLoadedTable
//===--------------------------------------------------------------------===//

IcebergMetastoreLoadedTable::IcebergMetastoreLoadedTable(rest_api_objects::TableMetadata metadata_p,
                                                         optional<string> metadata_location_p)
    : IcebergLoadedTable(IcebergTableAccess()), spec_metadata(std::move(metadata_p)),
      metadata_location(std::move(metadata_location_p)) {
}

shared_ptr<const IcebergTableMetadata>
IcebergMetastoreLoadedTable::GetMetadata(ClientContext &context, const IcebergTable &table, bool allow_fallback) const {
	lock_guard<mutex> guard(lock);
	if (!metadata) {
		metadata = make_shared_ptr<const IcebergTableMetadata>(IcebergTableMetadata::FromTableMetadata(spec_metadata));
	}
	return metadata;
}

//===--------------------------------------------------------------------===//
// IcebergMetastoreBackend
//===--------------------------------------------------------------------===//

IcebergMetastoreBackend::IcebergMetastoreBackend(unique_ptr<IcebergMetastore> metastore_p, bool remove_files_on_delete)
    : IcebergCatalogBackend(TYPE), metastore(std::move(metastore_p)) {
	capabilities.list_views = false;
	capabilities.load_views = false;
	capabilities.create_views = false;
	capabilities.drop_namespace = IcebergDropNamespaceMode::RESTRICT;
	capabilities.delete_written_files = remove_files_on_delete;
	metastore->GetCapabilities(capabilities);
}

IcebergMetastoreBackend::~IcebergMetastoreBackend() {
}

rest_api_objects::TableMetadata IcebergMetastoreBackend::ReadMetadataFile(ClientContext &context,
                                                                          const string &metadata_location) {
	auto &fs = FileSystem::GetFileSystem(context);
	return IcebergTableMetadataIO::Parse(OpenFileInfo(metadata_location), fs, "none");
}

//===--------------------------------------------------------------------===//
// Namespaces
//===--------------------------------------------------------------------===//

bool IcebergMetastoreBackend::NamespaceExists(ClientContext &context, const IcebergNamespace &ns) {
	return metastore->NamespaceExists(context, ns);
}

void IcebergMetastoreBackend::CreateNamespace(ClientContext &context, const IcebergNamespace &ns) {
	auto commit = metastore->BeginCommit(context);
	try {
		if (!commit->NamespaceExists(ns)) {
			commit->CreateNamespace(ns);
		}
		commit->Finish();
	} catch (...) {
		commit->Abort();
		throw;
	}
}

vector<IcebergNamespace> IcebergMetastoreBackend::ListNamespaces(ClientContext &context,
                                                                 const IcebergNamespace &parent) {
	return metastore->ListNamespaces(context, parent);
}

IcebergCatalogResult<case_insensitive_map_t<string>>
IcebergMetastoreBackend::LoadNamespaceProperties(ClientContext &context, const IcebergNamespace &ns) {
	return metastore->LoadNamespaceProperties(context, ns);
}

case_insensitive_map_t<string> IcebergMetastoreBackend::NewNamespaceProperties(const IcebergNamespace &ns) const {
	return metastore->NewNamespaceProperties(ns);
}

//===--------------------------------------------------------------------===//
// Tables
//===--------------------------------------------------------------------===//

IcebergCatalogResult<vector<IcebergListedEntry>>
IcebergMetastoreBackend::ListEntries(ClientContext &context, const IcebergNamespace &ns, IcebergEntryKind kind) {
	return metastore->ListEntries(context, ns, kind);
}

IcebergCatalogResult<shared_ptr<const IcebergLoadedTable>>
IcebergMetastoreBackend::LoadTable(ClientContext &context, const IcebergEntryId &id) {
	// Metastore catalogs always revalidate: every load looks up the current metadata location
	auto metadata_location = metastore->LookupMetadataLocation(context, id, IcebergEntryKind::TABLE);
	if (metadata_location.empty()) {
		return IcebergCatalogError::FromMetastore(metastore->Name(), IcebergCatalogStatus::NOT_FOUND,
		                                          IcebergCatalogOperation::LOAD_TABLE,
		                                          IcebergCatalogSubject::Table(id));
	}
	auto metadata = ReadMetadataFile(context, metadata_location);
	return shared_ptr<const IcebergLoadedTable>(
	    make_shared_ptr<IcebergMetastoreLoadedTable>(std::move(metadata), std::move(metadata_location)));
}

//! The metadata of a new table, before its first commit applies the updates that create it
static IcebergTableMetadata CreateInitialMetadata(const IcebergNewTable &table, const string &location) {
	if (!table.schema) {
		throw InternalException("Attempted to create table metadata without a schema");
	}
	auto initial_schema = table.schema->Copy();
	initial_schema->schema_id = 0;
	auto max_field_id = initial_schema->GetMaxFieldId();
	map<int32_t, shared_ptr<const IcebergTableSchema>> schemas;
	schemas.emplace(0, std::move(initial_schema));
	IcebergTableMetadata result {IcebergTableMetadataSchemas(std::move(schemas))};
	result.table_uuid = UUID::ToString(UUID::GenerateRandomUUID());
	result.location = location;
	result.iceberg_version = NumericCast<int32_t>(table.format_version);
	result.SetCurrentSchemaId(0);
	result.last_column_id = max_field_id;

	// Partition field ids start at 1000, so an unpartitioned table has last-partition-id 999
	int32_t last_partition_id = 999;
	auto initial_spec = table.partition_spec;
	initial_spec.spec_id = 0;
	for (auto &field : initial_spec.fields) {
		last_partition_id = MaxValue<int32_t>(last_partition_id, NumericCast<int32_t>(field.partition_field_id));
	}
	result.partition_specs.emplace(0, std::move(initial_spec));
	result.default_spec_id = 0;
	result.last_partition_field_id = last_partition_id;

	result.sort_specs.emplace(table.sort_order.sort_order_id, table.sort_order);
	result.default_sort_order_id = table.sort_order.sort_order_id;

	result.table_properties = table.properties;
	result.last_updated_ms = timestamp_ms_t(Timestamp::GetEpochMs(Timestamp::GetCurrentTimestamp()));
	result.last_sequence_number = 0;
	if (result.iceberg_version >= 3) {
		result.next_row_id = 0;
	}
	return result;
}

IcebergCreatedTable IcebergMetastoreBackend::CreateTable(ClientContext &context, const IcebergEntryId &id,
                                                         IcebergNewTable &table) {
	auto location = table.location;
	if (location.empty()) {
		location = metastore->DefaultTableLocation(context, id, table);
	}
	StringUtil::RTrim(location, "/");
	auto metadata = CreateInitialMetadata(table, location);
	// A catalog server creates the metadata directory of a new table; here the manifests are the first files in it
	auto &fs = FileSystem::GetFileSystem(context);
	auto metadata_directory = IcebergTableMetadataIO::GetMetadataPath(metadata, fs);
	if (!fs.IsRemoteFile(metadata_directory)) {
		fs.CreateDirectoriesRecursive(metadata_directory);
	}
	auto json = metadata.ToJSON();
	auto doc = JSONDocument::Parse(json.c_str(), json.size(), JSONReadFlags::ALLOW_INF_AND_NAN);

	// The table is created at commit from empty metadata, like a table that is stage-created in a REST catalog
	IcebergCreatedTable created;
	created.initial = make_shared_ptr<const IcebergMetastoreLoadedTable>(
	    rest_api_objects::TableMetadata::FromJSON(doc->GetRoot()), optional<string>());
	created.exists_in_catalog = false;
	created.needs_assert_create = true;
	created.add_create_updates = true;
	return created;
}

//===--------------------------------------------------------------------===//
// Commit
//===--------------------------------------------------------------------===//

void IcebergMetastoreBackend::ValidateCommit(const IcebergCommitChanges &changes,
                                             optional<IcebergCatalogChange> addition) const {
	auto table_change = changes.table_change;
	idx_t requests = (table_change != IcebergTableChangeKind::NONE) + changes.namespace_changes + changes.view_changes;
	auto updated_tables = changes.updated_tables;
	if (addition) {
		switch (*addition) {
		case IcebergCatalogChange::UPDATE_TABLE:
			// A transaction holds either table updates, or one drop, or one rename
			if (table_change == IcebergTableChangeKind::DROP || table_change == IcebergTableChangeKind::RENAME) {
				throw TransactionException("Iceberg %s cannot commit this transaction atomically because it mixes "
				                           "table updates with rename/drop requests",
				                           Name());
			}
			updated_tables++;
			requests += table_change == IcebergTableChangeKind::NONE;
			break;
		case IcebergCatalogChange::DROP_TABLE:
		case IcebergCatalogChange::RENAME_TABLE:
			if (table_change != IcebergTableChangeKind::NONE) {
				throw TransactionException("Iceberg %s cannot commit this transaction atomically because it mixes "
				                           "table updates with rename/drop requests",
				                           Name());
			}
			requests++;
			break;
		case IcebergCatalogChange::NAMESPACE:
			requests++;
			break;
		case IcebergCatalogChange::VIEW:
			throw NotImplementedException("The Iceberg %s does not support views", Name());
		}
	}
	if (changes.view_changes) {
		throw NotImplementedException("The Iceberg %s does not support views", Name());
	}
	if (metastore->AtomicCommits()) {
		// Namespace changes and the changes of any number of tables are published together
		return;
	}
	if (requests > 1 || updated_tables > 1) {
		throw TransactionException("Iceberg %s cannot commit this transaction atomically: it publishes each change on "
		                           "its own, so change one table or namespace per transaction",
		                           Name());
	}
}

void IcebergMetastoreBackend::Commit(ClientContext &context, IcebergCommitPlan &plan) {
	IcebergMetastoreCommitRun(*this, context, plan).Run();
}

void IcebergMetastoreBackend::OnDetach(ClientContext &context) {
	metastore->OnDetach(context);
}

} // namespace duckdb
