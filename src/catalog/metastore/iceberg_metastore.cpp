#include "catalog/metastore/iceberg_metastore.hpp"

#include "duckdb/common/string_util.hpp"

#include "catalog/transaction/iceberg_client_commit.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// IcebergMetastoreCommit
//===--------------------------------------------------------------------===//

IcebergMetastoreCommit::~IcebergMetastoreCommit() {
}

void IcebergMetastoreCommit::UpdateNamespaceProperties(const IcebergNamespacePropertyUpdate &update) {
	throw NotImplementedException("Namespace properties are not supported by this Iceberg catalog");
}

void IcebergMetastoreCommit::RenameEntry(const IcebergEntryId &id, IcebergEntryKind kind, const string &new_name) {
	throw NotImplementedException("Renaming tables is not supported by this Iceberg catalog");
}

//===--------------------------------------------------------------------===//
// IcebergMetastore
//===--------------------------------------------------------------------===//

IcebergMetastore::~IcebergMetastore() {
}

void IcebergMetastore::GetCapabilities(IcebergBackendCapabilities &capabilities) const {
}

IcebergCatalogResult<case_insensitive_map_t<string>>
IcebergMetastore::LoadNamespaceProperties(ClientContext &context, const IcebergNamespace &ns) {
	if (!NamespaceExists(context, ns)) {
		return IcebergCatalogError(
		    IcebergCatalogStatus::NOT_FOUND,
		    ErrorData(ExceptionType::CATALOG, StringUtil::Format("Namespace %s does not exist", ns.ToString())));
	}
	return case_insensitive_map_t<string>();
}

string IcebergMetastore::DefaultTableLocation(ClientContext &context, const IcebergEntryId &id,
                                              IcebergNewTable &table) {
	auto &properties = table.namespace_properties();
	auto location = properties.find("location");
	if (location == properties.end() || location->second.empty()) {
		throw InvalidInputException("Cannot create table %s without a 'location': the namespace has no 'location' "
		                            "property",
		                            id.ToString());
	}
	auto result = location->second;
	StringUtil::RTrim(result, "/");
	return result + "/" + table.name;
}

string IcebergMetastore::WriteMetadata(ClientContext &context, IcebergMetastoreCommit &commit, const IcebergEntryId &id,
                                       IcebergTableMetadata &metadata, optional_ptr<const IcebergTableMetadata> base,
                                       const string &base_location) {
	auto &fs = FileSystem::GetFileSystem(context);
	auto metadata_directory = metadata.GetMetadataPath(fs);
	if (!fs.IsRemoteFile(metadata_directory)) {
		fs.CreateDirectoriesRecursive(metadata_directory);
	}
	return IcebergClientCommit::WriteMetadataFile(context, metadata, base, base_location, metadata_directory);
}

string IcebergMetastore::PurgeLocation(const IcebergTableMetadata &metadata) const {
	return string();
}

void IcebergMetastore::OnDetach(ClientContext &context) {
}

} // namespace duckdb
