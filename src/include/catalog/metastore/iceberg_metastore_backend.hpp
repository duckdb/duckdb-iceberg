//===----------------------------------------------------------------------===//
//                         DuckDB
//
// catalog/metastore/iceberg_metastore_backend.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/mutex.hpp"

#include "catalog/iceberg_catalog_backend.hpp"
#include "catalog/metastore/iceberg_metastore.hpp"
#include "rest_catalog/objects/table_metadata.hpp"

namespace duckdb {

//! A table generation of a metastore catalog: the metadata file a metastore entry pointed at when it was loaded, or
//! the in-memory metadata of a table created by this transaction
class IcebergMetastoreLoadedTable : public IcebergLoadedTable {
public:
	IcebergMetastoreLoadedTable(rest_api_objects::TableMetadata metadata, optional<string> metadata_location);

	const rest_api_objects::TableMetadata &GetSpecMetadata() const override {
		return spec_metadata;
	}
	optional<string> GetMetadataLocation() const override {
		return metadata_location;
	}
	shared_ptr<const IcebergTableMetadata> GetMetadata(ClientContext &context, const IcebergTable &table,
	                                                   bool allow_fallback = true) const override;

private:
	const rest_api_objects::TableMetadata spec_metadata;
	const optional<string> metadata_location;
	mutable mutex lock;
	mutable shared_ptr<const IcebergTableMetadata> metadata;
};

//! A catalog backend over an IcebergMetastore. DuckDB writes the metadata files itself: a commit applies each table's
//! changes to its current metadata client-side (IcebergClientCommit), writes the next metadata file and swaps the
//! metastore's pointer to it, see IcebergMetastoreCommitRun. Tables are always revalidated on load (no
//! MAX_TABLE_STALENESS, no ETags), and there is no credential vending or server-side scan planning.
class IcebergMetastoreBackend : public IcebergCatalogBackend {
public:
	static constexpr IcebergBackendType TYPE = IcebergBackendType::METASTORE;
	static constexpr const char *DESCRIPTION = "metastore catalog";
	//! Test-only setting injecting a lost response after a metastore change, see IcebergMetastoreCommitRun
	static constexpr const char *FAULT_SETTING = "iceberg_test_metastore_commit_fault";

public:
	IcebergMetastoreBackend(unique_ptr<IcebergMetastore> metastore, bool purge_requested, bool remove_files_on_delete);
	~IcebergMetastoreBackend() override;

public:
	string Name() const override {
		return metastore->Name();
	}
	IcebergMetastore &GetMetastore() const {
		return *metastore;
	}
	bool PurgeRequested() const {
		return purge_requested;
	}

	bool NamespaceExists(ClientContext &context, const IcebergNamespace &ns) override;
	void CreateNamespace(ClientContext &context, const IcebergNamespace &ns) override;
	vector<IcebergNamespace> ListNamespaces(ClientContext &context, const IcebergNamespace &parent) override;
	IcebergCatalogResult<case_insensitive_map_t<string>> LoadNamespaceProperties(ClientContext &context,
	                                                                             const IcebergNamespace &ns) override;
	case_insensitive_map_t<string> NewNamespaceProperties(const IcebergNamespace &ns) const override;

	IcebergCatalogResult<vector<IcebergListedEntry>> ListEntries(ClientContext &context, const IcebergNamespace &ns,
	                                                             IcebergEntryKind kind) override;
	IcebergCatalogResult<shared_ptr<const IcebergLoadedTable>> LoadTable(ClientContext &context,
	                                                                     const IcebergEntryId &id) override;

	IcebergCreatedTable CreateTable(ClientContext &context, const IcebergEntryId &id, IcebergNewTable &table) override;
	void ValidateCommit(const IcebergCommitChanges &changes, optional<IcebergCatalogChange> addition) const override;
	void Commit(ClientContext &context, IcebergCommitPlan &plan) override;
	void OnDetach(ClientContext &context) override;

public:
	//! Reads the table metadata file at 'metadata_location'
	static rest_api_objects::TableMetadata ReadMetadataFile(ClientContext &context, const string &metadata_location);

private:
	unique_ptr<IcebergMetastore> metastore;
	//! PURGE_REQUESTED: a dropped table's files are removed (see IcebergMetastore::PurgeLocation)
	const bool purge_requested;
};

} // namespace duckdb
