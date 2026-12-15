//===----------------------------------------------------------------------===//
//                         DuckDB
//
// catalog/metastore/iceberg_metastore.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/main/client_context.hpp"

#include "catalog/iceberg_catalog_backend.hpp"

namespace duckdb {

struct IcebergTableMetadata;

//! One attempt to publish a transaction's changes to a metastore. IcebergMetastoreBackend calls these in a fixed
//! order (namespace creates, namespace properties, table changes, namespace drops) and then Finish().
//!
//! A metastore with transactions (a SQL database) buffers the operations and publishes them together in Finish(). A
//! metastore without them publishes each operation as it is called, and reports that with IsAtomic(): a failure part
//! way through then leaves the earlier operations in place.
//!
//! Conflicts with a concurrent writer are reported as a TransactionException, which the backend retries when that is
//! safe. A CatalogException reports an entry that exists already or doesn't exist.
class IcebergMetastoreCommit {
public:
	virtual ~IcebergMetastoreCommit();

public:
	//! Whether Finish() publishes all operations of the attempt together
	virtual bool IsAtomic() const = 0;

	//===--------------------------------------------------------------------===//
	// Namespaces
	//===--------------------------------------------------------------------===//
	virtual bool NamespaceExists(const IcebergNamespace &ns) = 0;
	virtual void CreateNamespace(const IcebergNamespace &ns) = 0;
	virtual void UpdateNamespaceProperties(const IcebergNamespacePropertyUpdate &update);
	//! Throws a CatalogException if the namespace still has tables or views
	virtual void DropNamespace(const IcebergNamespace &ns) = 0;

	//===--------------------------------------------------------------------===//
	// Tables and views
	//===--------------------------------------------------------------------===//
	//! The location of the entry's current metadata file, empty if there is no such entry
	virtual string LoadMetadataLocation(const IcebergEntryId &id, IcebergEntryKind kind) = 0;
	//! Adds an entry pointing at its first metadata file. Throws a CatalogException if a table or view with the name
	//! exists already.
	virtual void CreateEntry(const IcebergEntryId &id, IcebergEntryKind kind, const string &metadata_location) = 0;
	//! Points an entry at 'new_location' if it still points at 'base_location', throws a TransactionException
	//! otherwise
	virtual void SwapMetadataLocation(const IcebergEntryId &id, IcebergEntryKind kind, const string &base_location,
	                                  const string &new_location) = 0;
	//! Throws a CatalogException if the entry doesn't exist
	virtual void DropEntry(const IcebergEntryId &id, IcebergEntryKind kind) = 0;
	//! Throws a CatalogException if the entry doesn't exist or the new name is taken
	virtual void RenameEntry(const IcebergEntryId &id, IcebergEntryKind kind, const string &new_name);

	//===--------------------------------------------------------------------===//
	// End of the attempt
	//===--------------------------------------------------------------------===//
	virtual void Finish() = 0;
	//! Undoes what can be undone after a failed attempt. Must not throw.
	virtual void Abort() = 0;

public:
	//! Whether a change of this attempt may be visible to others: the attempt can't be retried then, and the files it
	//! wrote may be referenced
	bool HasPublished() const {
		return published;
	}
	void MarkPublished() {
		published = true;
	}

private:
	bool published = false;
};

//! The service of an Iceberg catalog that only stores a pointer to each table's current metadata file, like
//! BaseMetastoreCatalog of Iceberg Java: a SQL database (the JDBC catalog), and later AWS Glue or a file system.
//! DuckDB writes the metadata files itself (see IcebergClientCommit), and the metastore lists the namespaces and
//! entries, looks up the pointers and swaps them in an IcebergMetastoreCommit. IcebergMetastoreBackend turns a
//! metastore into a catalog backend. Metastores must be thread-safe.
class IcebergMetastore {
public:
	virtual ~IcebergMetastore();

public:
	//! The catalog type in user-facing messages, e.g. "SQL Catalog"
	virtual string Name() const = 0;
	//! Adjusts the capabilities of the backend (they start from the defaults of a metastore: no views, RESTRICT)
	virtual void GetCapabilities(IcebergBackendCapabilities &capabilities) const;
	//! Whether every commit of this metastore publishes all of its changes together (IcebergMetastoreCommit::IsAtomic)
	virtual bool AtomicCommits() const = 0;

	//===--------------------------------------------------------------------===//
	// Reads
	//===--------------------------------------------------------------------===//
	virtual bool NamespaceExists(ClientContext &context, const IcebergNamespace &ns) = 0;
	virtual vector<IcebergNamespace> ListNamespaces(ClientContext &context, const IcebergNamespace &parent) = 0;
	//! The properties of a namespace. NOT_FOUND if it doesn't exist
	virtual IcebergCatalogResult<case_insensitive_map_t<string>> LoadNamespaceProperties(ClientContext &context,
	                                                                                     const IcebergNamespace &ns);
	//! The properties a namespace created without properties reports
	virtual case_insensitive_map_t<string> NewNamespaceProperties(const IcebergNamespace &ns) const {
		return case_insensitive_map_t<string>();
	}
	virtual vector<IcebergListedEntry> ListEntries(ClientContext &context, const IcebergNamespace &ns,
	                                               IcebergEntryKind kind) = 0;
	//! The location of the entry's current metadata file, empty if there is no such entry
	virtual string LookupMetadataLocation(ClientContext &context, const IcebergEntryId &id, IcebergEntryKind kind) = 0;

	//===--------------------------------------------------------------------===//
	// Writes
	//===--------------------------------------------------------------------===//
	//! The location of a new table that doesn't request one. By default the 'location' property of its namespace,
	//! followed by the table name
	virtual string DefaultTableLocation(ClientContext &context, const IcebergEntryId &id, IcebergNewTable &table);
	//! Starts an attempt to publish a transaction's changes
	virtual unique_ptr<IcebergMetastoreCommit> BeginCommit(ClientContext &context) = 0;
	//! Writes the metadata file of a table commit and returns its location. By default this writes
	//! '<metadata directory>/<version>-<uuid>.metadata.json'. A metastore whose metadata files are the pointer (a file
	//! system) creates the next version here, and throws a TransactionException if it exists already.
	virtual string WriteMetadata(ClientContext &context, IcebergMetastoreCommit &commit, const IcebergEntryId &id,
	                             IcebergTableMetadata &metadata, optional_ptr<const IcebergTableMetadata> base,
	                             const string &base_location);
	//! The directory under which the files a dropped table's metadata references are removed (and the directories
	//! left empty), empty to keep its files
	virtual string PurgeLocation(const IcebergTableMetadata &metadata) const;
	//! The catalog is detached
	virtual void OnDetach(ClientContext &context);
};

} // namespace duckdb
