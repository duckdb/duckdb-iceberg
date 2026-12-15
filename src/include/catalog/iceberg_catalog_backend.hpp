//===----------------------------------------------------------------------===//
//                         DuckDB
//
// catalog/iceberg_catalog_backend.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unique_ptr.hpp"

#include "catalog/iceberg_catalog_types.hpp"

namespace duckdb {

class IcebergCommitPlan;
class IcebergScanOrder;
struct IcebergTableFilters;
struct SecretEntry;
struct CreateSecretInput;
struct IcebergScanPlanContext;
struct IcebergServerSideScanPlan;

//! Credentials a catalog vended anew for a table
struct IcebergVendedCredentials {
	vector<IcebergStorageCredential> storage_credentials;
	//! Table config that replaces the config the table was loaded with; unset keeps it
	optional<case_insensitive_map_t<string>> config;
};

//! Optional backend functionality: the catalog vends storage credentials with its tables (IcebergTableAccess) and
//! refreshes them when they expire.
class IcebergCredentialVending {
public:
	virtual ~IcebergCredentialVending();

public:
	//! Whether the tables of this catalog are read with the credentials it vends
	virtual bool VendsCredentials() const = 0;
	//! The secret options every vended secret of this catalog starts from (e.g. the region of the catalog's own
	//! credentials)
	virtual case_insensitive_map_t<Value> GetSecretDefaults(ClientContext &context) = 0;
	//! Adjusts the secret built from a table's vended config before it is stored
	virtual void AdjustConfigSecret(ClientContext &context, CreateSecretInput &info) = 0;
	//! The HTTP secret (e.g. a proxy) whose options every vended secret carries, if any
	virtual unique_ptr<SecretEntry> GetHTTPSecret(ClientContext &context) = 0;
	//! Newly vended credentials for a table
	virtual IcebergCatalogResult<IcebergVendedCredentials> LoadCredentials(ClientContext &context,
	                                                                       const IcebergEntryId &id) = 0;
};

//! Optional backend functionality: the catalog plans table scans on the server.
//! A scan-planning request, built by the backend before planning starts
class IcebergServerScanRequest {
public:
	virtual ~IcebergServerScanRequest();
};

class IcebergServerScanPlanning {
public:
	virtual ~IcebergServerScanPlanning();

public:
	//! Whether the catalog plans scans at all
	virtual bool PlansScans() const = 0;
	//! Builds the request to plan the scan at the snapshot of 'context'. An error here is a bug, not a planning
	//! failure, so the caller doesn't fall back on it
	virtual unique_ptr<IcebergServerScanRequest> CreateScanRequest(IcebergScanPlanContext &context,
	                                                               const IcebergTableFilters &filters,
	                                                               const IcebergScanOrder &scan_order) = 0;
	//! Plans the scan of 'table' with 'request'. Returns false if the server declines to plan it; throws if planning
	//! fails
	virtual bool PlanScan(IcebergScanPlanContext &context, IcebergTable &table, IcebergServerScanRequest &request,
	                      IcebergServerSideScanPlan &result) = 0;
};

//! How DROP SCHEMA behaves
enum class IcebergDropNamespaceMode : uint8_t {
	//! A namespace must be empty to be dropped; CASCADE is refused
	RESTRICT,
	//! Dropping a namespace drops its tables, so DROP SCHEMA requires CASCADE
	CASCADE_ONLY
};

//! What a backend supports. The shared code checks these at statement time, to fail early with the same messages
//! for every backend.
struct IcebergBackendCapabilities {
	//! Views can be listed, loaded and created
	bool list_views = false;
	bool load_views = false;
	bool create_views = false;
	IcebergDropNamespaceMode drop_namespace = IcebergDropNamespaceMode::RESTRICT;
	//! DuckDB may delete the files it wrote when a commit definitely failed
	bool delete_written_files = true;
};

//! The type of a catalog backend, for typed access to the functionality of one backend type (Cast<T>())
enum class IcebergBackendType : uint8_t { REST, METASTORE };

//! Optional cache of loaded table generations. PrepareLoad reserves a place in publication order before a worker
//! can start the load. The caller publishes only after initializing its table successfully.
class IcebergTableCache {
public:
	virtual ~IcebergTableCache() = default;
	virtual shared_ptr<const IcebergLoadedTable> GetCachedTable(ClientContext &context,
	                                                            const IcebergEntryId &table_id) = 0;
	virtual unique_ptr<IcebergTableLoad> PrepareLoad(IcebergEntryId id) = 0;
	virtual void OnTableCreated(const IcebergEntryId &table_id, shared_ptr<const IcebergLoadedTable> table) = 0;
	virtual void OnTableChanged(const IcebergEntryId &table_id, optional_ptr<const IcebergLoadedTable> table,
	                            bool dropped) = 0;
};

//! The part of an Iceberg catalog that differs per catalog type: the protocol to the catalog service and its state.
//! An IcebergCatalog owns one backend for as long as it is attached. Backends must be thread-safe: they are called
//! concurrently by transactions and by the workers of the request executor. A backend never touches catalog entries,
//! table sets or transactions; it takes ids and returns values.
class IcebergCatalogBackend {
public:
	explicit IcebergCatalogBackend(IcebergBackendType type);
	virtual ~IcebergCatalogBackend();

public:
	//! The catalog type in user-facing messages, e.g. "REST Catalog"
	virtual string Name() const = 0;
	const IcebergBackendCapabilities &Capabilities() const {
		return capabilities;
	}

	//===--------------------------------------------------------------------===//
	// Namespaces
	//===--------------------------------------------------------------------===//
	//! The namespace a DuckDB schema name refers to
	virtual IcebergNamespace ParseNamespace(const string &schema_name) const;
	//! Throws if the existence can't be established (e.g. the request is refused)
	virtual bool NamespaceExists(ClientContext &context, const IcebergNamespace &ns) = 0;
	//! Creates a namespace right away, outside of a transaction (DEFAULT_SCHEMA_POLICY 'create'). A namespace that
	//! exists already is not an error
	virtual void CreateNamespace(ClientContext &context, const IcebergNamespace &ns) = 0;
	//! Lists the namespaces under 'parent' (all levels, if the backend lists nested namespaces). A refused listing
	//! returns the namespaces listed so far
	virtual vector<IcebergNamespace> ListNamespaces(ClientContext &context, const IcebergNamespace &parent) = 0;
	virtual IcebergCatalogResult<case_insensitive_map_t<string>>
	LoadNamespaceProperties(ClientContext &context, const IcebergNamespace &ns) = 0;
	//! The properties a namespace created without properties reports, e.g. its default location
	virtual case_insensitive_map_t<string> NewNamespaceProperties(const IcebergNamespace &ns) const {
		return case_insensitive_map_t<string>();
	}

	//===--------------------------------------------------------------------===//
	// Tables and views
	//===--------------------------------------------------------------------===//
	//! Lists the tables or views of a namespace. A missing namespace has no entries; a refused listing returns
	//! FORBIDDEN, and the caller decides whether that is an error
	virtual IcebergCatalogResult<vector<IcebergListedEntry>>
	ListEntries(ClientContext &context, const IcebergNamespace &ns, IcebergEntryKind kind) = 0;
	//! Reads the current table generation. Returns NOT_FOUND for a missing table and NOT_ICEBERG for a non-Iceberg
	//! table.
	virtual IcebergCatalogResult<shared_ptr<const IcebergLoadedTable>> LoadTable(ClientContext &context,
	                                                                             const IcebergEntryId &id) = 0;
	//! Prepares a lookup for the caller or a worker. A backend without a cache only implements LoadTable.
	unique_ptr<IcebergTableLoad> CreateTableLoad(IcebergEntryId id);
	virtual optional_ptr<IcebergTableCache> GetTableCache() {
		return nullptr;
	}
	virtual IcebergCatalogResult<shared_ptr<const IcebergLoadedView>> LoadView(ClientContext &context,
	                                                                           const IcebergEntryId &id);
	//! Table properties the catalog applies to all of its tables, below a table's own configuration
	virtual const case_insensitive_map_t<string> &GetCatalogProperties() const;

	//===--------------------------------------------------------------------===//
	// Statement time
	//===--------------------------------------------------------------------===//
	//! Prepares the creation of a table (e.g. to obtain its location); the table is committed with the transaction
	virtual IcebergCreatedTable CreateTable(ClientContext &context, const IcebergEntryId &id,
	                                        IcebergNewTable &table) = 0;

	//===--------------------------------------------------------------------===//
	// Commit
	//===--------------------------------------------------------------------===//
	//! Throws if the pending changes together with the proposed addition cannot be published atomically.
	//! UPDATE_TABLE proposes adding a distinct table. Without an addition, validate the pending changes themselves.
	virtual void ValidateCommit(const IcebergCommitChanges &changes, optional<IcebergCatalogChange> addition) const = 0;
	//! Publishes the changes of a transaction. On failure, calls MarkOutcomeUnknown on the plan if the changes may
	//! have been published, and throws
	virtual void Commit(ClientContext &context, IcebergCommitPlan &plan) = 0;
	//! Undoes what was published ahead of the commit (CreatedTables of the plan). Must not throw
	virtual void Abort(ClientContext &context, IcebergCommitPlan &plan);

	//===--------------------------------------------------------------------===//
	// Lifetime
	//===--------------------------------------------------------------------===//
	//! The catalog is being detached
	virtual void OnDetach(ClientContext &context);

	//===--------------------------------------------------------------------===//
	// Optional functionality
	//===--------------------------------------------------------------------===//
	virtual optional_ptr<IcebergCredentialVending> GetCredentialVending() {
		return nullptr;
	}
	virtual optional_ptr<IcebergServerScanPlanning> GetServerScanPlanning() {
		return nullptr;
	}

	//===--------------------------------------------------------------------===//
	// Typed access, for the functionality of one backend type
	//===--------------------------------------------------------------------===//
	IcebergBackendType GetBackendType() const {
		return type;
	}
	template <class TARGET>
	TARGET &Cast() {
		if (type != TARGET::TYPE) {
			throw InvalidInputException("This Iceberg catalog is a %s, not a %s", Name(), TARGET::DESCRIPTION);
		}
		return static_cast<TARGET &>(*this);
	}
	template <class TARGET>
	optional_ptr<TARGET> TryCast() {
		if (type != TARGET::TYPE) {
			return nullptr;
		}
		return static_cast<TARGET *>(this);
	}

protected:
	IcebergBackendCapabilities capabilities;

private:
	const IcebergBackendType type;
};

//===--------------------------------------------------------------------===//
// Backend calls the IcebergRequestExecutor runs on its workers. Each owns its inputs.
//===--------------------------------------------------------------------===//
struct IcebergListNamespacesOp {
	using Result = vector<IcebergNamespace>;
	IcebergNamespace parent;
	Result Execute(ClientContext &context, IcebergCatalogBackend &backend) const {
		return backend.ListNamespaces(context, parent);
	}
};

struct IcebergListEntriesOp {
	using Result = IcebergCatalogResult<vector<IcebergListedEntry>>;
	IcebergNamespace ns;
	IcebergEntryKind kind;
	Result Execute(ClientContext &context, IcebergCatalogBackend &backend) const {
		return backend.ListEntries(context, ns, kind);
	}
};

struct IcebergLoadTableOp {
	using Result = IcebergCatalogResult<shared_ptr<const IcebergLoadedTable>>;
	//! Shared with the caller, which publishes the result
	shared_ptr<IcebergTableLoad> load;
	Result Execute(ClientContext &context, IcebergCatalogBackend &backend) const {
		return load->Execute(context);
	}
};

struct IcebergLoadViewOp {
	using Result = IcebergCatalogResult<shared_ptr<const IcebergLoadedView>>;
	IcebergEntryId id;
	Result Execute(ClientContext &context, IcebergCatalogBackend &backend) const {
		return backend.LoadView(context, id);
	}
};

} // namespace duckdb
