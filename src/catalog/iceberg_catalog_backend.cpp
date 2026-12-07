#include "catalog/iceberg_catalog_backend.hpp"

#include "catalog/rest/iceberg_catalog.hpp"

namespace duckdb {

IcebergLoadTableResult IcebergCatalogBackend::LoadTable(ClientContext &context, const vector<string> &ns,
                                                        const string &table_name,
                                                        optional_ptr<const LoadTableCachePublication> publication) {
	if (publication) {
		return LoadTable(context, ns, table_name, publication->cached_result, publication->etag);
	}
	return LoadTable(context, ns, table_name, nullptr, string());
}

} // namespace duckdb
