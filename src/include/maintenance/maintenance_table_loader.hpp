#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/qualified_name.hpp"

namespace duckdb {

class IcebergCatalog;
class IcebergSchemaEntry;
struct IcebergTable;

QualifiedName ResolveMaintenanceTableName(ClientContext &context, const string &identifier, const char *function_name);

IcebergCatalog &GetMaintenanceIcebergCatalog(ClientContext &context, const QualifiedName &table_name,
                                             const string &function_name);

IcebergSchemaEntry &LoadIcebergSchema(ClientContext &context, const QualifiedName &table_name,
                                      const string &function_name);

//! Load metadata into a new table-information instance instead of reusing an
//! already-filled catalog entry.
shared_ptr<IcebergTable> ReloadIcebergTableShared(ClientContext &context, const QualifiedName &table_name,
                                                  const string &function_name);

} // namespace duckdb
