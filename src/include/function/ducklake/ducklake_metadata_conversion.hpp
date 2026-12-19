#pragma once

#include "iceberg_options.hpp"
#include "duckdb/common/set.hpp"

namespace duckdb {

class IcebergSchemaSet;
namespace iceberg {
namespace ducklake {
vector<string> ConvertDuckLakeMetadata(ClientContext &context, IcebergSchemaSet &schema_set,
                                       const IcebergOptions &options, set<string> table_names_to_skip);
} // namespace ducklake
} // namespace iceberg

} // namespace duckdb
