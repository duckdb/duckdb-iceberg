#pragma once

#include "duckdb/parser/column_definition.hpp"

namespace duckdb {

struct IcebergColumnDefinition;
ColumnDefinition GetColumnDefinition(const IcebergColumnDefinition &field);

} // namespace duckdb
