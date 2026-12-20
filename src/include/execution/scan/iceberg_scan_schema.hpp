#pragma once

#include "duckdb/common/multi_file/multi_file_data.hpp"

namespace duckdb {

struct IcebergColumnDefinition;
MultiFileColumnDefinition GetMultiFileColumnDefinition(const IcebergColumnDefinition &field);

} // namespace duckdb
