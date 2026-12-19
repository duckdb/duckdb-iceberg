#pragma once

namespace duckdb {

class DatabaseInstance;
void RegisterIcebergInsertOverwritePlanner(DatabaseInstance &db);

} // namespace duckdb
