#pragma once

#include "duckdb/function/copy_function.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"

namespace duckdb {

//! Avro COPY accepts a field ID and nullability together in its field_ids option.
inline Value AvroFieldId(int32_t field_id, bool nullable) {
	return Value::STRUCT(
	    {{"__duckdb_field_id", Value::INTEGER(field_id)}, {"__duckdb_nullable", Value::BOOLEAN(nullable)}});
}

namespace manifest_file {

//! Serialize content without a resolved manifest sequence number. ADDED entries may inherit it later.
idx_t WriteToFile(const IcebergTableMetadata &table_metadata, const IcebergManifestMetadata &manifest_metadata,
                  const vector<IcebergManifestEntry> &manifest_entries, const string &path, CopyFunction &copy_function,
                  DatabaseInstance &db, ClientContext &context);

} // namespace manifest_file

namespace manifest_list {

void WriteToFile(const IcebergTableMetadata &table_metadata, const IcebergLoadedManifestList &manifest_list,
                 CopyFunction &copy_function, DatabaseInstance &db, ClientContext &context);

} // namespace manifest_list

} // namespace duckdb
