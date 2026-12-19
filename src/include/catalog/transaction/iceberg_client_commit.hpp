//===----------------------------------------------------------------------===//
//                         DuckDB
//
// catalog/transaction/iceberg_client_commit.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/main/client_context.hpp"

#include "catalog/iceberg_catalog_types.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"

namespace duckdb {

//! Commits a table change without a catalog server doing it for us: the change's requirements are checked against
//! the table's current metadata, its updates are applied, and the resulting metadata is written to a new metadata
//! file. This is what an Iceberg REST catalog server does on 'POST .../tables/{table}'. Catalogs that only store a
//! pointer to each table's current metadata file (e.g. a SQL catalog) use this and then swap the pointer.
class IcebergClientCommit {
public:
	//! Checks the requirements of 'change' against 'base' and applies its updates to a copy of it.
	//! 'base' is the table's current metadata, or nullptr if the table doesn't exist yet (the change then has to
	//! carry an 'assert-create' requirement). Throws a TransactionException if a requirement is not met.
	static IcebergTableMetadata Apply(optional_ptr<const IcebergTableMetadata> base, const IcebergTableChange &change);
	static void CheckRequirements(optional_ptr<const IcebergTableMetadata> base,
	                              const vector<rest_api_objects::TableRequirement> &requirements);
	//! Whether 'change' creates its table (it carries an 'assert-create' requirement)
	static bool CreatesTable(const IcebergTableChange &change);

	//! Writes 'metadata' as the next version after 'previous' (nullptr for a new table), whose metadata file is
	//! 'previous_metadata_location', into 'metadata_directory'. The previous file is recorded in the metadata-log
	//! with its own last-updated-ms. Returns the new file's path.
	static string WriteMetadataFile(ClientContext &context, IcebergTableMetadata &metadata,
	                                optional_ptr<const IcebergTableMetadata> previous,
	                                const string &previous_metadata_location, const string &metadata_directory);
	//! The version of a metadata file named '<version>-<uuid>.metadata.json' or 'v<version>.metadata.json',
	//! or 0 if the name has neither format
	static idx_t ParseMetadataVersion(const string &metadata_location);

	//! Differences between the table state of 'expected' and 'actual', ignoring fields that legitimately differ
	//! between implementations (timestamps, metadata-log, properties added by a catalog).
	static vector<string> Compare(const IcebergTableMetadata &expected, const IcebergTableMetadata &actual);
};

} // namespace duckdb
