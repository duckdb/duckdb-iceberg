#pragma once

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "planning/iceberg_file_secret.hpp"
#include "rest_catalog/objects/table_metadata.hpp"

namespace duckdb {

//! Describe the first table-version field (table-uuid, location, last-updated-ms, current-snapshot-id) on which the
//! catalog and the metadata file disagree, or return an empty string.
string CatalogMetadataFileMismatch(const rest_api_objects::TableMetadata &catalog,
                                   const rest_api_objects::TableMetadata &file);

//! Orphans are decided by the metadata file and its manifests, so every path is compared in their spelling. Some
//! catalogs answer LoadTable with every path rewritten to another spelling of the same folder: OneLake returns
//! workspace and item IDs while the files keep the names the writer used. This maps the catalog's spelling onto
//! the files'. It is inactive unless ResolveCatalogPathAlias proved both spellings reach one folder.
struct CatalogPathAlias {
	string catalog_location;
	string file_location;
	string catalog_prefix;
	string file_prefix;

	bool Active() const {
		return !catalog_prefix.empty();
	}

	string Translate(const string &path) const;
	rest_api_objects::TableMetadata Translate(const rest_api_objects::TableMetadata &source) const;
};

struct ResolvedCatalogPathAlias {
	CatalogPathAlias alias;
	//! The current metadata file, parsed from the bytes read while resolving the alias, so the caller does not read
	//! it again. Null when the table is not on Azure.
	unique_ptr<rest_api_objects::TableMetadata> metadata_file;
};

//! Accept a catalog spelling of an Azure table location that differs from the metadata file's only when the table
//! version is the same and the current metadata file is byte-identical under both spellings, which shows they reach
//! one folder (a renamed workspace can hand its old name to another one). Otherwise the alias stays inactive and the
//! regular catalog check reports the mismatch. table_location and metadata_location are expanded paths.
ResolvedCatalogPathAlias ResolveCatalogPathAlias(FileSystem &fs, const IcebergFileSecret &file_secret,
                                                 const string &metadata_location, const string &catalog_location,
                                                 const rest_api_objects::TableMetadata &catalog);

} // namespace duckdb
