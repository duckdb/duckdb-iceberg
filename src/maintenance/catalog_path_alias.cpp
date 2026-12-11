#include "maintenance/catalog_path_alias.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/gzip_file_system.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/string_util.hpp"
#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "maintenance/orphan_scanner.hpp"

namespace duckdb {

namespace {

constexpr const char *REMOVE_ORPHAN_FILES_NAME = "iceberg_remove_orphan_files";

string ReadMetadataFileBytes(FileSystem &fs, const IcebergFileSecret &file_secret, const string &path) {
	OpenFileInfo file(path);
	file_secret.Apply(file);
	return IcebergUtils::FileToString(file, fs);
}

bool IsGzipMetadataFile(const string &path) {
	return StringUtil::EndsWith(path, ".metadata.json.gz") || StringUtil::EndsWith(path, "gz.metadata.json");
}

} // namespace

string CatalogMetadataFileMismatch(const rest_api_objects::TableMetadata &catalog,
                                   const rest_api_objects::TableMetadata &file) {
	if (catalog.table_uuid != file.table_uuid) {
		return StringUtil::Format("table-uuid '%s' (catalog) vs '%s' (metadata file)", catalog.table_uuid,
		                          file.table_uuid);
	}
	if (catalog.location != file.location) {
		return StringUtil::Format("location '%s' (catalog) vs '%s' (metadata file)",
		                          catalog.location.value_or("<missing>"), file.location.value_or("<missing>"));
	}
	if (catalog.last_updated_ms != file.last_updated_ms) {
		return StringUtil::Format("last-updated-ms %lld (catalog) vs %lld (metadata file)",
		                          catalog.last_updated_ms.value_or(-1), file.last_updated_ms.value_or(-1));
	}
	if (catalog.current_snapshot_id.value_or(-1) != file.current_snapshot_id.value_or(-1)) {
		return StringUtil::Format("current-snapshot-id %lld (catalog) vs %lld (metadata file)",
		                          catalog.current_snapshot_id.value_or(-1), file.current_snapshot_id.value_or(-1));
	}
	return string();
}

string CatalogPathAlias::Translate(const string &path) const {
	if (!Active()) {
		return path;
	}
	if (path == catalog_location || path + "/" == catalog_prefix) {
		return file_location;
	}
	if (!StringUtil::StartsWith(path, catalog_prefix)) {
		return path;
	}
	return file_prefix + path.substr(catalog_prefix.size());
}

rest_api_objects::TableMetadata CatalogPathAlias::Translate(const rest_api_objects::TableMetadata &source) const {
	auto result = source.Copy();
	if (!Active()) {
		return result;
	}
	if (result.location && *result.location == catalog_location) {
		*result.location = file_location;
	}
	if (result.properties) {
		for (auto &entry : *result.properties) {
			if (StringUtil::StartsWith(entry.first, "write.") && StringUtil::EndsWith(entry.first, ".path")) {
				entry.second = Translate(entry.second);
			}
		}
	}
	if (result.snapshots) {
		for (auto &snapshot : *result.snapshots) {
			if (snapshot.manifest_list) {
				*snapshot.manifest_list = Translate(*snapshot.manifest_list);
			}
			if (snapshot.manifests) {
				for (auto &manifest : *snapshot.manifests) {
					manifest = Translate(manifest);
				}
			}
		}
	}
	if (result.metadata_log) {
		for (auto &item : result.metadata_log->value) {
			item.metadata_file = Translate(item.metadata_file);
		}
	}
	if (result.statistics) {
		for (auto &stats : *result.statistics) {
			stats.statistics_path = Translate(stats.statistics_path);
		}
	}
	if (result.partition_statistics) {
		for (auto &stats : *result.partition_statistics) {
			stats.statistics_path = Translate(stats.statistics_path);
		}
	}
	return result;
}

ResolvedCatalogPathAlias ResolveCatalogPathAlias(FileSystem &fs, const IcebergFileSecret &file_secret,
                                                 const string &metadata_location, const string &catalog_location,
                                                 const rest_api_objects::TableMetadata &catalog) {
	ResolvedCatalogPathAlias result;
	if (!IsAzureOrphanPath(catalog_location) || !IsAzureOrphanPath(metadata_location)) {
		return result;
	}
	// The only read of the current metadata file under the catalog's spelling. The caller reuses the parsed result.
	const auto catalog_bytes = ReadMetadataFileBytes(fs, file_secret, metadata_location);
	result.metadata_file = make_uniq<rest_api_objects::TableMetadata>(IcebergTableMetadata::ParseJSON(
	    IsGzipMetadataFile(metadata_location) ? GZipFileSystem::UncompressGZIPString(catalog_bytes) : catalog_bytes));
	const auto &contents = *result.metadata_file;
	if (!contents.location || !catalog.location || *contents.location == *catalog.location) {
		return result;
	}
	auto same_version = contents.Copy();
	same_version.location = catalog.location;
	if (!CatalogMetadataFileMismatch(catalog, same_version).empty()) {
		return result;
	}
	const auto &file_location = *contents.location;
	if (!IsAzureOrphanPath(file_location) ||
	    !StringUtil::StartsWith(metadata_location, OrphanDirectoryPrefix(catalog_location))) {
		return result;
	}
	CatalogPathAlias alias;
	alias.catalog_location = catalog_location;
	alias.file_location = file_location;
	alias.catalog_prefix = OrphanDirectoryPrefix(catalog_location);
	alias.file_prefix = OrphanDirectoryPrefix(file_location);
	const auto file_spelling = alias.Translate(metadata_location);
	string file_bytes;
	try {
		file_bytes = ReadMetadataFileBytes(fs, file_secret, file_spelling);
	} catch (const std::exception &ex) {
		throw TransactionException("%s: the catalog spells the table location '%s', the metadata file '%s', and the "
		                           "metadata file cannot be read under its own spelling: %s",
		                           REMOVE_ORPHAN_FILES_NAME, catalog_location, file_location, ex.what());
	}
	if (catalog_bytes != file_bytes) {
		throw TransactionException("%s: the catalog spells the table location '%s', the metadata file '%s', and "
		                           "they do not reach the same metadata file",
		                           REMOVE_ORPHAN_FILES_NAME, catalog_location, file_location);
	}
	// The bytes are identical, so the parsed file stands for the file spelling too.
	result.alias = std::move(alias);
	return result;
}

} // namespace duckdb
