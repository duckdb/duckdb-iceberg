#include "iceberg_options.hpp"
#include "storage/metadata/iceberg_snapshot_selection.hpp"
#include "storage/metadata/iceberg_table_metadata_io.hpp"
#include "storage/iceberg_file_utils.hpp"
#include "common/iceberg_location.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

//! ----------- Find Metadata -----------

// Function to generate a metadata file url from version and format string
// default format is "v%s%s.metadata.json" -> v00###-xxxxxxxxx-.gz.metadata.json
static string GenerateMetaDataUrl(FileSystem &fs, const string &meta_path, string &table_version,
                                  const IcebergOptions &options) {
	// TODO: Need to URL Encode table_version
	string compression_suffix = "";
	string url;
	if (options.metadata_compression_codec == "gzip") {
		compression_suffix = ".gz";
	}
	auto version_name_formats = StringUtil::Split(options.version_name_format, ',');
	vector<string> tried_paths;
	for (auto try_format : version_name_formats) {
		url = fs.JoinPath(meta_path, StringUtil::Format(try_format, table_version, compression_suffix));
		tried_paths.push_back(url);
		if (fs.FileExists(url)) {
			return url;
		}
	}

	string error;
	error = StringUtil::Format("Iceberg metadata file not found for table version '%s' using '%s' compression and "
	                           "format(s): '%s', tried paths:\n",
	                           table_version, options.metadata_compression_codec, options.version_name_format);
	error += StringUtil::Join(tried_paths, "\n");
	throw InvalidConfigurationException(error);
}

string IcebergTableMetadataIO::GetTableVersionFromHint(const string &meta_path, FileSystem &fs,
                                                       string version_file = DEFAULT_VERSION_HINT_FILE) {
	auto version_file_path = fs.JoinPath(meta_path, version_file);
	auto version_file_content = IcebergFileUtils::FileToString(version_file_path, fs);

	try {
		return version_file_content;
	} catch (std::invalid_argument &e) {
		throw InvalidConfigurationException("Iceberg version hint file contains invalid value");
	} catch (std::out_of_range &e) {
		throw InvalidConfigurationException("Iceberg version hint file contains invalid value");
	}
}

bool IcebergTableMetadataIO::UnsafeVersionGuessingEnabled(ClientContext &context) {
	Value result;
	(void)context.TryGetCurrentSetting(VERSION_GUESSING_CONFIG_VARIABLE, result);
	return !result.IsNull() && result.GetValue<bool>();
}

string IcebergTableMetadataIO::GuessTableVersion(const string &meta_path, FileSystem &fs,
                                                 const IcebergOptions &options) {
	string selected_metadata;
	string version_pattern = "*"; // TODO: Different "table_version" strings could customize this
	string compression_suffix = "";

	auto &metadata_compression_codec = options.metadata_compression_codec;
	auto &version_format = options.version_name_format;

	if (metadata_compression_codec == "gzip") {
		compression_suffix = ".gz";
	}

	for (auto try_format : StringUtil::Split(version_format, ',')) {
		auto glob_pattern = StringUtil::Format(try_format, version_pattern, compression_suffix);

		auto found_versions = fs.Glob(fs.JoinPath(meta_path, glob_pattern));
		if (found_versions.size() > 0) {
			selected_metadata = PickTableVersion(found_versions, glob_pattern);
			if (!selected_metadata.empty()) { // Found one
				return selected_metadata;
			}
		}
	}

	throw InvalidConfigurationException(
	    "Could not guess Iceberg table version using '%s' compression and format(s): '%s'", metadata_compression_codec,
	    version_format);
}

//! The number matched by the glob's wildcard, before any '-'
static optional<int64_t> ParseMetadataVersion(const string &path, const string &glob) {
	auto wildcard = glob.find('*');
	if (wildcard == string::npos) {
		return optional<int64_t>();
	}
	auto prefix = glob.substr(0, wildcard);
	auto suffix = glob.substr(wildcard + 1);
	auto file_name = StringUtil::GetFileName(path);
	if (file_name.size() < prefix.size() + suffix.size() || !StringUtil::StartsWith(file_name, prefix) ||
	    !StringUtil::EndsWith(file_name, suffix)) {
		return optional<int64_t>();
	}
	auto version = file_name.substr(prefix.size(), file_name.size() - prefix.size() - suffix.size());
	version = version.substr(0, version.find('-'));
	for (auto c : version) {
		if (!StringUtil::CharacterIsDigit(c)) {
			return optional<int64_t>();
		}
	}
	int64_t result;
	if (!TryCast::Operation<string_t, int64_t>(string_t(version), result, true)) {
		return optional<int64_t>();
	}
	return result;
}

//! The newest metadata file: the highest version, with files that have no version oldest, then the last path
string IcebergTableMetadataIO::PickTableVersion(const vector<OpenFileInfo> &found_metadata, const string &glob) {
	optional_ptr<const OpenFileInfo> newest;
	optional<int64_t> newest_version;
	for (auto &file : found_metadata) {
		auto version = ParseMetadataVersion(file.path, glob);
		if (!newest || version > newest_version || (version == newest_version && file.path > newest->path)) {
			newest = &file;
			newest_version = version;
		}
	}
	return newest ? newest->path : string();
}

string IcebergTableMetadataIO::GetMetaDataPath(ClientContext &context, const string &path, FileSystem &fs,
                                               const IcebergOptions &options) {
	string version_hint;
	string meta_path = fs.JoinPath(path, "metadata");

	auto &table_version = options.table_version;

	if (StringUtil::EndsWith(path, ".json")) {
		// We've been given a real metadata path. Nothing else to do.
		return path;
	}
	if (StringUtil::EndsWith(table_version, ".text") || StringUtil::EndsWith(table_version, ".txt")) {
		// We were given a hint filename
		version_hint = GetTableVersionFromHint(meta_path, fs, table_version);
		return GenerateMetaDataUrl(fs, meta_path, version_hint, options);
	}
	if (table_version != UNKNOWN_TABLE_VERSION) {
		// We were given an explicit version number
		version_hint = table_version;
		return GenerateMetaDataUrl(fs, meta_path, version_hint, options);
	}
	if (fs.FileExists(fs.JoinPath(meta_path, DEFAULT_VERSION_HINT_FILE))) {
		// We're guessing, but a version-hint.text exists so we'll use that
		version_hint = GetTableVersionFromHint(meta_path, fs, DEFAULT_VERSION_HINT_FILE);
		return GenerateMetaDataUrl(fs, meta_path, version_hint, options);
	}
	if (!options.version_explicitly_set && !UnsafeVersionGuessingEnabled(context)) {
		// Make sure we're allowed to guess versions
		throw InvalidConfigurationException(
		    "Failed to read iceberg table. No version was provided and no version-hint could be found, globbing the "
		    "filesystem to locate the latest version is disabled by default as this is considered unsafe and could "
		    "result in reading uncommitted data. To enable this use 'SET %s = true;'",
		    VERSION_GUESSING_CONFIG_VARIABLE);
	}

	// We are allowed to guess to guess from file paths
	return GuessTableVersion(meta_path, fs, options);
}

rest_api_objects::TableMetadata IcebergTableMetadataIO::Parse(const OpenFileInfo &file, FileSystem &fs,
                                                              const string &metadata_compression_codec,
                                                              optional_ptr<Context> remote_cache_context) {
	// Metadata files are immutable, unlike version-hint.text. Reuse cached bytes without reopening for validation.
	// Preserve an explicit per-file validation policy.
	OpenFileInfo metadata_file = file;
	metadata_file.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	if (file.extended_info) {
		*metadata_file.extended_info = *file.extended_info;
	}
	metadata_file.extended_info->options.emplace("validate_external_file_cache", Value::BOOLEAN(false));

	string json_content;
	if (metadata_compression_codec == "gzip" || StringUtil::EndsWith(file.path, "gz.metadata.json")) {
		json_content = IcebergFileUtils::GzFileToString(metadata_file, fs, remote_cache_context);
	} else {
		json_content = IcebergFileUtils::FileToString(metadata_file, fs, remote_cache_context);
	}
	auto doc = JSONDocument::Parse(json_content.c_str(), json_content.size());
	return rest_api_objects::TableMetadata::FromJSON(doc->GetRoot());
}

string IcebergTableMetadataIO::GetDataPath(const IcebergTableMetadata &metadata, FileSystem &fs) {
	auto write_path = metadata.table_properties.find("write.data.path");
	// If write.data.path property is set, use it; otherwise use default location + "/data"
	if (write_path != metadata.table_properties.end()) {
		return metadata.iceberg_version >= 4
		           ? IcebergLocation::ResolveTableRelativeLocation(metadata.location, write_path->second)
		           : write_path->second;
	}
	return fs.JoinPath(metadata.location, "data");
}

string IcebergTableMetadataIO::GetMetadataPath(const IcebergTableMetadata &metadata, FileSystem &fs) {
	// If write.metadata.path property is set, use it; otherwise use default location + "/metadata"
	auto metadata_path = metadata.table_properties.find("write.metadata.path");
	// If write.data.path property is set, use it; otherwise use default location + "/metadata"
	if (metadata_path != metadata.table_properties.end()) {
		return metadata.iceberg_version >= 4
		           ? IcebergLocation::ResolveTableRelativeLocation(metadata.location, metadata_path->second)
		           : metadata_path->second;
	}
	return fs.JoinPath(metadata.location, "metadata");
}

void IcebergTableMetadataIO::WriteMetadata(const IcebergTableMetadata &metadata, ClientContext &context,
                                           const string &path) {
	auto &fs = FileSystem::GetFileSystem(context);

	// Generate JSON using ToJSON()
	auto json_content = metadata.ToJSON();

	// Write to file
	auto file = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE);
	file->Write((void *)json_content.c_str(), json_content.size());
	file->Close();
}

bool IcebergTableMetadataIO::WriteVersionHint(ClientContext &context, const string &path, const string &version_hint) {
	auto &fs = FileSystem::GetFileSystem(context);

	// The hint is the commit point of a new table. Local file systems create it atomically (O_EXCL), so of two
	// writers creating the same table only one succeeds; on others this is a check right before the write.
	if (fs.FileExists(path)) {
		return false;
	}
	auto flags = FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE |
	             FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE | FileFlags::FILE_FLAGS_NULL_IF_EXISTS;
	unique_ptr<FileHandle> file;
	try {
		file = fs.OpenFile(path, flags);
	} catch (std::exception &) {
		// Not every file system returns NULL for an existing file
		if (fs.FileExists(path)) {
			return false;
		}
		throw;
	}
	if (!file) {
		return false;
	}
	file->Write((void *)version_hint.c_str(), version_hint.size());
	file->Close();
	return true;
}

bool IcebergSnapshotScanInfo::HasRootManifest() const {
	return snapshot && snapshot->root_manifest.has_value();
}

} // namespace duckdb
