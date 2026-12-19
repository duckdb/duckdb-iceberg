#include "common/iceberg_utils.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "catalog/rest/iceberg_catalog.hpp"

#include "duckdb.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/gzip_file_system.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/storage/external_file_cache/caching_file_system_wrapper.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckdb/common/operator/add.hpp"

#include "catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "catalog/rest/iceberg_file_credentials.hpp"
#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "maintenance/orphan_scanner.hpp"

namespace duckdb {

bool IcebergUtils::IsIcebergCatalog(Catalog &catalog) {
	return catalog.GetCatalogType() == "iceberg";
}

unique_ptr<Expression> IcebergUtils::ExtractStructField(ClientContext &context, unique_ptr<Expression> column,
                                                        const vector<idx_t> &child_indexes) {
	auto result = std::move(column);
	for (auto child_index : child_indexes) {
		vector<unique_ptr<Expression>> children;
		children.push_back(std::move(result));
		children.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(child_index + 1))));
		ErrorData error;
		FunctionBinder binder(context);
		result = binder.BindScalarFunction(Identifier::DefaultSchema(), Identifier("struct_extract_at"),
		                                   std::move(children), error, false);
		if (!result) {
			error.Throw();
		}
	}
	return result;
}

int64_t IcebergUtils::AddFileSizeChecked(int64_t total, int64_t file_size_in_bytes) {
	if (file_size_in_bytes < 0) {
		throw InvalidConfigurationException("Iceberg content file has negative 'file_size_in_bytes': %lld",
		                                    file_size_in_bytes);
	}
	int64_t updated;
	if (!TryAddOperator::Operation(total, file_size_in_bytes, updated)) {
		throw InvalidConfigurationException("Iceberg content file sizes exceed the supported BIGINT range");
	}
	return updated;
}

timestamp_ms_t IcebergUtils::GetTransactionStartTimeMS(ClientContext &context) {
	auto &meta_transaction = MetaTransaction::Get(context);
	auto transaction_start = meta_transaction.GetCurrentTransactionStartTimestamp();
	return timestamp_ms_t(Timestamp::GetEpochMs(transaction_start));
}

idx_t IcebergUtils::ParseByteSizeOptionallyFormatted(const string &input) {
	idx_t result;
	auto error = StringUtil::TryParseFormattedBytes(input, result);
	if (error.empty()) {
		return result;
	}

	try {
		auto parsed = std::stoll(input);
		return parsed;
	} catch (...) {
		throw InvalidConfigurationException("Invalid format for 'write.target-file-size-bytes' (%s), error: %s", input,
		                                    error);
	}
}

CopyFunctionCatalogEntry &IcebergUtils::GetCopyFunction(ClientContext &context, const Identifier &name) {
	// Logic is partially duplicated from Catalog::AutoLoadExtensionByCatalogEntry(db, CatalogType::COPY_FUNCTION_ENTRY,
	// name), but that do not offer enough control
	auto &db = *context.db;
	string extension_name = ExtensionHelper::FindExtensionInEntries(name, EXTENSION_COPY_FUNCTIONS);
	if (!extension_name.empty() && Settings::Get<AutoloadKnownExtensionsSetting>(context) &&
	    ExtensionHelper::CanAutoloadExtension(db, extension_name)) {
		// This will either succeed or throw
		ExtensionHelper::AutoLoadExtension(db, extension_name);
	}
	D_ASSERT(!name.empty());
	auto &system_catalog = Catalog::GetSystemCatalog(db);

	auto entry = system_catalog.GetEntry<CopyFunctionCatalogEntry>(
	    context, QualifiedName(system_catalog.GetName(), Identifier::DefaultSchema(), name),
	    OnEntryNotFound::RETURN_NULL);
	if (!entry) {
		throw MissingExtensionException(
		    "Could not load the copy function for \"%s\". Try explicitly loading the \"%s\" extension",
		    name.GetIdentifierName(), name.GetIdentifierName());
	}
	return *entry;
}

idx_t IcebergUtils::CountOccurrences(const string &input, const string &to_find) {
	size_t pos = input.find(to_find);
	idx_t count = 0;
	while (pos != string::npos) {
		pos = input.find(to_find, pos + to_find.length()); // move past current match
		count++;
	}
	return count;
}

string IcebergUtils::FileToString(const OpenFileInfo &file, FileSystem &fs,
                                  optional_ptr<Context> remote_cache_context) {
	// This function is used to read table metadata files (e.g., metadata.json).
	//
	// We intentionally avoid calling GetFileSize() to pre-allocate the result buffer because
	// GetFileSize() triggers a HEAD request on object stores (S3, GCS, etc.), adding an extra
	// round trip on the critical path of queries.
	//
	// Table metadata is typically small (a few KB) and there is only one per query, so
	// progressively reallocating the result string has minimal cost compared to the latency
	// of an additional network request.
	//
	// We read directly into the result string's buffer to avoid an intermediate copy,
	// growing the buffer 2x when space runs out (amortized O(1) per byte).
	//
	// Opening a remote file normally costs a HEAD request (httpfs needs the size for range reads) before the
	// first GET. These files are read whole, so ask for a full download instead: httpfs then skips the HEAD and
	// fetches the object with a single GET, serving the reads below from that download. File systems that do not
	// know the hint ignore it. A caller that already knows the size (or asked otherwise) is left alone.
	OpenFileInfo to_open = file;
	to_open.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
	if (file.extended_info) {
		*to_open.extended_info = *file.extended_info;
	}
	auto &open_options = to_open.extended_info->options;
	if (open_options.find("file_size") == open_options.end() &&
	    open_options.find("force_full_download") == open_options.end()) {
		open_options["force_full_download"] = Value::BOOLEAN(true);
	}
	unique_ptr<FileHandle> handle;
	if (remote_cache_context && FileSystem::IsRemoteFile(file.path)) {
		// The generic cached open probes the underlying handle for pipes even on a cache hit.
		// Iceberg metadata objects are regular files. Check access before reading their cached bytes.
		fs.VerifyCanAccessFile(file.path);
		auto cached = make_shared_ptr<CachingFileSystemWrapper>(fs, remote_cache_context->GetDatabase());
		handle = cached->OpenFile(*remote_cache_context, to_open, FileFlags::FILE_FLAGS_READ);
	} else {
		handle = fs.OpenFile(to_open, FileFlags::FILE_FLAGS_READ);
	}
	string result;
	idx_t capacity = 32768;
	idx_t size = 0;
	result.resize(capacity);

	while (true) {
		if (size == capacity) {
			capacity *= 2;
			result.resize(capacity);
		}
		auto bytes_read = handle->Read(&result[size], capacity - size);
		if (bytes_read == 0) {
			break;
		}
		size += bytes_read;
	}
	result.resize(size);
	return result;
}

static string ExtractIcebergScanPath(const string &sql) {
	auto lower_sql = StringUtil::Lower(sql);
	auto start = lower_sql.find("iceberg_scan('");
	if (start == string::npos) {
		throw InvalidInputException("Could not find ICEBERG_SCAN in referenced view");
	}
	start += 14;
	auto end = sql.find("\'", start);
	if (end == string::npos) {
		throw InvalidInputException("Could not find end of the ICEBERG_SCAN in referenced view");
	}
	return sql.substr(start, end - start);
}

//! File names have dots too, so a longer name is only a nested schema path when it starts with an attached catalog
static bool IsNestedCatalogPath(ClientContext &context, const string &input, const vector<Identifier> &components) {
	if (components.size() <= 3 || input.find_first_of("/\\") != string::npos) {
		return false;
	}
	for (auto &component : components) {
		if (component.empty()) {
			return false;
		}
	}
	return Catalog::GetCatalogEntry(context, components[0]) != nullptr;
}

QualifiedName IcebergUtils::ParseTableName(ClientContext &context, const string &input_string) {
	auto components = QualifiedName::ParseComponents(input_string);
	if (components.empty()) {
		throw InvalidInputException("Table name is empty");
	}
	if (components.size() > 3 && !IsNestedCatalogPath(context, input_string, components)) {
		throw InvalidInputException("Too many identifiers in table name %s", input_string);
	}
	vector<Identifier> path;
	for (auto &component : components) {
		if (component.empty()) {
			throw InvalidInputException("Table name %s has an empty component", input_string);
		}
		path.emplace_back(component);
	}
	return QualifiedName::FromPath(std::move(path));
}

optional_ptr<CatalogEntry> IcebergUtils::GetCatalogEntry(ClientContext &context, CatalogType type,
                                                         const string &input_string, OnEntryNotFound if_not_found) {
	//! Resolved as a reference in a query is: 'name' and 'schema.name' through the search path, so after
	//! 'USE catalog.schema' they name entries of that catalog
	EntryLookupInfo lookup_info(type, ParseTableName(context, input_string));
	return Catalog::GetEntry(context, lookup_info, if_not_found);
}

optional_ptr<CatalogEntry> IcebergUtils::GetTableEntry(ClientContext &context, string &input_string) {
	return GetCatalogEntry(context, CatalogType::TABLE_ENTRY, input_string, OnEntryNotFound::THROW_EXCEPTION);
}

optional_ptr<CatalogEntry> IcebergUtils::TryGetCatalogTable(ClientContext &context, const string &input) {
	auto components = QualifiedName::ParseComponents(input);
	if (components.size() == 3) {
		EntryLookupInfo table_info(
		    CatalogType::TABLE_ENTRY,
		    QualifiedName(Identifier(components[0]), Identifier(components[1]), Identifier(components[2])));
		return Catalog::GetEntry(context, table_info, OnEntryNotFound::RETURN_NULL);
	}
	if (IsNestedCatalogPath(context, input, components)) {
		return GetCatalogEntry(context, CatalogType::TABLE_ENTRY, input, OnEntryNotFound::RETURN_NULL);
	}
	//! A shorter string could also be a table location: anything that looks like a path, or is an existing file or
	//! directory, stays a location
	if (components.empty() || components.size() > 3 || input.find_first_of("/\\") != string::npos ||
	    input.find("://") != string::npos) {
		return nullptr;
	}
	for (auto &component : components) {
		if (component.empty()) {
			return nullptr;
		}
	}
	auto &fs = FileSystem::GetFileSystem(context);
	if (fs.FileExists(input) || fs.DirectoryExists(input)) {
		return nullptr;
	}
	try {
		return GetCatalogEntry(context, CatalogType::TABLE_ENTRY, input, OnEntryNotFound::RETURN_NULL);
	} catch (CatalogException &) {
		// e.g. 'a.b' where 'a' is neither a catalog nor a schema
		return nullptr;
	} catch (BinderException &) {
		return nullptr;
	}
}

QualifiedName IcebergUtils::GetQualifiedTableName(CatalogEntry &table_entry) {
	auto &entry = table_entry.Cast<InCatalogEntry>();
	return entry.ParentSchema().GetQualifiedName(entry.name);
}

optional_ptr<SchemaCatalogEntry> IcebergUtils::GetSchemaEntry(ClientContext &context, string &input_string) {
	auto qualified_name = QualifiedName::ParseComponents(input_string);
	auto default_db = DatabaseManager::GetDefaultDatabase(context);

	switch (qualified_name.size()) {
	case 1: {
		// input: schema
		// we assume the catalog from context
		auto &catalog = Catalog::GetCatalog(context, Identifier(default_db));
		return catalog.GetSchema(context, Identifier(qualified_name[0]), OnEntryNotFound::THROW_EXCEPTION);
	}
	default: {
		// input: catalog.schema (schema may contain dots for nested namespaces)
		auto catalog_name = qualified_name[0];
		vector<string> schema_parts(qualified_name.begin() + 1, qualified_name.end());
		auto schema_name = StringUtil::Join(schema_parts, IcebergSchemaEntry::NAMESPACE_DELIMITER);
		auto lookup_info = EntryLookupInfo(CatalogType::SCHEMA_ENTRY,
		                                   QualifiedName(catalog_name, Identifier(), Identifier(schema_name)));
		auto retriever = CatalogEntryRetriever(context);
		return retriever.GetSchema(lookup_info, OnEntryNotFound::THROW_EXCEPTION);
	}
	}
}

string IcebergUtils::GetStorageLocation(ClientContext &context, const string &input) {
	auto qualified_name = QualifiedName::ParseComponents(input);
	string storage_location = input;

	do {
		if (qualified_name.size() != 3 && !IsNestedCatalogPath(context, input, qualified_name)) {
			break;
		}
		//! Fully qualified table reference, let's do a lookup
		auto catalog_entry = TryGetCatalogTable(context, input);
		if (!catalog_entry) {
			break;
		}
		if (catalog_entry->type == CatalogType::VIEW_ENTRY) {
			//! This is a view, which we will assume is wrapping an ICEBERG_SCAN(...) query
			auto &view_entry = catalog_entry->Cast<ViewCatalogEntry>();
			auto &sql = view_entry.sql;
			storage_location = ExtractIcebergScanPath(sql);
			break;
		}
		if (catalog_entry->type == CatalogType::TABLE_ENTRY) {
			//! This is a IRCTableEntry, set up the scan from this
			auto &table = catalog_entry->Cast<TableCatalogEntry>();
			if (table.catalog.GetCatalogType() != "iceberg") {
				throw InvalidInputException("Table %s is not an Iceberg table", input);
			}
			auto &table_entry = catalog_entry->Cast<IcebergTableSchemaVersion>();
			storage_location = table_entry.table_info.GetMetadata().GetLocation();
			// Prepare Iceberg Scan from entry will create the secret needed to access the table
			table_entry.PrepareIcebergScanFromEntry(context);
			break;
		}
	} while (false);
	return storage_location;
}

IcebergResolvedMetadata IcebergUtils::ResolveTableMetadata(ClientContext &context, const string &input,
                                                           const IcebergOptions &options) {
	{
		auto catalog_entry = TryGetCatalogTable(context, input);
		if (catalog_entry && catalog_entry->type == CatalogType::TABLE_ENTRY) {
			auto &table = catalog_entry->Cast<TableCatalogEntry>();
			if (table.catalog.GetCatalogType() != "iceberg") {
				throw InvalidInputException("Table %s is not an Iceberg table", input);
			}

			auto &iceberg_table = catalog_entry->Cast<IcebergTableSchemaVersion>();
			iceberg_table.PrepareIcebergScanFromEntry(context);
			auto &metadata = iceberg_table.table_info.GetMetadata();
			return IcebergResolvedMetadata(
			    metadata.GetLocation(), iceberg_table.table_info.GetMetadataOwner(),
			    IcebergFileSecret(IcebergFileCredentialsCallback::Get(context, iceberg_table.table_info),
			                      std::to_string(iceberg_table.table_info.catalog.GetOid())));
		}
	}

	auto table_location = GetStorageLocation(context, input);
	auto &fs = FileSystem::GetFileSystem(context);
	auto metadata_path = IcebergTableMetadata::GetMetaDataPath(context, table_location, fs, options);
	auto table_metadata =
	    IcebergTableMetadata::Parse(metadata_path, fs, options.metadata_compression_codec, context.GetContext());
	if (table_location == metadata_path) {
		table_location = table_metadata.location.value_or("");
		if (options.allow_moved_paths || (table_metadata.format_version >= 4 && !table_metadata.location)) {
			auto parent = Path::FromString(metadata_path).Parent();
			if (fs.ExtractName(parent.ToString()) == "metadata") {
				table_location = parent.Parent().ToString();
			}
		}
	}
	auto metadata = make_shared_ptr<const IcebergTableMetadata>(
	    IcebergTableMetadata::FromTableMetadata(table_metadata, table_location));
	return IcebergResolvedMetadata(std::move(table_location), std::move(metadata));
}

string IcebergResolvedMetadata::ResolveStatisticsPath(const string &path, const IcebergOptions &options,
                                                      FileSystem &fs) const {
	if (!FileSystem::IsRemoteFile(path) && !StringUtil::StartsWith(path, "/") && !fs.IsPathAbsolute(path)) {
		return fs.JoinPath(table_location, path);
	}
	return options.allow_moved_paths ? IcebergUtils::GetFullPath(table_location, path, fs) : path;
}

// Function to decompress a gz file content string
string IcebergUtils::GzFileToString(const OpenFileInfo &file, FileSystem &fs,
                                    optional_ptr<Context> remote_cache_context) {
	// Initialize zlib variables
	string gzipped_string = FileToString(file, fs, remote_cache_context);
	return GZipFileSystem::UncompressGZIPString(gzipped_string);
}

string IcebergUtils::GetFullPath(const string &iceberg_path, const string &relative_file_path, FileSystem &fs) {
	auto lpath = StringUtil::Lower(relative_file_path);
	auto found = lpath.rfind("/metadata/");
	if (found != string::npos) {
		return fs.JoinPath(iceberg_path, relative_file_path.substr(found + 1));
	}

	if (StringUtil::StartsWith(lpath, "data")) {
		found = 0;
	} else {
		found = lpath.rfind("/data/") + 1;
	}

	if (found != string::npos) {
		return fs.JoinPath(iceberg_path, relative_file_path.substr(found));
	}

	throw InvalidConfigurationException("Could not create full path from Iceberg Path (%s) and the relative path (%s)",
	                                    iceberg_path, relative_file_path);
}

string IcebergUtils::ResolveTableRelativeLocation(const string &table_location, const string &location) {
	if (location.empty()) {
		throw InvalidConfigurationException("Empty file location in Iceberg V4 metadata");
	}
	if (StringUtil::CharacterIsAlpha(location.front())) {
		auto end = location.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+-.");
		if (end != string::npos && location[end] == ':') {
			return location;
		}
	}
	// Iceberg does not support '..' in relative paths.
	if (HasParentDirectoryReference(location)) {
		throw InvalidConfigurationException("Iceberg V4 relative location '%s' contains a '..' path component",
		                                    location);
	}
	// Iceberg specifies a literal URI separator, including when either side already contains one.
	return table_location + "/" + location;
}

string IcebergUtils::RelativizeLocation(const string &table_location, const string &path) {
	auto prefix = DeletePathKey(table_location) + "/";
	auto qualified = DeletePathKey(path);
	return StringUtil::StartsWith(qualified, prefix) ? qualified.substr(prefix.size()) : qualified;
}

string IcebergUtils::DeletePathKey(string path, bool qualify) {
	if (!qualify || path.empty()) {
		return path;
	}
#ifdef _WIN32
	if (path.size() >= 3 && StringUtil::CharacterIsAlpha(path[0]) && path[1] == ':' &&
	    (path[2] == '\\' || (path[2] == '/' && path.compare(1, 3, "://") != 0))) {
		std::replace(path.begin(), path.end(), '\\', '/');
		return "file:///" + path;
	}
	if (StringUtil::StartsWith(path, "\\\\")) {
		std::replace(path.begin(), path.end(), '\\', '/');
		return "file:" + path;
	}
#endif
	// DuckDB opens a bare absolute path on its local filesystem. Keep every byte of the path, including
	// repeated separators in a V4 object key. Explicit URIs already identify their scheme and authority.
	if (path.front() == '/') {
		return "file://" + path;
	}
	return path;
}

} // namespace duckdb
