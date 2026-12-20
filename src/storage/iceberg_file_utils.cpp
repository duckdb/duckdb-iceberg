#include "storage/iceberg_file_utils.hpp"
#include "duckdb/common/gzip_file_system.hpp"
#include "duckdb/storage/external_file_cache/caching_file_system_wrapper.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/common/types/value.hpp"

namespace duckdb {

string IcebergFileUtils::FileToString(const OpenFileInfo &file, FileSystem &fs,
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

string IcebergFileUtils::GzFileToString(const OpenFileInfo &file, FileSystem &fs,
                                        optional_ptr<Context> remote_cache_context) {
	// Initialize zlib variables
	string gzipped_string = FileToString(file, fs, remote_cache_context);
	return GZipFileSystem::UncompressGZIPString(gzipped_string);
}

string IcebergFileUtils::GetFullPath(const string &iceberg_path, const string &relative_file_path, FileSystem &fs) {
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

} // namespace duckdb
