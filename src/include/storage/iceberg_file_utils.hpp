#pragma once

#include "duckdb/common/file_system.hpp"

namespace duckdb {

struct IcebergFileUtils {
	//! Downloads a file fully into a string
	static string FileToString(const OpenFileInfo &file, FileSystem &fs,
	                           optional_ptr<Context> remote_cache_context = nullptr);
	//! Downloads a gz file fully into a string
	static string GzFileToString(const OpenFileInfo &file, FileSystem &fs,
	                             optional_ptr<Context> remote_cache_context = nullptr);
	//! Somewhat hacky function that allows relative paths in iceberg tables to be resolved,
	//! used for the allow_moved_paths debug option which allows us to test with iceberg tables that
	//! were moved without their paths updated
	static string GetFullPath(const string &iceberg_path, const string &relative_file_path, FileSystem &fs);
};

} // namespace duckdb
