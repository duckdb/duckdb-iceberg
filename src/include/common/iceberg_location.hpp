#pragma once

#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/string.hpp"

namespace duckdb {

struct IcebergLocation {
	static bool IsLocalPath(const string &path);
	static idx_t PathStart(const string &path);
	static bool HasParentDirectoryReference(const string &path);
	//! V4 locations with a URI scheme are absolute. Other locations are joined to the table base with '/'.
	//! A relative location with a '..' path component is rejected.
	static string ResolveTableRelativeLocation(const string &table_location, const string &location);
	//! Persist paths under the table base as relative references in V4 snapshots.
	static string RelativizeLocation(const string &table_location, const string &path);
	//! Identity of an already resolved data path. In a V4 tree a legacy absolute local path acquires its file scheme.
	static string DeletePathKey(string path, bool qualify = true);
};

} // namespace duckdb
