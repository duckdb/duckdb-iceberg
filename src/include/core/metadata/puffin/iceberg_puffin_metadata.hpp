#pragma once

#include "duckdb/common/optional.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/common/unordered_map.hpp"

#include <variant>

namespace duckdb {

struct IcebergPuffinBlobMetadata {
public:
	string type;
	vector<int32_t> fields;
	int64_t snapshot_id = 0;
	int64_t sequence_number = 0;
	int64_t offset = 0;
	int64_t length = 0;
	optional<string> compression_codec;
	optional<unordered_map<string, string>> properties;
};

struct IcebergPuffinFileMetadata {
public:
	vector<IcebergPuffinBlobMetadata> blobs;
	optional<unordered_map<string, string>> properties;
};

struct IcebergPuffinFileFooter {
public:
	IcebergPuffinFileMetadata file_metadata;
	idx_t footer_payload_size = 0;
	idx_t footer_size = 0;
};

} // namespace duckdb
