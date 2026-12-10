#pragma once

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/serializer/buffered_file_writer.hpp"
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

public:
	//! The metadata of a deletion-vector-v1 blob for one data file.
	static IcebergPuffinBlobMetadata DeletionVector(const string &referenced_data_file, idx_t cardinality);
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

using IcebergPuffinFileFooterResult = std::variant<IcebergPuffinFileFooter, string>;

//! Tracks the exact size of an uncompressed Puffin file, including its JSON footer.
class IcebergPuffinFileLayout {
public:
	IcebergPuffinFileLayout();
	//! Account for a blob and return the resulting file size.
	idx_t AddBlob(idx_t size, IcebergPuffinBlobMetadata metadata);
	//! Split blobs, in order, into Puffin files of at most 'target_file_size' bytes. Returns the index of the first
	//! blob of each file. A blob larger than the target gets a file of its own: it is never split.
	static vector<idx_t> FileStarts(const vector<idx_t> &blob_sizes, const vector<IcebergPuffinBlobMetadata> &metadata,
	                                idx_t target_file_size);

private:
	idx_t data_size;
	idx_t footer_size;
	idx_t blob_count = 0;
};

//! Streams blobs to one Puffin file and records their individual byte ranges in its footer.
class IcebergPuffinWriter {
public:
	//! The QueryContext attributes the written bytes to the query's I/O metrics ("Data Written").
	IcebergPuffinWriter(FileSystem &fs, const string &path, QueryContext context = QueryContext());
	idx_t WriteBlob(const vector<data_t> &blob, IcebergPuffinBlobMetadata metadata);
	//! Write the footer, close the file, and return the shared file size.
	idx_t Finish();
	const string &GetPath() const {
		return writer.path;
	}

private:
	BufferedFileWriter writer;
	vector<IcebergPuffinBlobMetadata> blobs;
};

class IcebergPuffinReader {
public:
	static IcebergPuffinFileFooterResult ReadFooter(FileSystem &fs, FileHandle &handle, const string &path,
	                                                optional<int64_t> expected_file_size = optional<int64_t>(),
	                                                optional<int64_t> expected_footer_size = optional<int64_t>());
	static IcebergPuffinFileFooterResult ReadFooter(FileSystem &fs, const string &path,
	                                                optional<int64_t> expected_file_size = optional<int64_t>(),
	                                                optional<int64_t> expected_footer_size = optional<int64_t>());
};

} // namespace duckdb
