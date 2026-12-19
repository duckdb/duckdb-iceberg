#pragma once

#include "duckdb/common/types.hpp"
#include "core/metadata/puffin/iceberg_puffin_metadata.hpp"
#include <variant>
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/serializer/buffered_file_writer.hpp"

namespace duckdb {

using IcebergPuffinFileFooterResult = std::variant<IcebergPuffinFileFooter, string>;

//! Tracks the exact size of an uncompressed Puffin file, including its JSON footer.
class IcebergPuffinFileLayout {
public:
	IcebergPuffinFileLayout();
	//! Account for a blob and return the resulting file size.
	idx_t AddBlob(idx_t size, IcebergPuffinBlobMetadata metadata);

private:
	idx_t data_size;
	idx_t footer_size;
	idx_t blob_count = 0;
};

//! Streams blobs to one Puffin file and records their individual byte ranges in its footer.
class IcebergPuffinWriter {
public:
	//! The context attributes the written bytes to the query's I/O metrics ("Data Written").
	IcebergPuffinWriter(FileSystem &fs, const string &path, Context &context);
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
