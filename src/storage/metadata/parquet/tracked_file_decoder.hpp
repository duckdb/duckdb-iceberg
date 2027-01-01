#pragma once

#include "core/metadata/manifest/iceberg_root_manifest.hpp"
#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/common/types/data_chunk.hpp"

namespace duckdb {

//! The Parquet field IDs in one struct, indexed once per manifest. List elements also carry field IDs.
struct TrackedFileSchema {
	TrackedFileSchema() = default;
	explicit TrackedFileSchema(const vector<MultiFileColumnDefinition> &columns);
	void Add(const MultiFileColumnDefinition &column);

	unordered_map<int32_t, idx_t> indexes;
	vector<TrackedFileSchema> children;
};

class TrackedFileDecoder {
public:
	explicit TrackedFileDecoder(const vector<MultiFileColumnDefinition> &columns);
	//! Known top-level fields, in scan output order.
	vector<column_t> column_ids;
	void Decode(DataChunk &chunk, idx_t first_position, vector<IcebergTrackedFile> &root,
	            IcebergMetadataReservation &bitmap_memory) const;
	void Decode(DataChunk &chunk, idx_t first_position, vector<IcebergTrackedDataFile> &leaf,
	            IcebergMetadataReservation &bitmap_memory) const;

private:
	TrackedFileSchema schema;
};

} // namespace duckdb
