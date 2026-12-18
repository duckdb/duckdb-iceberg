#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/execution/physical_operator_states.hpp"

#include "core/metadata/manifest/iceberg_manifest.hpp"

namespace duckdb {

//! Completed data files returned by a Parquet COPY, with any paths the caller registered for cleanup.
class IcebergCopyResultState : public GlobalSinkState {
public:
	explicit IcebergCopyResultState(ClientContext &context, bool cleanup_enabled = false);
	~IcebergCopyResultState() override;

	void AddFiles(DataChunk &chunk, const string &table_name, const IcebergTableMetadata &table_metadata);
	vector<IcebergManifestEntry> TakeEntries();
	idx_t RowCount() const {
		return row_count.load();
	}

	//! Register output paths before decoding statistics that can fail.
	void RecordProducedPaths(DataChunk &chunk);
	//! The transaction takes ownership of these files once the caller stages them.
	void MarkStaged() {
		staged = true;
	}

private:
	ClientContext &context;
	mutex lock;
	vector<IcebergManifestEntry> written_files;
	atomic<idx_t> row_count {0};
	vector<string> produced_paths;
	//! Captured while the destination table is alive.
	const bool cleanup_enabled;
	bool staged = false;
};

} // namespace duckdb
