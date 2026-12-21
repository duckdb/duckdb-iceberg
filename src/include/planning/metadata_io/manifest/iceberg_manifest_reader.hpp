#pragma once

#include "duckdb/parallel/task_executor.hpp"
#include "planning/metadata_io/base_manifest_reader.hpp"

#include <functional>

namespace duckdb {

class ClientContext;

namespace manifest_file {

class ManifestReader : public BaseManifestReader {
public:
	ManifestReader(const AvroScan &scan);
	~ManifestReader() override;

public:
	void Read();
	//! Drain all remaining manifests in `scan` (concurrently when multiple threads and manifests remain) and publish.
	static void ReadAll(ClientContext &context, AvroScan &scan);
	static void ReadPaths(vector<IcebergManifestListEntry> &manifest_files, const IcebergTableMetadata &metadata,
	                      ClientContext &context, const IcebergFileSecret &file_secret,
	                      const std::function<void(const string &)> &visit_path);

private:
	void ReadChunk(const IcebergManifestFileScanInfo &scan_info, const IcebergManifestMetadata &manifest,
	               vector<IcebergManifestEntry> &result);
	optional_idx current_batch;
};

class ManifestReadTask : public BaseExecutorTask {
public:
	ManifestReadTask(TaskExecutor &executor, ClientContext &context, const AvroScan &scan);

	//! Read one manifest chunk per step. The wrapper loops this while draining and yields between steps.
	TaskExecutionResult ExecuteTaskStep() override;
	string TaskType() const override;

private:
	ClientContext &context;
	ManifestReader reader;
};

} // namespace manifest_file

} // namespace duckdb
