#include "planning/metadata_io/manifest/iceberg_manifest_reader.hpp"

#include "core/metadata/manifest/avro/avro_file_scan.hpp"
#include "core/metadata/manifest/avro/iceberg_avro_manifest_reader.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "planning/metadata_io/avro/avro_scan.hpp"

namespace duckdb {
namespace manifest_file {

ManifestReader::ManifestReader(AvroScan &scan) : scan(scan) {
	scan.readers_started++;
}

ManifestReader::~ManifestReader() = default;

void ManifestReader::Read() {
	if (finished) {
		return;
	}
	if (!reader && scan.files) {
		reader = make_uniq<AvroFileReader>(*scan.files);
	}
	auto chunk = reader ? reader->Read() : nullptr;
	if (!chunk) {
		finished = true;
		scan.readers_finished++;
		if (current_batch.IsValid()) {
			scan.FinishBatch(current_batch.GetIndex());
		}
		if (scan.readers_finished.load() == scan.readers_started.load()) {
			scan.FlushBatches();
		}
		return;
	}

	const auto &job = reader->GetJob();
	auto &info = *scan.scan_info;
	auto manifest_file_idx = info.GetManifestIndex(job.reader->file_list_idx.GetIndex());
	if (current_batch.IsValid() && current_batch.GetIndex() != job.batch_index) {
		scan.FinishBatch(current_batch.GetIndex());
	}
	current_batch = job.batch_index;

	//! InitializeReader publishes the header under the per-manifest lock before returning chunks.
	const auto &manifest = info.manifest_files[manifest_file_idx];
	D_ASSERT(manifest.manifest_metadata);
	vector<IcebergManifestEntry> entries;
	DecodeEntries(*chunk, scan.context, info, *manifest.manifest_metadata, entries);
	info.manifest_entries_converted += entries.size();
	scan.AddEntries(job.batch_index, manifest_file_idx, std::move(entries));
}

} // namespace manifest_file
} // namespace duckdb
