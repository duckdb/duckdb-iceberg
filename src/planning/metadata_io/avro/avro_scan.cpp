#include "iceberg_options.hpp"
#include "storage/metadata/iceberg_snapshot_selection.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "planning/metadata_io/avro/avro_scan.hpp"

#include "storage/metadata/avro/avro_file_scan.hpp"

namespace duckdb {

AvroScan::AvroScan(ClientContext &context, shared_ptr<IcebergManifestFileScanInfo> info,
                   optional_ptr<ManifestEntryReadState> read_state)
    : context(context), scan_info(std::move(info)), read_state(read_state),
      cache(context, *scan_info, read_state != nullptr) {
	FindCachedManifests();
	if (!scan_info->manifest_indexes.empty()) {
		files = make_uniq<AvroFileScan>(context, "placeholder", scan_info);
	}
}

AvroScan::~AvroScan() = default;

void AvroScan::FindCachedManifests() {
	auto &info = *scan_info;
	vector<idx_t> to_read;
	for (auto index : info.manifest_indexes) {
		auto &manifest = info.manifest_files[index];
		if (cache.TryGet(index)) {
			if (read_state) {
				read_state->PushBatch({index, 0, manifest.GetManifestEntries().size()});
			}
			continue;
		}
		if (read_state) {
			manifest.GetOrCreateManifestEntries().reserve(*manifest.GetFile().DeclaredEntryCount());
		}
		to_read.push_back(index);
	}
	// Retain the original merged decoding types even when only some manifests missed.
	info.manifest_indexes = std::move(to_read);
}

void AvroScan::Complete() {
	if (completed) {
		return;
	}
	context.InterruptCheck();
	if (cache.HasMisses() && (!readers_started.load() || readers_started.load() != readers_finished.load())) {
		throw InternalException("Cannot cache an incomplete manifest scan");
	}
	cache.Publish();
	completed = true;
}

unique_ptr<AvroScan> AvroScan::ScanManifest(const IcebergSnapshotScanInfo &snapshot_info,
                                            vector<IcebergManifestListEntry> &manifest_files,
                                            const IcebergOptions &options, FileSystem &fs, const string &iceberg_path,
                                            const IcebergTableMetadata &metadata, ClientContext &context,
                                            optional_ptr<ManifestEntryReadState> read_state,
                                            vector<idx_t> manifest_indexes, IcebergFileSecret file_secret) {
	D_ASSERT(!manifest_files.empty());
	auto avro_scan_info = make_shared_ptr<IcebergManifestFileScanInfo>(
	    context, metadata, snapshot_info, manifest_files, options, fs, iceberg_path, std::move(manifest_indexes));
	avro_scan_info->file_secret = std::move(file_secret);
	return make_uniq<AvroScan>(context, std::move(avro_scan_info), read_state);
}

void AvroScan::PublishEntries(idx_t manifest_index, vector<IcebergManifestEntry> &entries) {
	auto &manifest_file = scan_info->manifest_files[manifest_index];
	lock_guard<mutex> manifest_guard(scan_info->GetManifestLock(manifest_index));
	auto &manifest_entries = manifest_file.GetOrCreateManifestEntries();
	idx_t start_index = manifest_entries.size();
	if (read_state) {
		//! Streaming consumers retain references into this vector. AvroScan reserved the declared count
		//! for this cache miss before publishing any entries.
		if (entries.size() > manifest_entries.capacity() - manifest_entries.size()) {
			manifest_file.GetFile().ValidateRootEntryCount(start_index + entries.size());
			throw InvalidConfigurationException("Manifest '%s' contains more entries than its manifest-list counts",
			                                    manifest_file.GetFile().manifest_path);
		}
	}
	for (auto &entry : entries) {
		manifest_entries.push_back(std::move(entry));
	}
	if (read_state) {
		read_state->PushBatch({manifest_index, start_index, manifest_entries.size()});
	}
}

void AvroScan::AddEntries(idx_t batch_index, idx_t manifest_index, vector<IcebergManifestEntry> entries) {
	lock_guard<mutex> guard(batch_lock);
	if (batch_index < next_batch_index) {
		throw InternalException("Manifest block %llu was already added", batch_index);
	}
	if (batch_index == next_batch_index) {
		PublishEntries(manifest_index, entries);
		return;
	}
	auto &pending = pending_batches[batch_index];
	pending.manifest_index = manifest_index;
	for (auto &entry : entries) {
		pending.entries.push_back(std::move(entry));
	}
}

void AvroScan::FinishBatch(idx_t batch_index) {
	lock_guard<mutex> guard(batch_lock);
	if (batch_index < next_batch_index) {
		//! Already added by FlushBatches
		return;
	}
	finished_batches.insert(batch_index);
	while (true) {
		auto pending = pending_batches.find(next_batch_index);
		if (pending != pending_batches.end()) {
			PublishEntries(pending->second.manifest_index, pending->second.entries);
			pending_batches.erase(pending);
		}
		auto finished = finished_batches.find(next_batch_index);
		if (finished == finished_batches.end()) {
			break;
		}
		finished_batches.erase(finished);
		next_batch_index++;
	}
}

void AvroScan::FlushBatches() {
	lock_guard<mutex> guard(batch_lock);
	//! A block without entries never finishes, so the blocks after it are still pending
	for (auto &pending : pending_batches) {
		PublishEntries(pending.second.manifest_index, pending.second.entries);
		next_batch_index = pending.first + 1;
	}
	pending_batches.clear();
	finished_batches.clear();
}

} // namespace duckdb
