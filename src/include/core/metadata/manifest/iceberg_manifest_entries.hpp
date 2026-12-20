#pragma once

#include "common/iceberg_metadata_reservation.hpp"
#include "core/metadata/manifest/iceberg_manifest.hpp"

namespace duckdb {

//! Entry slots and nested allocations travel together, from a decoded chunk to its last reader.
class IcebergManifestEntries {
public:
	explicit IcebergManifestEntries(ClientContext &context) : reservation(context) {
	}
	explicit IcebergManifestEntries(vector<IcebergManifestEntry> entries) : entries(std::move(entries)) {
	}
	explicit IcebergManifestEntries(IcebergMetadataReservation reservation) : reservation(std::move(reservation)) {
	}
	IcebergManifestEntries(IcebergManifestEntries &&) = default;

	//! Reserve slots before publishing addresses; include the old allocation until reserve returns.
	void Reserve(idx_t capacity);
	void ReserveAdditional(idx_t count);
	//! Partition a writer's pre-admitted conversion budget between retained containers and shared Values.
	void AppendWritten(IcebergManifestEntry entry, IcebergMetadataReservation budget);
	static idx_t FileMemory(const IcebergDataFile &file, idx_t &value_bytes);
	//! Value copies share their underlying string/variant payload. Preserve that charge across detach.
	void ReserveValues(idx_t bytes);
	void Append(IcebergManifestEntries &source);
	IcebergManifestEntries Copy() const;
	//! Admit a private rewrite when its source was produced by an unaccounted reader.
	static IcebergManifestEntries CopyForRewrite(ClientContext &context, const vector<IcebergManifestEntry> &source);

	optional<IcebergMetadataReservation> reservation;
	vector<IcebergManifestEntry> entries;

private:
	vector<shared_ptr<IcebergMetadataReservation>> values;
};

} // namespace duckdb
