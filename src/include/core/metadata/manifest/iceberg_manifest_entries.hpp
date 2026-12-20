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
	//! Value copies share their underlying string/variant payload. Preserve that charge across detach.
	void ReserveValues(idx_t bytes);
	void Append(IcebergManifestEntries &source);
	IcebergManifestEntries Copy() const;

	optional<IcebergMetadataReservation> reservation;
	vector<IcebergManifestEntry> entries;

private:
	vector<shared_ptr<IcebergMetadataReservation>> values;
};

} // namespace duckdb
