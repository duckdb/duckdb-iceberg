#include "core/metadata/manifest/iceberg_manifest_entries.hpp"

namespace duckdb {

void IcebergManifestEntries::Reserve(idx_t capacity) {
	const auto old_capacity = entries.capacity();
	if (capacity <= old_capacity) {
		return;
	}
	if (capacity > NumericLimits<int64_t>::Maximum() / sizeof(IcebergManifestEntry)) {
		throw OutOfMemoryException("Iceberg manifest entries exceed the maximum allocation size");
	}
	if (reservation) {
		auto slots = reservation->EmptyLike();
		slots.Grow(capacity * sizeof(IcebergManifestEntry));
		entries.reserve(capacity);
		reservation->Resize(reservation->GetSize() - old_capacity * sizeof(IcebergManifestEntry));
		reservation->Merge(std::move(slots));
	} else {
		entries.reserve(capacity);
	}
}

void IcebergManifestEntries::ReserveValues(idx_t bytes) {
	if (bytes) {
		auto charge = make_shared_ptr<IcebergMetadataReservation>(reservation->EmptyLike());
		charge->Grow(bytes);
		values.push_back(std::move(charge));
	}
}

void IcebergManifestEntries::Append(IcebergManifestEntries &source) {
	auto required = entries.size() + source.entries.size();
	if (required > entries.capacity()) {
		Reserve(MaxValue<idx_t>(required, entries.capacity() * 2));
	}
	for (auto &charge : source.values) {
		values.push_back(std::move(charge));
	}
	source.values.clear();
	for (auto &entry : source.entries) {
		entries.push_back(std::move(entry));
	}
	if (source.reservation) {
		D_ASSERT(reservation);
		// Release the source slots, retaining the charge for the moved paths, metrics and partitions.
		const auto old_slots = source.entries.capacity() * sizeof(IcebergManifestEntry);
		vector<IcebergManifestEntry>().swap(source.entries);
		source.reservation->Resize(source.reservation->GetSize() - old_slots);
		reservation->Merge(std::move(*source.reservation));
	}
}

IcebergManifestEntries IcebergManifestEntries::Copy() const {
	if (!reservation) {
		return IcebergManifestEntries(entries);
	}
	IcebergManifestEntries copy(reservation->EmptyLike());
	copy.Reserve(entries.size());
	copy.reservation->Grow(reservation->GetSize() - entries.capacity() * sizeof(IcebergManifestEntry));
	copy.values = values;
	copy.entries.assign(entries.begin(), entries.end());
	return copy;
}

} // namespace duckdb
