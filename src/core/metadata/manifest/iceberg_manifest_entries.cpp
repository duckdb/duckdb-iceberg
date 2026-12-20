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

void IcebergManifestEntries::ReserveAdditional(idx_t count) {
	auto required = entries.size() + count;
	if (required > entries.capacity()) {
		Reserve(MaxValue<idx_t>(required, entries.capacity() * 2));
	}
}

void IcebergManifestEntries::AppendWritten(IcebergManifestEntry entry, IcebergMetadataReservation budget) {
	idx_t value_bytes = 0;
	auto nested_bytes = FileMemory(entry.data_file, value_bytes);
	budget.Resize(value_bytes + nested_bytes);
	if (value_bytes) {
		values.push_back(make_shared_ptr<IcebergMetadataReservation>(budget.Split(value_bytes)));
	}
	reservation->Merge(std::move(budget));
	entries.push_back(std::move(entry));
}

void IcebergManifestEntries::Append(IcebergManifestEntries &source) {
	ReserveAdditional(source.entries.size());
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

IcebergManifestEntries IcebergManifestEntries::CopyForRewrite(ClientContext &context,
                                                              const vector<IcebergManifestEntry> &source) {
	IcebergManifestEntries result(context);
	result.Reserve(source.size());
	idx_t nested_bytes = 0, value_bytes = 0;
	for (auto &entry : source) {
		nested_bytes += FileMemory(entry.data_file, value_bytes);
	}
	result.reservation->Grow(nested_bytes);
	result.ReserveValues(value_bytes);
	result.entries.assign(source.begin(), source.end());
	return result;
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
