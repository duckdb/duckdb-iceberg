#pragma once

#include "common/iceberg_metadata_reservation.hpp"
#include "duckdb/common/stl_allocator.hpp"
#include "duckdb/common/string_map_set.hpp"
#include "core/metadata/manifest/iceberg_manifest.hpp"

namespace duckdb {

//! Immutable, snapshot-independent content of one completed delete manifest.
//! Entry indexes refer only to entries owned here. Inheritance, view predicates,
//! provider associations and transaction invalidations belong to the scan.
class IcebergDeleteCandidateIndex {
	struct Probe;

public:
	IcebergDeleteCandidateIndex(ClientContext &context, vector<IcebergManifestEntry> entries,
	                            const IcebergPartitionSpec &spec);
	IcebergDeleteCandidateIndex(ClientContext &context, shared_ptr<const vector<IcebergManifestEntry>> entries,
	                            const IcebergPartitionSpec &spec);
	~IcebergDeleteCandidateIndex();

	using EntryIndexes = vector<idx_t, true, stl_allocator<idx_t>>;

	//! Reuses the last table's probe within a scan. Each active reader owns its scratch.
	class Reader {
	public:
		Reader();
		~Reader();
		bool HasProbe() const {
			return bool(probe);
		}
		void Swap(Reader &other) {
			index.swap(other.index);
			probe.swap(other.probe);
		}
		vector<reference<const EntryIndexes>> Lookup(const shared_ptr<const IcebergDeleteCandidateIndex> &index,
		                                             const string &original_data_path, int32_t data_spec_id,
		                                             const partition_value_map_t &partition_values);

	private:
		shared_ptr<const IcebergDeleteCandidateIndex> index;
		unique_ptr<Probe> probe;
	};

	//! At most three borrowed buckets: original referenced path, partition and fallback.
	//! Keep the index alive while using these references.
	vector<reference<const EntryIndexes>> Lookup(const string &original_data_path, int32_t data_spec_id,
	                                             const partition_value_map_t &partition_values) const;
	const vector<IcebergManifestEntry> &Entries() const {
		return *entries;
	}

private:
	vector<reference<const EntryIndexes>> Lookup(const string &original_data_path, int32_t data_spec_id,
	                                             const partition_value_map_t &partition_values,
	                                             unique_ptr<Probe> &probe) const;
	struct PartitionIndex;
	using PartitionKey = vector<Value, true, stl_allocator<Value>>;
	bool TryPartitionKey(const partition_value_map_t &values, PartitionKey &key) const;

	shared_ptr<const vector<IcebergManifestEntry>> entries;
	int32_t spec_id;
	Allocator &allocator;
	IcebergMetadataReservation native_memory;
	vector<uint64_t, true, stl_allocator<uint64_t>> partition_fields;
	vector<LogicalType> partition_types;
	//! Keys borrow path bytes from the immutable entries held above.
	unordered_map<string_t, EntryIndexes, StringHash, StringEquality, stl_allocator<pair<const string_t, EntryIndexes>>>
	    by_referenced_path;
	//! Frozen DuckDB groups own typed keys and stable rows for the per-group entry lists.
	//! Its buffer-managed storage must be released before the database is destroyed.
	unique_ptr<PartitionIndex> by_partition;
	//! Also used for an unrepresentable lookup key. Never omit a potential match.
	EntryIndexes unreferenced;
	EntryIndexes fallback;
};

//! The manifest-list index is scan-local; the owned index above is reusable.
struct IcebergDeleteManifestHandle {
	idx_t manifest_idx;
	shared_ptr<const IcebergDeleteCandidateIndex> index;
};

} // namespace duckdb
