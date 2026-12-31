#include "planning/deletes/iceberg_delete_candidate_index.hpp"

#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/types/row/tuple_data_iterator.hpp"
#include "duckdb/execution/aggregate_hashtable.hpp"
#include "planning/pruning/iceberg_file_pruner.hpp"

namespace duckdb {

struct IcebergDeleteCandidateIndex::Probe {
	Probe(IcebergMetadataReservation charge, Allocator &allocator, const vector<LogicalType> &types)
	    : memory(std::move(charge)) {
		groups.Initialize(allocator, types, 1);
	}

	IcebergMetadataReservation memory;
	AggregateHTLookupState state;
	DataChunk groups;
};

struct IcebergDeleteCandidateIndex::PartitionIndex {
	PartitionIndex(ClientContext &context, const vector<LogicalType> &types, idx_t entry_count)
	    : table(context, BufferAllocator::Get(context), types, {}, vector<AggregateObject>(),
	            NextPowerOfTwo(MaxValue<idx_t>(2, MinValue<idx_t>(STANDARD_VECTOR_SIZE, entry_count) * 2))),
	      entries_by_group(BufferAllocator::Get(context)) {
	}

	// The scalar group layout has one tuple format and row-matcher metadata per column
	// (plus the hash column). Allow for vector capacity growth in the native directories.
	static idx_t ColumnMetadata(idx_t key_columns) {
		return 2 * (key_columns + 1) *
		       (sizeof(TupleDataVectorFormat) + sizeof(Vector) + sizeof(LogicalType) + sizeof(column_t) +
		        sizeof(MatchFunction) + sizeof(TupleDataGatherFunction));
	}

	static idx_t TableScratchBytes(idx_t key_columns) {
		// GroupedAggregateHashTable's append state has four probe vectors, two dictionary vectors,
		// and two partition append states with four word vectors each. It owns eight selections.
		return sizeof(PartitionIndex) + STANDARD_VECTOR_SIZE * (14 * sizeof(uint64_t) + 8 * sizeof(sel_t)) +
		       ColumnMetadata(key_columns);
	}

	void Add(DataChunk &groups, const EntryIndexes &entry_indexes, const IcebergMetadataReservation &table_memory) {
		auto rehash_memory = table_memory.EmptyLike();
		if (table.Count() && table.Count() + entry_indexes.size() > table.ResizeThreshold()) {
			// ReinsertTuples walks the existing rows with one temporary TupleDataChunkIterator.
			rehash_memory.Grow(sizeof(TupleDataChunkIterator) +
			                   STANDARD_VECTOR_SIZE * (2 * sizeof(data_ptr_t) + sizeof(idx_t) + sizeof(sel_t)));
		}
		auto address_storage =
		    entries_by_group.get_allocator().GetAllocator().Allocate(entry_indexes.size() * sizeof(data_ptr_t));
		Vector addresses(LogicalType::POINTER, address_storage.get(), entry_indexes.size());
		groups.CheckCardinality(entry_indexes.size());
		table.FindOrCreateGroups(groups, addresses);
		auto rows = addresses.Values<data_ptr_t>();
		for (idx_t i = 0; i < entry_indexes.size(); i++) {
			auto bucket =
			    entries_by_group.try_emplace(rows[i].GetValue(), entries_by_group.get_allocator().GetAllocator());
			bucket.first->second.push_back(entry_indexes[i]);
		}
		// The native append state still references these vectors after FindOrCreateGroups.
		groups.Reset();
	}

	optional_ptr<const EntryIndexes> Lookup(const PartitionKey &key, const vector<LogicalType> &types,
	                                        const IcebergMetadataReservation &table_memory,
	                                        unique_ptr<Probe> &saved) const {
		// The reader only gets its scratch back after a successful, complete probe.
		auto probe = std::move(saved);
		if (!probe) {
			auto charge = table_memory.EmptyLike();
			// Four probe vectors, three tuple vectors, and four selections in AggregateHTLookupState.
			charge.Grow(sizeof(Probe) + STANDARD_VECTOR_SIZE * (7 * sizeof(uint64_t) + 4 * sizeof(sel_t)) +
			            ColumnMetadata(types.size()));
			probe = make_uniq<Probe>(std::move(charge), entries_by_group.get_allocator().GetAllocator(), types);
		}
		for (idx_t i = 0; i < key.size(); i++) {
			probe->groups.data[i].Append(key[i]);
		}
		probe->groups.CheckCardinality(1);
		sel_t row;
		SelectionVector found(&row, 1);
		optional_ptr<const EntryIndexes> result;
		if (table.LookupGroups(probe->groups, probe->state, found)) {
			result = entries_by_group.at(probe->state.addresses.Values<data_ptr_t>()[0].GetValue());
		}
		probe->groups.Reset();
		saved = std::move(probe);
		return result;
	}

	// Group rows stay pinned and stable across table growth. This map associates
	// their addresses with entry lists; all partition hashing/equality is DuckDB's.
	// After construction only const LookupGroups and destruction are used. Neither
	// accesses the native table's construction-time ClientContext reference (there
	// are no aggregate destructors). Buffers use the database allocator, which
	// outlives ObjectCache; no connection or credential owner is retained here.
	GroupedAggregateHashTable table;
	unordered_map<data_ptr_t, EntryIndexes, std::hash<data_ptr_t>, std::equal_to<data_ptr_t>,
	              stl_allocator<pair<const data_ptr_t, EntryIndexes>>>
	    entries_by_group;
};

IcebergDeleteCandidateIndex::~IcebergDeleteCandidateIndex() = default;
IcebergDeleteCandidateIndex::Reader::Reader() = default;
IcebergDeleteCandidateIndex::Reader::~Reader() = default;

vector<reference<const IcebergDeleteCandidateIndex::EntryIndexes>>
IcebergDeleteCandidateIndex::Reader::Lookup(const shared_ptr<const IcebergDeleteCandidateIndex> &next,
                                            const string &path, int32_t spec_id, const partition_value_map_t &values) {
	if (index.get() != next.get()) {
		// DuckDB binds an initialized lookup state to its table and row layout.
		probe.reset();
		index = next;
	}
	return index->Lookup(path, spec_id, values, probe);
}

static bool CanGroupPartitionType(const LogicalType &type) {
	// Preserve the conservative type contract: comparing unlike values can
	// coerce them, while native groups require one exact logical type per column.
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::DECIMAL:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
	case LogicalTypeId::UUID:
		return true;
	default:
		return false;
	}
}

IcebergDeleteCandidateIndex::IcebergDeleteCandidateIndex(ClientContext &context, vector<IcebergManifestEntry> entries_p,
                                                         const IcebergPartitionSpec &spec)
    : IcebergDeleteCandidateIndex(context, make_shared_ptr<const vector<IcebergManifestEntry>>(std::move(entries_p)),
                                  spec) {
}

IcebergDeleteCandidateIndex::IcebergDeleteCandidateIndex(ClientContext &context,
                                                         shared_ptr<const vector<IcebergManifestEntry>> entries_p,
                                                         const IcebergPartitionSpec &spec)
    : entries(std::move(entries_p)), spec_id(spec.spec_id), allocator(BufferAllocator::Get(context)),
      native_memory(context), partition_fields(allocator), by_referenced_path(allocator), unreferenced(allocator),
      fallback(allocator) {
	if (!spec.IsUnpartitioned()) {
		// DataChunk and GroupedAggregateHashTable take DuckDB's default-allocator type vector.
		native_memory.Grow(spec.fields.size() * sizeof(LogicalType));
		partition_types.reserve(spec.fields.size());
		partition_fields.reserve(spec.fields.size());
		for (auto &field : spec.fields) {
			partition_fields.push_back(field.partition_field_id);
			partition_types.emplace_back(LogicalType::SQLNULL);
		}
	}
	IcebergMetadataReservation key_scratch(context);
	for (idx_t entry_idx = 0; entry_idx < entries->size(); entry_idx++) {
		auto &entry = (*entries)[entry_idx];
		if (entry.status == IcebergManifestEntryStatusType::DELETED) {
			continue;
		}
		auto &file = entry.data_file;
		auto referenced_data_file = file.SingleReferencedDataFile();
		if (referenced_data_file) {
			auto bucket = by_referenced_path.try_emplace(string_t(*referenced_data_file), allocator);
			bucket.first->second.push_back(entry_idx);
			continue;
		}
		unreferenced.push_back(entry_idx);
		if (partition_fields.empty()) {
			continue;
		}
		// Each pass uses a temporary field-id directory.
		// Retain the high-water charge across rows so repeated keys of the same width reuse admission.
		auto directory_bytes =
		    file.partition_info.size() * (sizeof(partition_value_map_t::value_type) + 6 * sizeof(void *));
		key_scratch.Resize(MaxValue<idx_t>(key_scratch.GetSize(), directory_bytes));
		auto values = IcebergFilePruner::PartitionValueMap(file);
		for (idx_t i = 0; i < partition_fields.size(); i++) {
			auto value = values.find(partition_fields[i]);
			if (partition_types[i].id() == LogicalTypeId::SQLNULL && value != values.end() &&
			    !value->second.get().IsNull()) {
				partition_types[i] = value->second.get().type();
			}
		}
	}
	if (partition_fields.empty() || unreferenced.empty()) {
		return;
	}

	// Fix the type of every column before inserting any keys, including keys
	// whose first entries were NULL. Unsupported or inconsistent entries stay local.
	DataChunk groups;
	EntryIndexes entry_indexes(allocator);
	const auto batch_size = MinValue<idx_t>(STANDARD_VECTOR_SIZE, unreferenced.size());
	PartitionKey key(allocator);
	key.reserve(partition_fields.size());
	for (auto entry_idx : unreferenced) {
		auto values = IcebergFilePruner::PartitionValueMap((*entries)[entry_idx].data_file);
		key.clear();
		if (TryPartitionKey(values, key)) {
			if (!by_partition) {
				// The native table owns its tuple blocks, hash slots and aggregate arena through the
				// buffer manager. Its build/probe vectors and row-layout metadata use the general
				// allocator. Reserve their working set before constructing the table.
				native_memory.Grow(PartitionIndex::TableScratchBytes(partition_types.size()));
				by_partition = make_uniq<PartitionIndex>(context, partition_types, unreferenced.size());
				// Nullable build vectors allocate their validity masks outside the buffer pool.
				key_scratch.Grow(partition_types.size() * ValidityMask::ValidityMaskSize(batch_size));
				groups.Initialize(allocator, partition_types, batch_size);
			}
			for (idx_t i = 0; i < key.size(); i++) {
				groups.data[i].Append(key[i]);
			}
			entry_indexes.push_back(entry_idx);
			if (entry_indexes.size() == batch_size) {
				by_partition->Add(groups, entry_indexes, native_memory);
				entry_indexes.clear();
			}
		} else {
			fallback.push_back(entry_idx);
		}
	}
	if (!entry_indexes.empty()) {
		by_partition->Add(groups, entry_indexes, native_memory);
	}
}

bool IcebergDeleteCandidateIndex::TryPartitionKey(const partition_value_map_t &values, PartitionKey &key) const {
	for (idx_t i = 0; i < partition_fields.size(); i++) {
		auto value = values.find(partition_fields[i]);
		if (value == values.end()) {
			return false;
		}
		if (partition_types[i].id() != LogicalTypeId::SQLNULL && !CanGroupPartitionType(partition_types[i])) {
			return false;
		}
		auto &v = value->second.get();
		if (!v.IsNull() && (v.type() != partition_types[i] || !CanGroupPartitionType(v.type()))) {
			return false;
		}
		key.push_back(v.IsNull() ? Value(partition_types[i]) : v);
	}
	return true;
}

vector<reference<const IcebergDeleteCandidateIndex::EntryIndexes>>
IcebergDeleteCandidateIndex::Lookup(const string &original_data_path, int32_t data_spec_id,
                                    const partition_value_map_t &partition_values) const {
	unique_ptr<Probe> probe;
	return Lookup(original_data_path, data_spec_id, partition_values, probe);
}

vector<reference<const IcebergDeleteCandidateIndex::EntryIndexes>>
IcebergDeleteCandidateIndex::Lookup(const string &original_data_path, int32_t data_spec_id,
                                    const partition_value_map_t &partition_values, unique_ptr<Probe> &probe) const {
	vector<reference<const EntryIndexes>> result;
	auto referenced = by_referenced_path.find(original_data_path);
	if (referenced != by_referenced_path.end()) {
		result.push_back(referenced->second);
	}
	if (unreferenced.empty()) {
		return result;
	}
	if (partition_fields.empty()) {
		result.push_back(unreferenced);
	} else if (data_spec_id == spec_id) {
		PartitionKey key(allocator);
		key.reserve(partition_fields.size());
		if (!TryPartitionKey(partition_values, key)) {
			result.push_back(unreferenced);
		} else {
			auto partition = by_partition ? by_partition->Lookup(key, partition_types, native_memory, probe) : nullptr;
			if (partition) {
				result.push_back(*partition);
			}
			if (!fallback.empty()) {
				result.push_back(fallback);
			}
		}
	}
	return result;
}

} // namespace duckdb
