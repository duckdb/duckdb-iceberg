#include "planning/deletes/iceberg_delete_candidate_index.hpp"

#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/execution/aggregate_hashtable.hpp"
#include "planning/pruning/iceberg_file_pruner.hpp"

namespace duckdb {

struct IcebergDeleteCandidateIndex::PartitionIndex {
	PartitionIndex(ClientContext &context, const vector<LogicalType> &types, idx_t entry_count)
	    : table(context, BufferAllocator::Get(context), types, {}, vector<AggregateObject>(),
	            NextPowerOfTwo(MaxValue<idx_t>(2, MinValue<idx_t>(STANDARD_VECTOR_SIZE, entry_count) * 2))),
	      entries_by_group(BufferAllocator::Get(context)) {
	}

	void Add(DataChunk &groups, const EntryIndexes &entry_indexes) {
		Vector addresses(LogicalType::POINTER);
		table.FindOrCreateGroups(groups, addresses);
		auto rows = addresses.Values<data_ptr_t>();
		for (idx_t i = 0; i < entry_indexes.size(); i++) {
			auto bucket =
			    entries_by_group.try_emplace(rows[i].GetValue(), entries_by_group.get_allocator().GetAllocator());
			bucket.first->second.push_back(entry_indexes[i]);
		}
	}

	optional_ptr<const EntryIndexes> Lookup(const vector<Value> &key, const vector<LogicalType> &types) const {
		DataChunk groups;
		groups.InitializeEmpty(types);
		for (idx_t i = 0; i < key.size(); i++) {
			groups.data[i].Reference(key[i], count_t(1));
		}
		groups.CheckCardinality(1);
		// LookupGroups never mutates the table. Every concurrent caller owns its scratch.
		AggregateHTLookupState state;
		SelectionVector found(1);
		if (!table.LookupGroups(groups, state, found)) {
			return nullptr;
		}
		auto address = state.addresses.Values<data_ptr_t>()[0].GetValue();
		return entries_by_group.at(address);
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
		// Each pass uses a temporary field-id directory. The second also builds one typed key.
		// Retain the high-water charge across rows so repeated keys of the same width reuse admission.
		auto key_bytes = partition_fields.size() * sizeof(Value);
		auto directory_bytes =
		    file.partition_info.size() * (sizeof(partition_value_map_t::value_type) + 6 * sizeof(void *));
		key_scratch.Resize(MaxValue<idx_t>(key_scratch.GetSize(), key_bytes + directory_bytes));
		auto values = IcebergFilePruner::PartitionValueMap(file);
		for (idx_t i = 0; i < partition_fields.size(); i++) {
			auto value = values.find(partition_fields[i]);
			if (partition_types[i].id() == LogicalTypeId::SQLNULL && value != values.end() &&
			    !value->second.get().IsNull()) {
				partition_types[i] = value->second.get().type();
			}
		}
	}
	if (partition_fields.empty()) {
		return;
	}

	// Fix the type of every column before inserting any keys, including keys
	// whose first entries were NULL. Unsupported or inconsistent entries stay local.
	DataChunk groups;
	EntryIndexes entry_indexes(allocator);
	for (auto entry_idx : unreferenced) {
		auto values = IcebergFilePruner::PartitionValueMap((*entries)[entry_idx].data_file);
		vector<Value> key;
		key.reserve(partition_fields.size());
		if (TryPartitionKey(values, key)) {
			if (!by_partition) {
				// The native table owns its tuple blocks, hash slots and aggregate arena through the
				// buffer manager. Its build/probe vectors and row-layout metadata use the general
				// allocator. Reserve their working set before constructing the table.
				native_memory.Grow(STANDARD_VECTOR_SIZE * (128 + 64 * partition_types.size()));
				by_partition = make_uniq<PartitionIndex>(context, partition_types, unreferenced.size());
				groups.Initialize(allocator, partition_types);
			}
			for (idx_t i = 0; i < key.size(); i++) {
				groups.data[i].Append(key[i]);
			}
			entry_indexes.push_back(entry_idx);
			if (entry_indexes.size() == STANDARD_VECTOR_SIZE) {
				groups.CheckCardinality(entry_indexes.size());
				by_partition->Add(groups, entry_indexes);
				groups.Reset();
				entry_indexes.clear();
			}
		} else {
			fallback.push_back(entry_idx);
		}
	}
	if (!entry_indexes.empty()) {
		groups.CheckCardinality(entry_indexes.size());
		by_partition->Add(groups, entry_indexes);
	}
}

bool IcebergDeleteCandidateIndex::TryPartitionKey(const partition_value_map_t &values, vector<Value> &key) const {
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
		vector<Value> key;
		if (!TryPartitionKey(partition_values, key)) {
			result.push_back(unreferenced);
		} else {
			auto partition = by_partition ? by_partition->Lookup(key, partition_types) : nullptr;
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
