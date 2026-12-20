#include "storage/metadata/avro/avro_manifest_cache.hpp"
#include "common/iceberg_location.hpp"
#include "planning/deletes/iceberg_delete_candidate_index.hpp"

#include "common/iceberg_utils.hpp"
#include "duckdb/function/create_sort_key.hpp"
#include "planning/pruning/iceberg_file_pruner.hpp"

namespace duckdb {

struct IcebergDeleteCandidateIndex::PartitionIndex {
	explicit PartitionIndex(idx_t column_count)
	    : modifiers(column_count, OrderModifiers(OrderType::ASCENDING, OrderByNullType::NULLS_FIRST)) {
	}

	void Add(DataChunk &groups, const vector<idx_t> &entry_indexes) {
		Vector keys(LogicalType::BLOB, groups.size());
		CreateSortKeyHelpers::CreateSortKey(groups, modifiers, keys);
		auto rows = keys.Values<string_t>();
		for (idx_t i = 0; i < entry_indexes.size(); i++) {
			entries_by_group[rows[i].GetValue().GetString()].push_back(entry_indexes[i]);
		}
	}

	optional_ptr<const vector<idx_t>> Lookup(const vector<Value> &key, const vector<LogicalType> &types) const {
		DataChunk groups;
		groups.InitializeEmpty(types);
		for (idx_t i = 0; i < key.size(); i++) {
			groups.data[i].Reference(key[i], count_t(1));
		}
		groups.CheckCardinality(1);
		Vector encoded(LogicalType::BLOB, 1);
		CreateSortKeyHelpers::CreateSortKey(groups, modifiers, encoded);
		auto found = entries_by_group.find(encoded.Values<string_t>()[0].GetValue().GetString());
		return found == entries_by_group.end() ? nullptr : &found->second;
	}

	// The cache can outlive the creating connection. DuckDB's binary sort keys
	// preserve typed grouping equality (including NULL, NaN and signed zero)
	// and the index owns the bytes needed by concurrent readers.
	vector<OrderModifiers> modifiers;
	unordered_map<string, vector<idx_t>> entries_by_group;
};

IcebergDeleteCandidateIndex::~IcebergDeleteCandidateIndex() = default;

idx_t IcebergDeleteCandidateIndex::EstimatedIndexMemory() const {
	idx_t size = sizeof(*this) + partition_fields.capacity() * sizeof(uint64_t) +
	             partition_types.capacity() * sizeof(LogicalType) +
	             (unreferenced.capacity() + fallback.capacity()) * sizeof(idx_t);
	for (auto &type : partition_types) {
		size += 64 + type.ToString().size();
	}
	size += by_referenced_path.bucket_count() * sizeof(void *);
	for (auto &bucket : by_referenced_path) {
		size += sizeof(bucket) + 3 * sizeof(void *) + bucket.first.capacity() + 1 +
		        bucket.second.capacity() * sizeof(idx_t);
	}
	if (by_partition) {
		size += sizeof(PartitionIndex) + by_partition->modifiers.capacity() * sizeof(OrderModifiers);
		size += by_partition->entries_by_group.bucket_count() * sizeof(void *);
		for (auto &bucket : by_partition->entries_by_group) {
			size += sizeof(bucket) + 3 * sizeof(void *) + bucket.first.capacity() + 1 +
			        bucket.second.capacity() * sizeof(idx_t);
		}
	}
	return size;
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
    : entries(std::move(entries_p)), spec_id(spec.spec_id) {
	if (!spec.IsUnpartitioned()) {
		for (auto &field : spec.fields) {
			partition_fields.push_back(field.partition_field_id);
			partition_types.emplace_back(LogicalType::SQLNULL);
		}
	}
	for (idx_t entry_idx = 0; entry_idx < entries->size(); entry_idx++) {
		auto &entry = (*entries)[entry_idx];
		if (entry.status == IcebergManifestEntryStatusType::DELETED) {
			continue;
		}
		auto &file = entry.data_file;
		auto referenced_data_file = file.SingleReferencedDataFile();
		if (referenced_data_file) {
			by_referenced_path[IcebergLocation::DeletePathKey(*referenced_data_file)].push_back(entry_idx);
			continue;
		}
		unreferenced.push_back(entry_idx);
		if (partition_fields.empty()) {
			continue;
		}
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
	vector<idx_t> entry_indexes;
	for (auto entry_idx : unreferenced) {
		auto values = IcebergFilePruner::PartitionValueMap((*entries)[entry_idx].data_file);
		vector<Value> key;
		if (TryPartitionKey(values, key)) {
			if (!by_partition) {
				by_partition = make_uniq<PartitionIndex>(partition_types.size());
				groups.Initialize(context, partition_types);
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

vector<reference<const vector<idx_t>>>
IcebergDeleteCandidateIndex::Lookup(const string &original_data_path, int32_t data_spec_id,
                                    const partition_value_map_t &partition_values) const {
	vector<reference<const vector<idx_t>>> result;
	if (!by_referenced_path.empty()) {
		auto referenced = by_referenced_path.find(IcebergLocation::DeletePathKey(original_data_path));
		if (referenced != by_referenced_path.end()) {
			result.push_back(referenced->second);
		}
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

namespace {
class CachedDeleteIndex : public ObjectCacheEntry {
public:
	CachedDeleteIndex(ClientContext &context, const shared_ptr<const vector<IcebergManifestEntry>> &entries,
	                  const IcebergPartitionSpec &spec, idx_t key_size)
	    : index(make_shared_ptr<IcebergDeleteCandidateIndex>(context, entries, spec)),
	      memory(sizeof(*this) + 2 * key_size + EstimateManifestEntries(*entries) + index->EstimatedIndexMemory()) {
	}
	string GetObjectType() override {
		return "iceberg_delete_candidate_index";
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return memory;
	}
	shared_ptr<const IcebergDeleteCandidateIndex> index;
	idx_t memory;
};
} // namespace

shared_ptr<const IcebergDeleteCandidateIndex>
IcebergDeleteCandidateIndex::GetCached(ClientContext &context,
                                       const shared_ptr<const vector<IcebergManifestEntry>> &entries,
                                       const IcebergPartitionSpec &spec, idx_t &builds) {
	// The index pins its entries. Their address cannot be recycled while the cache holds this key.
	// The scope, decoding schema and file identity were validated before sharing the Avro payload.
	auto key = StringUtil::Format("iceberg_delete_candidate_index:%llu:%d:", reinterpret_cast<uintptr_t>(entries.get()),
	                              spec.spec_id) +
	           spec.FieldsToJSONString();
	auto cached = ObjectCache::GetObjectCache(context).GetOrCreateObject(key, [&]() {
		auto result = make_shared_ptr<CachedDeleteIndex>(context, entries, spec, key.size());
		builds++;
		return result;
	});
	return shared_ptr_cast<ObjectCacheEntry, CachedDeleteIndex>(cached)->index;
}

} // namespace duckdb
