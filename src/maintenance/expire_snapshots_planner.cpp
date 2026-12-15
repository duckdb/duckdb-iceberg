#include "maintenance/expire_snapshots_planner.hpp"

#include "duckdb/common/assert.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "common/iceberg_constants.hpp"

#include <algorithm>
#include <stdexcept>

namespace duckdb {

namespace {

constexpr int64_t DEFAULT_MAX_SNAPSHOT_AGE_MS = 5LL * 24 * 60 * 60 * 1000;
constexpr int64_t DEFAULT_MIN_SNAPSHOTS_TO_KEEP = 1;
constexpr const char *MAX_SNAPSHOT_AGE_PROPERTY = "history.expire.max-snapshot-age-ms";
constexpr const char *MIN_SNAPSHOTS_TO_KEEP_PROPERTY = "history.expire.min-snapshots-to-keep";
constexpr const char *MAX_REF_AGE_PROPERTY = "history.expire.max-ref-age-ms";

struct SnapshotRetentionPolicy {
	timestamp_ms_t cutoff;
	int64_t min_snapshots_to_keep;
};

int64_t GetBoundedIntegerTableProperty(const IcebergTableMetadata &metadata, const string &name, int64_t default_value,
                                       int64_t minimum_value, int64_t maximum_value) {
	const auto &properties = metadata.GetTableProperties();
	const auto entry = properties.find(name);
	if (entry == properties.end()) {
		return default_value;
	}

	const auto &value = entry->second;
	if (value.empty() || StringUtil::CharacterIsSpace(value.front())) {
		throw InvalidInputException("Invalid value '%s' for table property '%s': expected an integer", value, name);
	}

	int64_t result;
	size_t parsed_characters = 0;
	try {
		result = std::stoll(value, &parsed_characters);
	} catch (const std::invalid_argument &) {
		throw InvalidInputException("Invalid value '%s' for table property '%s': expected an integer", value, name);
	} catch (const std::out_of_range &) {
		throw InvalidInputException("Invalid value '%s' for table property '%s': expected an integer", value, name);
	}
	if (parsed_characters != value.size()) {
		throw InvalidInputException("Invalid value '%s' for table property '%s': expected an integer", value, name);
	}
	if (result < minimum_value) {
		throw InvalidInputException("Invalid value '%s' for table property '%s': expected a value >= %lld", value, name,
		                            minimum_value);
	}
	if (result > maximum_value) {
		throw InvalidInputException("Invalid value '%s' for table property '%s': expected a value <= %lld", value, name,
		                            maximum_value);
	}
	return result;
}

timestamp_ms_t SubtractAge(timestamp_ms_t now, int64_t age_ms) {
	D_ASSERT(age_ms >= 0);
	if (now.value < timestamp_ms_t::ninfinity().value + age_ms) {
		return timestamp_ms_t::ninfinity();
	}
	return timestamp_ms_t(now.value - age_ms);
}

constexpr int64_t CeilMicrosecondsToMilliseconds(int64_t microseconds) {
	return microseconds / Interval::MICROS_PER_MSEC + (microseconds % Interval::MICROS_PER_MSEC > 0 ? 1 : 0);
}

static_assert(CeilMicrosecondsToMilliseconds(-1001) == -1 && CeilMicrosecondsToMilliseconds(-1000) == -1 &&
                  CeilMicrosecondsToMilliseconds(-999) == 0 && CeilMicrosecondsToMilliseconds(999) == 1 &&
                  CeilMicrosecondsToMilliseconds(1000) == 1 && CeilMicrosecondsToMilliseconds(1001) == 2,
              "timestamp cutoffs must use mathematical ceil");

timestamp_ms_t GetExpirationCutoff(timestamp_t timestamp) {
	//! Snapshot timestamps have millisecond precision. Round the SQL timestamp up
	//! so `snapshot_time < older_than` stays strict for sub-millisecond inputs.
	return timestamp_ms_t(CeilMicrosecondsToMilliseconds(timestamp.value));
}

SnapshotRetentionPolicy ResolveGlobalPolicy(const IcebergTableMetadata &metadata, const ExpireSnapshotsPlanInput &input,
                                            timestamp_ms_t now) {
	SnapshotRetentionPolicy result;
	if (input.older_than) {
		result.cutoff = GetExpirationCutoff(*input.older_than);
	} else {
		const auto max_snapshot_age_ms = GetBoundedIntegerTableProperty(
		    metadata, MAX_SNAPSHOT_AGE_PROPERTY, DEFAULT_MAX_SNAPSHOT_AGE_MS, 0, NumericLimits<int64_t>::Maximum());
		result.cutoff = SubtractAge(now, max_snapshot_age_ms);
	}

	if (input.retain_last) {
		result.min_snapshots_to_keep = *input.retain_last;
	} else {
		result.min_snapshots_to_keep =
		    GetBoundedIntegerTableProperty(metadata, MIN_SNAPSHOTS_TO_KEEP_PROPERTY, DEFAULT_MIN_SNAPSHOTS_TO_KEEP, 1,
		                                   NumericLimits<int32_t>::Maximum());
	}
	return result;
}

//! As Iceberg's RemoveSnapshots: walks the ancestors of a branch head, keeping them while fewer than the minimum are
//! kept or they are newer than the cutoff. Adds the kept snapshots to 'retained' and the whole ancestry to 'ancestry'.
void ApplyBranchRetention(const IcebergTableMetadata &metadata, int64_t head_snapshot_id,
                          const SnapshotRetentionPolicy &policy, unordered_set<int64_t> &retained,
                          unordered_set<int64_t> &ancestry) {
	int64_t depth = 0;
	bool retention_prefix_open = true;
	unordered_set<int64_t> seen;
	seen.reserve(metadata.snapshots.size());
	auto snapshot_id = head_snapshot_id;
	while (true) {
		const auto snapshot = metadata.FindSnapshotByIdInternal(snapshot_id);
		if (!snapshot) {
			break;
		}
		if (!seen.insert(snapshot_id).second) {
			throw InvalidConfigurationException("Cycle detected in snapshot ancestry at snapshot %lld", snapshot_id);
		}
		ancestry.insert(snapshot_id);
		//! Keep walking after the prefix closes so newer timestamps cannot reopen it
		//! and cycles in older ancestry are still detected.
		retention_prefix_open =
		    retention_prefix_open && (depth < policy.min_snapshots_to_keep || snapshot->timestamp_ms >= policy.cutoff);
		if (retention_prefix_open) {
			retained.insert(snapshot_id);
		}
		depth++;
		if (!snapshot->parent_snapshot_id) {
			break;
		}
		//! A previous expiration may have removed the parent.
		snapshot_id = *snapshot->parent_snapshot_id;
	}
}

void ValidateRefRetention(const string &name, const rest_api_objects::SnapshotReference &ref) {
	if (ref.type != IcebergConstants::RefTypeBranch && ref.type != IcebergConstants::RefTypeTag) {
		throw InvalidConfigurationException("Invalid type '%s' for snapshot ref '%s'", ref.type, name);
	}
	if (ref.max_snapshot_age_ms && *ref.max_snapshot_age_ms < 1) {
		throw InvalidConfigurationException(
		    "Invalid max-snapshot-age-ms for snapshot ref '%s': expected a positive integer", name);
	}
	if (ref.min_snapshots_to_keep && *ref.min_snapshots_to_keep < 1) {
		throw InvalidConfigurationException(
		    "Invalid min-snapshots-to-keep for snapshot ref '%s': expected a positive integer", name);
	}
	if (ref.max_ref_age_ms && *ref.max_ref_age_ms < 1) {
		throw InvalidConfigurationException("Invalid max-ref-age-ms for snapshot ref '%s': expected a positive integer",
		                                    name);
	}
}

optional_ptr<const rest_api_objects::SnapshotReference> ValidateRefs(const IcebergTableMetadata &metadata) {
	optional_ptr<const rest_api_objects::SnapshotReference> main_snapshot_ref;
	if (metadata.refs) {
		//! In name order, so an invalid table reports the same ref every time
		map<string, const rest_api_objects::SnapshotReference *> other_refs;
		for (const auto &entry : metadata.refs->additional_properties) {
			if (entry.first == IcebergConstants::MainBranch) {
				main_snapshot_ref = &entry.second;
			} else {
				other_refs.emplace(entry.first, &entry.second);
			}
		}
		for (const auto &entry : other_refs) {
			ValidateRefRetention(entry.first, *entry.second);
		}
	}

	if (metadata.current_snapshot_id && !metadata.FindSnapshotByIdInternal(*metadata.current_snapshot_id)) {
		throw InvalidConfigurationException("current-snapshot-id points to unknown snapshot %lld",
		                                    *metadata.current_snapshot_id);
	}
	if (!main_snapshot_ref) {
		if (metadata.refs && metadata.current_snapshot_id) {
			throw InvalidConfigurationException("Snapshot refs must contain 'main' when current-snapshot-id is set");
		}
		return nullptr;
	}

	const auto &main_ref = *main_snapshot_ref;
	if (main_ref.type != IcebergConstants::RefTypeBranch) {
		throw InvalidConfigurationException("Snapshot ref 'main' must be a branch");
	}
	if (!metadata.current_snapshot_id) {
		throw InvalidConfigurationException("Snapshot ref 'main' requires current-snapshot-id");
	}
	if (main_ref.snapshot_id != *metadata.current_snapshot_id) {
		throw InvalidConfigurationException("Snapshot ref 'main' does not match current-snapshot-id");
	}
	ValidateRefRetention(IcebergConstants::MainBranch, main_ref);
	return main_snapshot_ref;
}

//! A branch's own retention settings win over the call's and the table's
SnapshotRetentionPolicy ResolveBranchPolicy(optional_ptr<const rest_api_objects::SnapshotReference> branch_ref,
                                            const SnapshotRetentionPolicy &global_policy, timestamp_ms_t now) {
	auto result = global_policy;
	if (!branch_ref) {
		return result;
	}

	const auto &ref = *branch_ref;
	if (ref.min_snapshots_to_keep) {
		result.min_snapshots_to_keep = *ref.min_snapshots_to_keep;
	}
	if (ref.max_snapshot_age_ms) {
		result.cutoff = SubtractAge(now, *ref.max_snapshot_age_ms);
	}
	return result;
}

//! A ref other than main expires when the snapshot it points at is older than its max-ref-age-ms
bool RefExpired(const IcebergTableMetadata &metadata, const rest_api_objects::SnapshotReference &ref,
                int64_t default_max_ref_age_ms, timestamp_ms_t now) {
	auto snapshot = metadata.FindSnapshotByIdInternal(ref.snapshot_id);
	if (!snapshot) {
		return true;
	}
	auto max_ref_age_ms = ref.max_ref_age_ms ? *ref.max_ref_age_ms : default_max_ref_age_ms;
	return snapshot->timestamp_ms < SubtractAge(now, max_ref_age_ms);
}

void ApplyExplicitSnapshotIds(const IcebergTableMetadata &metadata, const vector<int64_t> &snapshot_ids,
                              const map<int64_t, vector<string>> &ref_heads, unordered_set<int64_t> &to_expire) {
	//! Explicit IDs override age and count retention, but never the snapshot of a retained ref.
	for (auto snapshot_id : snapshot_ids) {
		if (!metadata.FindSnapshotByIdInternal(snapshot_id)) {
			throw InvalidInputException("iceberg_expire_snapshots: snapshot %lld does not exist", snapshot_id);
		}
		auto heads = ref_heads.find(snapshot_id);
		if (heads != ref_heads.end()) {
			throw InvalidInputException("iceberg_expire_snapshots: cannot expire snapshot %lld because it is still "
			                            "referenced by refs: %s",
			                            snapshot_id, StringUtil::Join(heads->second, ", "));
		}
		to_expire.insert(snapshot_id);
	}
}

} // namespace

ExpireSnapshotsPlan PlanSnapshotExpiration(const IcebergTableMetadata &metadata, const ExpireSnapshotsPlanInput &input,
                                           timestamp_ms_t now) {
	//! Follows Iceberg's RemoveSnapshots: refs past their max age expire, each remaining branch keeps the head of its
	//! history its retention asks for, a tag keeps its snapshot, and the snapshots no ref reaches expire by age.
	const auto main_snapshot_ref = ValidateRefs(metadata);
	const auto global_policy = ResolveGlobalPolicy(metadata, input, now);
	const auto default_max_ref_age_ms = GetBoundedIntegerTableProperty(
	    metadata, MAX_REF_AGE_PROPERTY, NumericLimits<int64_t>::Maximum(), 1, NumericLimits<int64_t>::Maximum());

	ExpireSnapshotsPlan result;
	unordered_set<int64_t> retained;
	unordered_set<int64_t> referenced;
	//! The snapshots retained refs point at, with the names of those refs
	map<int64_t, vector<string>> ref_heads;
	if (metadata.current_snapshot_id) {
		//! Validation guarantees that an explicit refs.main targets current; otherwise current is the implicit main
		ApplyBranchRetention(metadata, *metadata.current_snapshot_id,
		                     ResolveBranchPolicy(main_snapshot_ref, global_policy, now), retained, referenced);
		ref_heads[*metadata.current_snapshot_id].push_back(IcebergConstants::MainBranch);
	}
	if (metadata.refs) {
		vector<string> names;
		for (auto &entry : metadata.refs->additional_properties) {
			if (entry.first != IcebergConstants::MainBranch) {
				names.push_back(entry.first);
			}
		}
		std::sort(names.begin(), names.end());
		for (auto &name : names) {
			auto &ref = metadata.refs->additional_properties.at(name);
			if (RefExpired(metadata, ref, default_max_ref_age_ms, now)) {
				result.expired_refs.push_back(name);
				continue;
			}
			ref_heads[ref.snapshot_id].push_back(name);
			if (ref.type == IcebergConstants::RefTypeTag) {
				retained.insert(ref.snapshot_id);
				referenced.insert(ref.snapshot_id);
				continue;
			}
			ApplyBranchRetention(metadata, ref.snapshot_id, ResolveBranchPolicy(&ref, global_policy, now), retained,
			                     referenced);
		}
	}

	unordered_set<int64_t> to_expire;
	to_expire.reserve(metadata.snapshots.size());
	for (const auto &entry : metadata.snapshots) {
		auto snapshot_id = entry.first;
		if (retained.count(snapshot_id)) {
			continue;
		}
		//! Ancestors of a branch past its retention expire; a snapshot no ref reaches expires by age
		if (referenced.count(snapshot_id) || entry.second.timestamp_ms < global_policy.cutoff) {
			to_expire.insert(snapshot_id);
		}
	}
	ApplyExplicitSnapshotIds(metadata, input.snapshot_ids, ref_heads, to_expire);

	vector<int64_t> result_ids(to_expire.begin(), to_expire.end());
	std::sort(result_ids.begin(), result_ids.end());
	D_ASSERT(result_ids.size() <= metadata.snapshots.size());

	result.retained_snapshots =
	    static_cast<int64_t>(metadata.snapshots.size()) - static_cast<int64_t>(result_ids.size());
	result.to_expire = std::move(result_ids);
	return result;
}

} // namespace duckdb
