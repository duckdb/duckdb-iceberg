//===----------------------------------------------------------------------===//
//                         DuckDB
//
// execution/operator/iceberg_delete.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "core/metadata/manifest/iceberg_manifest.hpp"
#include "execution/operator/iceberg_pending_deletes.hpp"
#include "execution/operator/copy_on_write/iceberg_copy_on_write_merge_rows.hpp"

namespace duckdb {

class PhysicalTableScan;
class IcebergMergeDeleteCollector;
struct IcebergMultiFileList;

struct WrittenColumnInfo {
	WrittenColumnInfo() = default;
	WrittenColumnInfo(LogicalType type_p, int32_t field_id) : type(std::move(type_p)), field_id(field_id) {
	}

	LogicalType type;
	int32_t field_id;
};

//! A single `column = constant` predicate extracted from a DELETE's WHERE clause, used to
//! materialize an Iceberg equality-delete file.
struct IcebergEqualityDeletePredicate {
	//! The Iceberg field-id of the column
	int32_t field_id;
	//! The column name (used both for the parquet column name and its field-id metadata)
	string column_name;
	//! The column type
	LogicalType type;
	//! The set of values to delete for this column (cast to `type`). A single value for `col = c`,
	//! multiple for `col IN (c1, c2, ...)` or `col = c1 OR col = c2 OR ...`. The equality-delete rows
	//! are the cross product of every predicate's value set.
	vector<Value> values;
};

class IcebergDeleteLocalState : public LocalSinkState {
public:
	string current_file_name;
	vector<idx_t> file_row_numbers;
	//! In a copy-on-write MERGE: this thread's share of the rows its action takes
	unique_ptr<IcebergCopyOnWriteMergeRowsLocalState> merge_rows;
};

//! How many position-delete files one v2 write produces, from `write.delete.granularity`.
enum class IcebergDeleteGranularity : uint8_t { FILE, PARTITION };

//! The data files whose deletes go into one delete file, with the positions deleted from each, ordered by
//! path. One data file under file granularity; the data files of one partition under partition granularity.
struct IcebergDeleteFileGroup {
	vector<pair<string, vector<idx_t>>> files;
};

struct IcebergDeleteFileInfo {
	string data_file_path;
	//! The highest data-file path this delete file covers; `data_file_path` is the lowest. Empty when it
	//! covers a single data file, which is what lets a reader recognize it as file-scoped from the
	//! `file_path` bounds alone.
	string data_file_path_upper;
	string file_name;
	string file_format;
	optional_idx footer_size;
	idx_t delete_count;
	idx_t file_size_bytes = 0;
	idx_t pos_max_value;
	idx_t pos_min_value;
	optional_idx content_size_in_bytes;
	optional_idx content_offset;
	//! The partition of the data file this delete targets. A delete file has to be written into a manifest
	//! of that same spec, not the table's current one, or readers can't tell that the two partitions are equal.
	IcebergPartition partition_info;
	//! When non-empty, this is an equality-delete file; holds the field-ids it applies to
	vector<int32_t> equality_ids;
	//! Per-field serialized lower/upper bounds of the equality-delete values (field-id -> bound blob).
	unordered_map<int32_t, Value> lower_bounds;
	unordered_map<int32_t, Value> upper_bounds;
	//! Per-field null/NaN counts used to decide whether bounds can safely prune an equality delete.
	unordered_map<int32_t, int64_t> null_value_counts;
	unordered_map<int32_t, int64_t> nan_value_counts;
};

struct IcebergDeleteData;

//! Materialized deletes for one data file.
struct IcebergDeleteFileWrite {
	IcebergDeleteFileInfo delete_file;
	//! Serialized v3 vector, held until the size-based Puffin write tasks have been scheduled.
	vector<data_t> deletion_vector;
	//! The existing deletes of the data file that a written deletion vector supersedes
	shared_ptr<IcebergDeleteData> superseded_deletes;
};

//! Materialized deletes and the old deletion vectors they supersede.
struct IcebergDeleteWriteResult {
	//! A list, not a map keyed by data file: one partition-granularity delete file covers several data files.
	vector<IcebergDeleteFileInfo> written_files;
	IcebergManifestDeletes altered_manifests;

	partitioned_manifest_entry_map_t GenerateManifestEntries() const;
};

class IcebergDeleteGlobalState : public GlobalSinkState {
public:
	explicit IcebergDeleteGlobalState() {
		written_columns["file_path"] = WrittenColumnInfo(LogicalType::VARCHAR, MultiFileReader::FILENAME_FIELD_ID);
		written_columns["pos"] = WrittenColumnInfo(LogicalType::BIGINT, MultiFileReader::ORDINAL_FIELD_ID);
		total_deleted_count = 0;
	}

	mutex lock;
	IcebergPendingDeletes pending_deletes;
	IcebergDeleteWriteResult write_result;
	//! Shared by the delete-producing actions of this execution, never by planned operators.
	shared_ptr<IcebergMergeDeleteCollector> merge_deletes;
	unordered_map<string, WrittenColumnInfo> written_columns;
	atomic<idx_t> total_deleted_count;
	//! Guards the one-time write of the equality-delete file (Sink runs in parallel)
	bool equality_delete_written = false;

	void Flush(IcebergDeleteLocalState &local_state) {
		auto &local_entry = local_state.file_row_numbers;
		if (local_entry.empty()) {
			return;
		}
		lock_guard<mutex> guard(lock);
		auto &global_entry = pending_deletes.rows_by_file[local_state.current_file_name];
		global_entry.insert(global_entry.end(), local_entry.begin(), local_entry.end());
		total_deleted_count += local_entry.size();
		local_entry.clear();
	}

	void FinalFlush(IcebergDeleteLocalState &local_state) {
		Flush(local_state);
	}

	//! Called after all local states have combined. Transferring the batch performs no file I/O.
	IcebergPendingDeletes TakePendingDeletes() {
		lock_guard<mutex> guard(lock);
		IcebergPendingDeletes result;
		result.rows_by_file.swap(pending_deletes.rows_by_file);
		return result;
	}
};

class IcebergDelete : public PhysicalOperator {
public:
#ifdef ICEBERG_ENABLE_EQUALITY_DELETE_WRITES
	IcebergDelete(PhysicalPlan &physical_plan, IcebergTableSchemaVersion &table,
	              optional_ptr<IcebergMultiFileList> multi_file_list, PhysicalOperator &child,
	              vector<idx_t> row_id_indexes, bool is_equality_delete,
	              vector<IcebergEqualityDeletePredicate> equality_predicates)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, {LogicalType::BIGINT}, 1),
	      is_equality_delete(is_equality_delete), table(table), multi_file_list(multi_file_list),
	      row_id_indexes(std::move(row_id_indexes)), equality_predicates(std::move(equality_predicates)) {
		children.push_back(child);
	}
	//! Whether this delete is written as an Iceberg equality-delete file. Hard-wired to a
	//! `static constexpr false` when the equality-delete write feature is compiled out, so the
	//! dead branches that reference it can never trigger at runtime in shipped builds.
	bool is_equality_delete;
#else
	static constexpr bool is_equality_delete = false;
#endif

	IcebergDelete(PhysicalPlan &physical_plan, IcebergTableSchemaVersion &table,
	              optional_ptr<IcebergMultiFileList> multi_file_list, PhysicalOperator &child,
	              vector<idx_t> row_id_indexes);

	//! The table to delete from
	IcebergTableSchemaVersion &table;
	//! MultiFile list of the Iceberg Scan of the table we are deleting from.
	//! May be null when the planner has optimized the
	//! source scan away (e.g. an always-false WHERE clause like `id = NULL`).
	optional_ptr<IcebergMultiFileList> multi_file_list;
	//! The column indexes for the relevant row-id columns
	vector<idx_t> row_id_indexes;

	//! Contribute this action's files to the active MERGE's snapshot.
	bool merge_action = false;
	//! In a copy-on-write MERGE: collect the rows' (filename, file_row_number) here instead of writing delete files;
	//! the rewrite that runs after the MERGE drops them
	shared_ptr<IcebergCopyOnWriteMergeRows> copy_on_write_merge_rows;
	//! Immutable participant information assigned by MERGE planning.
	optional_idx merge_delete_action_index;
	idx_t merge_delete_action_count = 0;

	vector<IcebergEqualityDeletePredicate> equality_predicates;

public:
	// // Source interface
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}

	static PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner,
	                                    IcebergTableSchemaVersion &table, PhysicalOperator &child_plan,
	                                    vector<idx_t> &&row_id_indexes);

	//! Detects whether `child_plan`'s pushed-down filters describe a pure conjunction of equality
	//! predicates, and if so extracts them into `equality_predicates`. Returns false otherwise.
	static bool TryGetEqualityDeletePredicates(ClientContext &context, IcebergTableSchemaVersion &table,
	                                           PhysicalOperator &child_plan,
	                                           vector<IcebergEqualityDeletePredicate> &equality_predicates);

public:
	// Sink interface
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override;
	static partitioned_manifest_entry_map_t GenerateDeleteManifestEntries(IcebergDeleteGlobalState &global_state);

	bool IsSink() const override {
		return true;
	}

	bool ParallelSink() const override {
		return true;
	}

	string GetName() const override;
	InsertionOrderPreservingMap<string> ParamsToString() const override;
	//! Schedule the collected deletes after finalization, or contribute to MERGE until its last action completes.
	//! UPDATE leaves snapshot staging to the downstream insert sink.
	void ScheduleDeletes(Pipeline &pipeline, Event &event, IcebergDeleteGlobalState &global_state,
	                     bool stage_snapshot) const;
	//! Stage the materialized delete files in this statement's snapshot.
	void AddDeleteSnapshot(ClientContext &context, IcebergDeleteGlobalState &global_state) const;
	//! Write a v2 delete file for the group or serialize a v3 vector for subsequent size-based Puffin packing.
	IcebergDeleteFileWrite MaterializeDeletes(ClientContext &context, const IcebergDeleteFileGroup &group) const;
	//! Walk `plan` for the PhysicalTableScan that emits the row-id virtual columns the delete needs.
	static optional_ptr<PhysicalTableScan> FindIcebergScan(PhysicalOperator &plan);

private:
	//! Write one position-delete file covering `deletes_by_file`, which must be ordered by data-file
	//! path: the spec requires the rows sorted by `file_path` then `pos`.
	IcebergDeleteFileInfo WritePositionalDeleteFile(ClientContext &context,
	                                                const vector<pair<string, set<idx_t>>> &deletes_by_file,
	                                                IcebergDeleteFileInfo delete_file) const;
	vector<data_t> SerializeDeletionVector(const set<idx_t> &sorted_deletes) const;
	//! Writes the Iceberg equality-delete parquet file (one column per equality field, one row of
	//! constants) and records it in `global_state.write_result`.
	void WriteEqualityDeleteFile(ClientContext &context, IcebergDeleteGlobalState &global_state) const;
};

} // namespace duckdb
