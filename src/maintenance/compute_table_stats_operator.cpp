#include "maintenance/compute_table_stats_operator.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/puffin/iceberg_puffin_metadata.hpp"
#include "core/metadata/puffin/iceberg_theta_sketch.hpp"

namespace duckdb {

namespace {

vector<LogicalType> ComputeTableStatsResultTypes() {
	return {LogicalType::VARCHAR};
}

//! The sketch library allocates the memory of the sketches itself. The most that a set of sketches can take is
//! reserved with the buffer manager for as long as they live, so that it counts against the memory limit; a call
//! whose sketches do not fit fails with an out-of-memory error when its states are created.
//! A thread feeds, merges or serializes one sketch at a time, and for that moment the sketch takes more than its
//! own memory: twice while it rebuilds its table of hashes, and up to one and a half times in temporaries while the
//! result of a merge is compacted. Two sketches more than there are is reserved for that.
class SketchMemoryReservation {
public:
	SketchMemoryReservation(ClientContext &context, idx_t sketch_count)
	    : buffer_manager(BufferManager::GetBufferManager(context)),
	      size((sketch_count + 2) * IcebergThetaSketch::MaxMemoryUsage()) {
		buffer_manager.ReserveMemory(size);
	}
	~SketchMemoryReservation() {
		buffer_manager.FreeReservedMemory(size);
	}
	SketchMemoryReservation(const SketchMemoryReservation &) = delete;
	SketchMemoryReservation &operator=(const SketchMemoryReservation &) = delete;

private:
	BufferManager &buffer_manager;
	const idx_t size;
};

struct ComputeTableStatsGlobalState : public GlobalSinkState {
	ComputeTableStatsGlobalState(ClientContext &context, idx_t column_count)
	    : memory(make_uniq<SketchMemoryReservation>(context, column_count)), sketches(column_count) {
	}

	mutex lock;
	//! Reserved before the sketches are made, and released with them once the file is written. The sketches of this
	//! state grow by what is merged into them.
	unique_ptr<SketchMemoryReservation> memory;
	//! One sketch for each column of the plan
	vector<IcebergThetaSketch> sketches;
	//! The path of the statistics file, once it is written and staged
	string statistics_file;
};

struct ComputeTableStatsLocalState : public LocalSinkState {
	ComputeTableStatsLocalState(ClientContext &context, idx_t column_count)
	    : memory(context, column_count), sketches(column_count) {
	}

	SketchMemoryReservation memory;
	vector<IcebergThetaSketch> sketches;
};

struct ComputeTableStatsGlobalSourceState : public GlobalSourceState {
	idx_t MaxThreads() override {
		return 1;
	}

	bool emitted = false;
};

//! Write the sketches to a Puffin file in the table's metadata location and return its entry for the table metadata
IcebergStatisticsFile WriteStatisticsFile(ClientContext &context, FileSystem &fs, const ComputeTableStatsPlan &plan,
                                          const vector<IcebergThetaSketch> &sketches, const string &path) {
	IcebergStatisticsFile result;
	result.snapshot_id = plan.snapshot_id;
	result.path = path;

	IcebergPuffinWriter writer(fs, path, context);
	writer.AddFileProperty("created-by", StringUtil::Format("DuckDB %s", DuckDB::LibraryVersion()));
	for (idx_t i = 0; i < plan.columns.size(); i++) {
		IcebergStatisticsBlob blob;
		blob.type = IcebergThetaSketch::BLOB_TYPE;
		blob.snapshot_id = result.snapshot_id;
		blob.sequence_number = plan.sequence_number;
		blob.fields.push_back(plan.columns[i].field_id);
		blob.properties[IcebergThetaSketch::NDV_PROPERTY] = std::to_string(sketches[i].GetDistinctCount());

		IcebergPuffinBlobMetadata blob_metadata;
		blob_metadata.type = blob.type;
		blob_metadata.fields = blob.fields;
		blob_metadata.snapshot_id = blob.snapshot_id;
		blob_metadata.sequence_number = blob.sequence_number;
		blob_metadata.properties = blob.properties;
		writer.WriteBlob(sketches[i].Serialize(), std::move(blob_metadata));
		result.blobs.push_back(std::move(blob));
	}
	result.file_size_in_bytes = NumericCast<int64_t>(writer.Finish());
	result.file_footer_size_in_bytes = NumericCast<int64_t>(writer.GetFooterSize());
	return result;
}

//! Remove a statistics file of this transaction that nothing refers to. A failure is logged and not raised: the
//! caller has a result or an error of its own.
void RemoveUnreferencedStatisticsFile(ClientContext &context, FileSystem &fs, const string &path) {
	try {
		fs.TryRemoveFile(path);
	} catch (std::exception &ex) {
		DUCKDB_LOG_DEBUG(context, "Failed to remove unreferenced statistics file '%s': %s", path, ex.what());
	}
}

//! Write the statistics file and stage its registration; the catalog learns of it when the transaction commits
string WriteAndStageStatistics(ClientContext &context, const ComputeTableStatsPlan &plan,
                               const vector<IcebergThetaSketch> &sketches) {
	auto &table_info = plan.table.get();
	auto &catalog = table_info.catalog;
	auto &transaction = IcebergTransaction::Get(context, catalog);

	auto &fs = FileSystem::GetFileSystem(context);
	//! Named as Iceberg's own writer names its statistics files: "<snapshot id>-<uuid>.stats"
	auto file_name = StringUtil::Format("%lld-%s.stats", plan.snapshot_id, UUID::ToString(UUID::GenerateRandomUUID()));
	auto path = fs.JoinPath(plan.metadata_path, file_name);
	//! The file an earlier call of this transaction staged for the same snapshot
	string replaced_path;
	try {
		//! The file is written before the transaction's lock is taken, so that calls of one statement do not wait for
		//! each other's writes
		auto statistics_file = WriteStatisticsFile(context, fs, plan, sketches, path);
		ApplyTableUpdate(table_info, transaction, [&](IcebergTable &table) {
			replaced_path = table.GetOrCreateTransactionData(transaction).TableSetStatistics(statistics_file);
			//! Mirror the staged update: a snapshot has one statistics file, and the new one replaces it
			auto &files = table.GetMetadataMutable().statistics;
			files.erase(std::remove_if(files.begin(), files.end(),
			                           [&](const IcebergStatisticsFile &file) {
				                           return file.snapshot_id == statistics_file.snapshot_id;
			                           }),
			            files.end());
			files.push_back(statistics_file);
		});
	} catch (...) {
		//! Nothing refers to the file; from here on the transaction's cleanup would not find it. The caller gets the
		//! error that stopped the call, not one of the cleanup.
		if (catalog.attach_options.remove_files_on_delete) {
			RemoveUnreferencedStatisticsFile(context, fs, path);
		}
		throw;
	}
	//! A snapshot has one statistics file, so this call's file took the place of the earlier one. That file was never
	//! committed and the transaction will not commit it any more, whether it commits or rolls back. When two calls
	//! of one statement analyse the same snapshot, the one that stages last is the one that stays.
	if (!replaced_path.empty() && catalog.attach_options.remove_files_on_delete) {
		RemoveUnreferencedStatisticsFile(context, fs, replaced_path);
	}
	return path;
}

} // namespace

LogicalComputeTableStats::LogicalComputeTableStats(idx_t bind_index_p, ComputeTableStatsPlan plan_p,
                                                   vector<unique_ptr<Expression>> columns)
    : LogicalExtensionOperator(std::move(columns)), bind_index(bind_index_p), plan(std::move(plan_p)) {
	SetEstimatedCardinality(1);
}

void LogicalComputeTableStats::ResolveTypes() {
	types = ComputeTableStatsResultTypes();
}

vector<ColumnBinding> LogicalComputeTableStats::GetColumnBindings() {
	return GenerateColumnBindings(TableIndex(bind_index), 1);
}

vector<TableIndex> LogicalComputeTableStats::GetTableIndex() const {
	return {TableIndex(bind_index)};
}

string LogicalComputeTableStats::GetName() const {
	return "ICEBERG_COMPUTE_TABLE_STATS";
}

PhysicalOperator &LogicalComputeTableStats::CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) {
	//! The expressions were resolved against the child, so each one is the position of a column in its chunks
	vector<idx_t> column_indexes;
	for (auto &expression : expressions) {
		column_indexes.push_back(expression->Cast<BoundReferenceExpression>().Index());
	}
	auto &result =
	    planner.Make<PhysicalComputeTableStats>(std::move(plan), std::move(column_indexes), estimated_cardinality);
	if (!children.empty()) {
		D_ASSERT(children.size() == 1);
		result.children.push_back(planner.CreatePlan(*children[0]));
	}
	return result;
}

PhysicalComputeTableStats::PhysicalComputeTableStats(PhysicalPlan &physical_plan, ComputeTableStatsPlan plan_p,
                                                     vector<idx_t> column_indexes_p, idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, ComputeTableStatsResultTypes(),
                       estimated_cardinality),
      plan(std::move(plan_p)), column_indexes(std::move(column_indexes_p)) {
}

unique_ptr<GlobalSinkState> PhysicalComputeTableStats::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<ComputeTableStatsGlobalState>(context, plan.columns.size());
}

unique_ptr<LocalSinkState> PhysicalComputeTableStats::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<ComputeTableStatsLocalState>(context.client, plan.columns.size());
}

SinkResultType PhysicalComputeTableStats::Sink(ExecutionContext &context, DataChunk &chunk,
                                               OperatorSinkInput &input) const {
	auto &state = input.local_state.Cast<ComputeTableStatsLocalState>();
	for (idx_t i = 0; i < column_indexes.size(); i++) {
		state.sketches[i].Update(chunk.data[column_indexes[i]]);
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType PhysicalComputeTableStats::Combine(ExecutionContext &context,
                                                         OperatorSinkCombineInput &input) const {
	auto &global_state = input.global_state.Cast<ComputeTableStatsGlobalState>();
	auto &local_state = input.local_state.Cast<ComputeTableStatsLocalState>();
	lock_guard<mutex> guard(global_state.lock);
	for (idx_t i = 0; i < local_state.sketches.size(); i++) {
		global_state.sketches[i].Merge(local_state.sketches[i]);
	}
	return SinkCombineResultType::FINISHED;
}

SinkFinalizeType PhysicalComputeTableStats::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                                     OperatorSinkFinalizeInput &input) const {
	auto &state = input.global_state.Cast<ComputeTableStatsGlobalState>();
	state.statistics_file = WriteAndStageStatistics(context, plan, state.sketches);
	//! Only the path is read from here on
	state.sketches.clear();
	state.memory.reset();
	return SinkFinalizeType::READY;
}

unique_ptr<GlobalSourceState> PhysicalComputeTableStats::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<ComputeTableStatsGlobalSourceState>();
}

SourceResultType PhysicalComputeTableStats::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                            OperatorSourceInput &input) const {
	auto &state = input.global_state.Cast<ComputeTableStatsGlobalSourceState>();
	//! A table without a snapshot has nothing to analyse: no child, no file and no row
	if (state.emitted || children.empty()) {
		return SourceResultType::FINISHED;
	}
	state.emitted = true;
	chunk.data[0].Append(Value(sink_state->Cast<ComputeTableStatsGlobalState>().statistics_file));
	return SourceResultType::FINISHED;
}

string PhysicalComputeTableStats::GetName() const {
	return "ICEBERG_COMPUTE_TABLE_STATS";
}

InsertionOrderPreservingMap<string> PhysicalComputeTableStats::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Table"] = plan.table_name.ToString();
	result["Columns"] = std::to_string(plan.columns.size());
	return result;
}

} // namespace duckdb
