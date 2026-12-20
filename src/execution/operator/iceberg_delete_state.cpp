#include "execution/operator/iceberg_delete_state.hpp"

#include "catalog/catalog_entry/table/iceberg_table.hpp"
#include "catalog/transaction/iceberg_transaction.hpp"
#include "catalog/transaction/iceberg_transaction_update.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/parallel/executor_task.hpp"
#include "storage/metadata/iceberg_puffin_io.hpp"
#include "execution/operator/iceberg_merge_delete_collector.hpp"
#include "execution/scan/iceberg_multi_file_list.hpp"

namespace duckdb {

IcebergDeleteState::IcebergDeleteState(ClientContext &context, const IcebergDeleteAction &action) : action(action) {
	if (action.merge_delete_action_index.IsValid()) {
		auto &table = action.table;
		auto &transaction = IcebergTransaction::Get(context, table.catalog);
		merge_deletes = table.table_info.GetOrCreateTransactionData(transaction)
		                    .GetMergeDeleteCollector(context, action.merge_delete_action_count);
	}
}

void IcebergDeleteState::Append(ClientContext &context, IcebergDeleteLocalState &local_state, DataChunk &chunk,
                                idx_t filename_column, idx_t position_column) {
	if (action.copy_on_write_merge_rows) {
		//! A copy-on-write MERGE: the rewrite that runs after it drops these rows
		if (!local_state.merge_rows) {
			local_state.merge_rows = make_uniq<IcebergCopyOnWriteMergeRowsLocalState>(
			    context, action.copy_on_write_merge_rows->positions.Types());
		}
		action.copy_on_write_merge_rows->Append(*local_state.merge_rows, chunk, filename_column, position_column);
		return;
	}

	auto &file_name_vector = chunk.data[filename_column];
	auto &file_row_number = chunk.data[position_column];

	UnifiedVectorFormat row_data;
	file_row_number.ToUnifiedFormat(row_data);
	auto file_row_data = UnifiedVectorFormat::GetData<int64_t>(row_data);

	UnifiedVectorFormat file_name_vdata;
	file_name_vector.ToUnifiedFormat(file_name_vdata);
	auto file_name_data = UnifiedVectorFormat::GetData<string_t>(file_name_vdata);
	string_t current_file;
	optional_ptr<vector<idx_t>> positions;
	for (idx_t i = 0; i < chunk.size(); i++) {
		auto row_idx = row_data.sel->get_index(i);
		auto file_name_idx = file_name_vdata.sel->get_index(i);
		if (!file_name_vdata.validity.RowIsValid(file_name_idx)) {
			throw InternalException("Filename cannot be NULL!");
		}
		const auto &filename = file_name_data[file_name_idx];
		if (!positions || filename != current_file) {
			positions = local_state.pending.rows_by_file[filename.GetString()];
			current_file = filename;
		}
		positions->push_back(file_row_data[row_idx]);
	}
}

void IcebergDeleteState::Combine(IcebergDeleteLocalState &local) {
	if (local.merge_rows) {
		action.copy_on_write_merge_rows->Combine(*local.merge_rows);
	} else {
		lock_guard<mutex> guard(lock);
		pending_deletes.Merge(std::move(local.pending));
	}
}

IcebergPendingDeletes IcebergDeleteState::TakePendingDeletes() {
	// All threads have combined. Only the final MERGE action receives positions to materialize.
	auto pending = std::move(pending_deletes);
	if (merge_deletes) {
		auto merged = merge_deletes->CompleteAction(action.merge_delete_action_index.GetIndex(), std::move(pending));
		return merged ? std::move(*merged) : IcebergPendingDeletes();
	}
	return pending;
}

namespace {

idx_t DeleteTargetFileSize(const IcebergTableMetadata &metadata) {
	auto &properties = metadata.GetTableProperties();
	auto entry = properties.find(WRITE_DELETE_TARGET_FILE_SIZE_BYTES);
	if (entry == properties.end()) {
		return 64ULL * 1024 * 1024;
	}
	int64_t size;
	if (!TryCast::Operation<string_t, int64_t>(string_t(entry->second), size, true) || size <= 0) {
		throw InvalidInputException("Iceberg: '%s' must be a positive integer number of bytes, got '%s'",
		                            WRITE_DELETE_TARGET_FILE_SIZE_BYTES, entry->second);
	}
	return static_cast<idx_t>(size);
}

class IcebergStageDeletesEvent : public IcebergDeleteCompletionEvent {
public:
	IcebergStageDeletesEvent(Pipeline &pipeline, const IcebergDeleteAction &action)
	    : IcebergDeleteCompletionEvent(pipeline), action(action) {
	}

	void Schedule() override {
		auto &context = GetClientContext();
		auto &transaction = IcebergTransaction::Get(context, action.table.catalog);
		ApplyTableUpdate(
		    context, action.table.table_info, transaction,
		    [&](IcebergTable &tbl) {
			    auto &data = tbl.GetOrCreateTransactionData(transaction);
			    data.AddDeleteSnapshot(context, std::move(result.entries), std::move(result.altered_manifests),
			                           action.merge_delete_action_index.IsValid() ? IcebergSnapshotSource::MERGE
			                                                                      : IcebergSnapshotSource::DELETE,
			                           std::move(result.updated_leaves));
		    },
		    MAX_ICEBERG_DELETE_VERSION);
	}

private:
	const IcebergDeleteAction &action;
};

//! Each write task owns one size-bounded Puffin file.
class IcebergDeletionVectorWriteTask : public ExecutorTask {
public:
	IcebergDeletionVectorWriteTask(Executor &executor, shared_ptr<Event> event,
	                               vector<reference<IcebergDeleteFileWrite>> inputs)
	    : ExecutorTask(executor, std::move(event)), inputs(std::move(inputs)) {
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		auto &context = event->GetClientContext();
		context.InterruptCheck();
		IcebergDeleteWriter::WriteDeletionVectors(context, inputs);
		event->FinishTask();
		return TaskExecutionResult::TASK_FINISHED;
	}

	string TaskType() const override {
		return "IcebergDeletionVectorWriteTask";
	}

private:
	vector<reference<IcebergDeleteFileWrite>> inputs;
};

class IcebergDeletionVectorWriteEvent : public BasePipelineEvent {
public:
	IcebergDeletionVectorWriteEvent(Pipeline &pipeline, IcebergDeleteWriteResult &result,
	                                vector<IcebergDeleteFileWrite> writes, idx_t target_file_size)
	    : BasePipelineEvent(pipeline), result(result), writes(std::move(writes)), target_file_size(target_file_size) {
	}

	void Schedule() override {
		// DVs are always per data file. Unlike v2 position deletes, write.delete.granularity does not
		// constrain their containers: the v3 spec permits Puffin files to span partitions and specs.
		vector<shared_ptr<Task>> tasks;
		vector<reference<IcebergDeleteFileWrite>> inputs;
		IcebergPuffinFileLayout layout;
		for (auto &write : writes) {
			auto next_layout = layout;
			auto metadata = IcebergDeleteWriter::VectorMetadata(write.entry.data_file);
			auto size = next_layout.AddBlob(write.deletion_vector.size(), metadata);
			if (!inputs.empty() && size > target_file_size) {
				tasks.push_back(
				    make_shared_ptr<IcebergDeletionVectorWriteTask>(executor, shared_from_this(), std::move(inputs)));
				inputs = vector<reference<IcebergDeleteFileWrite>>();
				next_layout = IcebergPuffinFileLayout();
				next_layout.AddBlob(write.deletion_vector.size(), std::move(metadata));
			}
			// An oversized vector must stay intact: a data file can only have one live DV.
			inputs.push_back(write);
			layout = next_layout;
		}
		tasks.push_back(
		    make_shared_ptr<IcebergDeletionVectorWriteTask>(executor, shared_from_this(), std::move(inputs)));
		SetTasks(std::move(tasks));
	}

	void FinishEvent() override {
		for (auto &write : writes) {
			result.Add(std::move(write));
		}
	}

private:
	IcebergDeleteWriteResult &result;
	vector<IcebergDeleteFileWrite> writes;
	idx_t target_file_size;
};

//! Merge old deletes and serialize each vector in parallel before packing by actual encoded size.
class IcebergDeleteFileMaterializeTask : public ExecutorTask {
public:
	IcebergDeleteFileMaterializeTask(Executor &executor, shared_ptr<Event> event, const IcebergDeleteAction &action,
	                                 const string &filename, vector<idx_t> &deleted_rows, IcebergDeleteFileWrite &out,
	                                 optional_ptr<atomic<idx_t>> standalone_delete_count)
	    : ExecutorTask(executor, std::move(event)), action(action), filename(filename), deleted_rows(deleted_rows),
	      out(out), standalone_delete_count(standalone_delete_count) {
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		auto &context = event->GetClientContext();
		context.InterruptCheck();
		set<idx_t> positions(deleted_rows.begin(), deleted_rows.end());
		if (standalone_delete_count) {
			*standalone_delete_count += positions.size();
		} else if (positions.size() != deleted_rows.size()) {
			throw NotImplementedException("The same row was updated multiple times - this is not (yet) supported in "
			                              "Iceberg. Eliminate duplicate matches prior to running the UPDATE");
		}
		deleted_rows = vector<idx_t>();
		out = IcebergDeleteWriter::Materialize(context, action.table.table_info.GetMetadata(), *action.multi_file_list,
		                                       filename, std::move(positions));
		event->FinishTask();
		return TaskExecutionResult::TASK_FINISHED;
	}

	string TaskType() const override {
		return "IcebergDeleteFileMaterializeTask";
	}

private:
	const IcebergDeleteAction &action;
	const string &filename;
	vector<idx_t> &deleted_rows;
	IcebergDeleteFileWrite &out;
	optional_ptr<atomic<idx_t>> standalone_delete_count;
};

class IcebergDeleteFileMaterializeEvent : public BasePipelineEvent {
public:
	IcebergDeleteFileMaterializeEvent(Pipeline &pipeline, const IcebergDeleteAction &action,
	                                  IcebergDeleteWriteResult &result, IcebergPendingDeletes pending_deletes,
	                                  optional_ptr<atomic<idx_t>> delete_count)
	    : BasePipelineEvent(pipeline), action(action), result(result), pending_deletes(std::move(pending_deletes)),
	      writes(this->pending_deletes.rows_by_file.size()), delete_count(delete_count) {
	}

	void Schedule() override {
		if (action.table.table_info.GetMetadata().iceberg_version >= 3) {
			target_file_size = DeleteTargetFileSize(action.table.table_info.GetMetadata());
		}
		vector<shared_ptr<Task>> tasks;
		idx_t index = 0;
		for (auto &entry : pending_deletes.rows_by_file) {
			tasks.push_back(make_shared_ptr<IcebergDeleteFileMaterializeTask>(
			    executor, shared_from_this(), action, entry.first, entry.second, writes[index++], delete_count));
		}
		SetTasks(std::move(tasks));
	}

	void FinishEvent() override {
		if (action.table.table_info.GetMetadata().iceberg_version >= 3) {
			InsertEvent(make_shared_ptr<IcebergDeletionVectorWriteEvent>(*pipeline, result, std::move(writes),
			                                                             target_file_size));
		} else {
			for (auto &write : writes) {
				result.Add(std::move(write));
			}
		}
	}

private:
	const IcebergDeleteAction &action;
	IcebergDeleteWriteResult &result;
	IcebergPendingDeletes pending_deletes;
	vector<IcebergDeleteFileWrite> writes;
	optional_ptr<atomic<idx_t>> delete_count;
	idx_t target_file_size = 0;
};

} // namespace

void IcebergDeleteState::Materialize(Pipeline &pipeline, Event &event,
                                     shared_ptr<IcebergDeleteCompletionEvent> completion,
                                     optional_ptr<atomic<idx_t>> standalone_delete_count) {
	if (action.copy_on_write_merge_rows) {
		// The survivor rewrite consumes the collected positions.
		return;
	}
	if (!action.equality_predicates.empty()) {
		completion->result = IcebergDeleteWriter::WriteEqualityDelete(
		    event.GetClientContext(), action.table.table_info.GetMetadata(), action.equality_predicates);
		event.InsertEvent(std::move(completion));
		return;
	}
	auto pending = TakePendingDeletes();
	if (pending.IsEmpty()) {
		return;
	}
	if (!action.multi_file_list) {
		throw InternalException("Iceberg delete positions have no target scan");
	}
	auto write = make_shared_ptr<IcebergDeleteFileMaterializeEvent>(pipeline, action, completion->result,
	                                                                std::move(pending), standalone_delete_count);
	event.InsertEvent(write);
	write->InsertEvent(std::move(completion));
}

void IcebergDeleteState::FinishDelete(Pipeline &pipeline, Event &event,
                                      optional_ptr<atomic<idx_t>> standalone_delete_count) {
	Materialize(pipeline, event, make_shared_ptr<IcebergStageDeletesEvent>(pipeline, action), standalone_delete_count);
}

} // namespace duckdb
