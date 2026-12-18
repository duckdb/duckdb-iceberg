#include "execution/operator/iceberg_file_rewrite.hpp"

#include "duckdb/parallel/meta_pipeline.hpp"
#include "duckdb/parallel/pipeline.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/iceberg_catalog.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "execution/operator/copy/iceberg_copy_to_file.hpp"
#include "execution/operator/iceberg_written_files.hpp"
#include "iceberg_logging.hpp"

namespace duckdb {

IcebergFileRewriteGlobalState::IcebergFileRewriteGlobalState(ClientContext &context, IcebergTable &table_info)
    : IcebergCopyResultState(context, table_info.catalog.GetBackend().Capabilities().delete_written_files),
      table_info(table_info) {
}

IcebergFileRewrite::IcebergFileRewrite(PhysicalPlan &physical_plan, vector<LogicalType> types,
                                       idx_t estimated_cardinality, IcebergWriteOperation write_operation)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, std::move(types), estimated_cardinality),
      write_operation(write_operation) {
}

void IcebergFileRewrite::PlanCopy(ClientContext &context, PhysicalPlanGenerator &planner,
                                  const IcebergTableMetadata &metadata, PhysicalOperator &rows,
                                  optional_idx target_file_size, IcebergCopyVirtualColumns virtual_columns) {
	IcebergCopyInput copy_input(context, metadata, metadata.GetLatestSchema());
	copy_input.virtual_columns = virtual_columns;
	auto &copy = IcebergCopyToFile::Plan(context, planner, copy_input, &rows);
	if (target_file_size.IsValid()) {
		copy.file_size_bytes = target_file_size;
		//! Files rotate at row-group boundaries, so a row group must not exceed the requested target.
		if (copy.batch_size_bytes.IsValid() && copy.batch_size_bytes.GetIndex() > target_file_size.GetIndex()) {
			copy.batch_size_bytes = target_file_size;
		}
	}
	children.push_back(copy);
}

void IcebergFileRewrite::BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) {
	if (children.empty()) {
		PhysicalOperator::BuildPipelines(current, meta_pipeline);
		return;
	}
	D_ASSERT(children.size() == 1);

	op_state.reset();
	//! Initialize before building the COPY pipeline so callers can validate the table before writing files.
	sink_state = GetGlobalSinkState(current.GetClientContext());
	auto &state = meta_pipeline.GetState();
	state.SetPipelineSource(current, *this);
	auto &child_meta_pipeline = meta_pipeline.CreateChildMetaPipeline(current, *this);
	child_meta_pipeline.Build(children[0].get());
}

SinkResultType IcebergFileRewrite::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &state = input.global_state.Cast<IcebergFileRewriteGlobalState>();
	//! Record all produced paths before interpreting statistics, which can itself fail.
	state.RecordProducedPaths(chunk);
	state.AddFiles(chunk, state.table_info.name, state.table_info.GetMetadata());
	return SinkResultType::NEED_MORE_INPUT;
}

SinkFinalizeType IcebergFileRewrite::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                              OperatorSinkFinalizeInput &input) const {
	auto &state = input.global_state.Cast<IcebergFileRewriteGlobalState>();
	auto new_entries = state.TakeEntries();
	state.added_data_files = new_entries.size();
	auto rewrite = GetRewriteInput(state);
	if (rewrite.replaced_files.empty()) {
		if (!new_entries.empty()) {
			throw InternalException("Iceberg file rewrite produced files without replacing any input files");
		}
		state.MarkStaged();
		return SinkFinalizeType::READY;
	}

	if (rewrite.data_sequence_number) {
		for (auto &entry : new_entries) {
			entry.SetSequenceNumber(*rewrite.data_sequence_number);
		}
	}
	IcebergManifestDeletes replaced_files;
	for (auto &file : rewrite.replaced_files) {
		replaced_files.InvalidateFile(file);
	}

	auto &transaction = IcebergTransaction::Get(context, state.table_info.catalog);
	auto files = IcebergWrittenFiles::Collect(new_entries);
	//! ApplyTableUpdate runs the rewrite operators of one statement one at a time
	ApplyTableUpdate(context, state.table_info, transaction, [&](IcebergTable &table) {
		auto &transaction_data = table.GetOrCreateTransactionData(transaction);
		StageRewrite(context, transaction_data, state, rewrite.operation, std::move(new_entries),
		             std::move(replaced_files));
	});
	state.MarkStaged();
	IcebergWrittenFiles::Record(context, state.table_info, write_operation, files);
	return SinkFinalizeType::READY;
}

void IcebergFileRewrite::StageRewrite(ClientContext &context, IcebergTransactionData &transaction_data,
                                      const IcebergFileRewriteGlobalState &state,
                                      IcebergSnapshotOperationType operation,
                                      vector<IcebergManifestEntry> &&new_entries,
                                      IcebergManifestDeletes &&replaced_files) const {
	if (operation == IcebergSnapshotOperationType::DELETE) {
		if (!new_entries.empty()) {
			throw InternalException("A file-removal-only rewrite cannot add data files");
		}
		transaction_data.AddDeleteSnapshot(context, partitioned_manifest_entry_map_t(), std::move(replaced_files));
	} else {
		transaction_data.AddSnapshot(context, operation, std::move(new_entries), std::move(replaced_files));
	}
}

string IcebergFileRewrite::GetName() const {
	return "ICEBERG_FILE_REWRITE";
}

} // namespace duckdb
