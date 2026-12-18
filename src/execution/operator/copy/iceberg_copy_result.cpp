#include "execution/operator/copy/iceberg_copy_result.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"

#include "execution/operator/copy/iceberg_copy_options.hpp"
#include "iceberg_logging.hpp"
#include "storage/statistics/iceberg_data_file_stats.hpp"

namespace duckdb {

IcebergCopyResultState::IcebergCopyResultState(ClientContext &context, bool cleanup_enabled)
    : context(context), cleanup_enabled(cleanup_enabled) {
}

IcebergCopyResultState::~IcebergCopyResultState() { // NOLINT: allow internal exceptions
	if (staged || !cleanup_enabled || produced_paths.empty()) {
		return;
	}
	auto &fs = FileSystem::GetFileSystem(context);
	for (auto &path : produced_paths) {
		try {
			fs.TryRemoveFile(path);
		} catch (...) {
			DUCKDB_LOG_DEBUG(context, "Failed to clean up unstaged output file '%s'", path);
		}
	}
}

void IcebergCopyResultState::RecordProducedPaths(DataChunk &chunk) {
	lock_guard<mutex> guard(lock);
	for (idx_t row = 0; row < chunk.size(); row++) {
		auto path = chunk.GetValue(0, row).GetValue<string>();
		if (path.empty()) {
			throw InternalException("Iceberg write: COPY returned an empty file path");
		}
		produced_paths.push_back(std::move(path));
	}
}

void IcebergCopyResultState::AddFiles(DataChunk &chunk, const string &table_name,
                                      const IcebergTableMetadata &table_metadata) {
	lock_guard<mutex> guard(lock);
	for (idx_t r = 0; r < chunk.size(); r++) {
		IcebergManifestEntry manifest_entry;
		manifest_entry.status = IcebergManifestEntryStatusType::ADDED;

		// returned chunk has data as defined in
		// GetCopyFunctionReturnLogicalTypes(CopyFunctionReturnType::WRITTEN_FILE_STATISTICS)
		auto &data_file = manifest_entry.data_file;
		data_file.file_path = chunk.GetValue(0, r).GetValue<string>();
		data_file.record_count = static_cast<int64_t>(chunk.GetValue(1, r).GetValue<idx_t>());
		data_file.file_size_in_bytes = static_cast<int64_t>(chunk.GetValue(2, r).GetValue<idx_t>());
		data_file.content = IcebergManifestEntryContentType::DATA;
		data_file.file_format = "parquet";

		auto column_stats = chunk.GetValue(4, r);
		auto partition_values = chunk.GetValue(5, r);

		auto &ic_schema = table_metadata.GetLatestSchema();
		const auto &spec = table_metadata.GetLatestPartitionSpec();
		const bool direct = IcebergCopyOptions::CanWriteIdentityPartitionsDirectly(spec, ic_schema);
		case_insensitive_map_t<Value> copy_values;
		if (!partition_values.IsNull()) {
			for (auto &entry : MapValue::GetChildren(partition_values)) {
				auto &pair = StructValue::GetChildren(entry);
				copy_values.emplace(StringValue::Get(pair[0]), pair[1]);
			}
		}
		for (auto &field : spec.fields) {
			// COPY omits void keys. Their slots in the Iceberg partition tuple are always null.
			IcebergPartitionInfo info {field.partition_field_id, Value()};
			if (field.transform.Type() != IcebergTransformType::VOID_TRANSFORM) {
				// Direct identity partitions use the written column name. Computed keys use the partition label.
				auto &name =
				    direct ? ic_schema.GetColumnByFieldId(field.source_id).name : field.GetPartitionSpecFieldName();
				auto &text = copy_values.at(name);
				auto &source_type = ic_schema.GetColumnTypeFromFieldId(field.source_id);
				// Decode COPY's text in the write schema. After FLOAT -> DOUBLE, for example, parsing "0.1"
				// as DOUBLE would give a different value than widening the FLOAT that was written.
				auto bounds_type = field.transform.GetBoundsType(source_type);
				info.value = text.DefaultTryCastAs(bounds_type, nullptr, true).value_or(text);
			}
			data_file.partition_info.push_back(std::move(info));
		}
		// Partitioning alone does not imply sorted data. Only advertise the explicit sort order
		// enforced by the physical order operator or the partitioned copy writer.
		if (table_metadata.HasSortOrder()) {
			auto &sort_order = table_metadata.GetLatestSortOrder();
			if (sort_order.IsSorted()) {
				data_file.sort_order_id = sort_order.sort_order_id;
			}
		}

		IcebergDataFileStats::PopulateFromReturnStats(context, data_file, column_stats, table_metadata, table_name);
		DUCKDB_LOG(context, IcebergLogType,
		           "Iceberg INSERT, wrote data_file '%s', record_count=%lld, file_size=%lld bytes", data_file.file_path,
		           data_file.record_count, data_file.file_size_in_bytes);

		row_count += data_file.record_count;
		written_files.push_back(std::move(manifest_entry));
	}
}

vector<IcebergManifestEntry> IcebergCopyResultState::TakeEntries() {
	lock_guard<mutex> guard(lock);
	return std::move(written_files);
}

} // namespace duckdb
