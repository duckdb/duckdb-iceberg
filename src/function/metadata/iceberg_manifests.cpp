#include "iceberg_options.hpp"
#include "storage/metadata/iceberg_snapshot_selection.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "storage/statistics/iceberg_bounds.hpp"
#include "planning/snapshot/iceberg_snapshot_lookup.hpp"
#include "catalog/iceberg_catalog_lookup.hpp"
#include "common/iceberg_location.hpp"
#include "storage/metadata/avro/iceberg_manifest_list_reader.hpp"
#include "planning/metadata_io/manifest_list/iceberg_manifest_list_scan.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/function/table_function_input.hpp"

#include "function/iceberg_functions.hpp"
#include "common/iceberg_utils.hpp"
#include "planning/pruning/iceberg_predicate_stats.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "storage/metadata/parquet/parquet_manifest_reader.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"

namespace duckdb {

namespace {

struct ManifestRow {
	string path;
	string file_format;
	optional<int64_t> length;
	optional<IcebergManifestContentType> content;
	optional<int32_t> spec_id;
	optional<int64_t> added_snapshot_id;
	IcebergManifestCounts counts;
	optional<int32_t> modified_files_count;
	optional<int32_t> replaced_files_count;
	optional<int64_t> modified_rows_count;
	optional<int64_t> replaced_rows_count;
	Value partition_summaries;
};

struct IcebergManifestsBindData : public TableFunctionData {
	vector<ManifestRow> rows;
};

struct IcebergManifestsGlobalState : public GlobalTableFunctionState {
public:
	static unique_ptr<GlobalTableFunctionState> Init(ClientContext &context, TableFunctionInitInput &input) {
		return make_uniq<IcebergManifestsGlobalState>();
	}

	idx_t manifest_idx = 0;
};

static LogicalType PartitionSummaryType() {
	child_list_t<LogicalType> children;
	children.emplace_back("contains_null", LogicalType::BOOLEAN);
	children.emplace_back("contains_nan", LogicalType::BOOLEAN);
	children.emplace_back("lower_bound", LogicalType::VARCHAR);
	children.emplace_back("upper_bound", LogicalType::VARCHAR);
	return LogicalType::STRUCT(std::move(children));
}

static Value BoundToString(const IcebergTransform &transform, const optional<Value> &bound) {
	if (!bound || bound->IsNull()) {
		return Value(LogicalType::VARCHAR);
	}
	return Value(transform.PartitionValueToString(*bound));
}

static Value GetPartitionSummaries(ClientContext &context, const IcebergTableMetadata &metadata,
                                   const IcebergTableSchema &schema, const IcebergManifestFile &manifest) {
	auto spec_it = metadata.partition_specs.find(manifest.partition_spec_id);
	if (spec_it == metadata.partition_specs.end()) {
		throw InvalidConfigurationException(
		    "Manifest refers to partition spec %d, which is not in the table's partition-specs",
		    manifest.partition_spec_id);
	}
	auto &partition_spec = spec_it->second;
	auto &source_to_column_id = schema.GetSourceIdMap();

	vector<Value> summaries;
	auto &field_summaries = manifest.partitions.field_summary;
	for (idx_t i = 0; i < field_summaries.size() && i < partition_spec.fields.size(); i++) {
		auto &field_summary = field_summaries[i];
		auto &field = partition_spec.fields[i];

		Value lower_bound(LogicalType::VARCHAR);
		Value upper_bound(LogicalType::VARCHAR);
		//! The source column may have been dropped from the schema, then the bounds are left NULL
		auto source_it = source_to_column_id.find(field.source_id);
		if (source_it != source_to_column_id.end()) {
			auto &column = IcebergTableSchema::GetFromColumnIndex(schema.columns, source_it->second, 0);
			auto result_type = field.transform.GetSerializedType(column.type);
			auto stats = IcebergBounds::DeserializeBounds(context, field_summary.lower_bound, field_summary.upper_bound,
			                                              column.name, result_type);
			lower_bound = BoundToString(field.transform, stats.lower_bound);
			upper_bound = BoundToString(field.transform, stats.upper_bound);
		}

		child_list_t<Value> children;
		children.emplace_back("contains_null", Value::BOOLEAN(field_summary.contains_null));
		children.emplace_back("contains_nan", field_summary.contains_nan ? Value::BOOLEAN(*field_summary.contains_nan)
		                                                                 : Value(LogicalType::BOOLEAN));
		children.emplace_back("lower_bound", std::move(lower_bound));
		children.emplace_back("upper_bound", std::move(upper_bound));
		summaries.push_back(Value::STRUCT(std::move(children)));
	}
	return Value::LIST(PartitionSummaryType(), std::move(summaries));
}

static void ReadAvroDescriptors(ClientContext &context, const IcebergResolvedMetadata &table,
                                const IcebergSnapshotScanInfo &snapshot, const IcebergOptions &options,
                                vector<ManifestRow> &rows) {
	vector<IcebergManifestListEntry> manifests;
	if (!snapshot.snapshot->manifests.empty()) {
		// V1 inline paths have no descriptors. The manifest header supplies the partition spec.
		manifests = IcebergManifestListScan::Load(table.table_location, *table.metadata, snapshot, context, options,
		                                          table.file_secret)
		                ->TakeManifestListEntries();
	} else {
		manifest_list::LoadManifestFiles(snapshot, *table.metadata, context, manifests, table.file_secret,
		                                 options.allow_moved_paths ? &table.table_location : nullptr);
	}
	auto &schema = table.metadata->GetSchemaFromId(snapshot.schema_id);
	for (auto &entry : manifests) {
		auto &file = entry.GetFile();
		auto &row = rows.emplace_back();
		row.path = file.manifest_path;
		row.file_format = "AVRO";
		row.length = file.manifest_length;
		row.content = file.content;
		row.spec_id = file.partition_spec_id;
		row.added_snapshot_id = file.added_snapshot_id;
		if (file.counts) {
			row.counts = *file.counts;
		}
		row.partition_summaries = GetPartitionSummaries(context, *table.metadata, schema, file);
	}
}

static void AppendReference(vector<ManifestRow> &rows, const string &table_location, const IcebergManifestRef &ref,
                            IcebergManifestContentType content) {
	if (!ref.tracking.IsLive()) {
		return;
	}
	auto &row = rows.emplace_back();
	row.path = IcebergLocation::ResolveTableRelativeLocation(table_location, ref.location);
	row.file_format = StringUtil::Upper(ref.file_format);
	row.length = ref.file_size_in_bytes;
	row.content = content;
	row.spec_id = ref.spec_id;
	row.added_snapshot_id = ref.tracking.snapshot_id;

	auto &info = ref.manifest_info;
	row.counts.added_files_count = info.added_files_count;
	row.counts.existing_files_count = info.existing_files_count;
	row.counts.deleted_files_count = info.deleted_files_count;
	row.modified_files_count = info.modified_files_count;
	row.replaced_files_count = info.replaced_files_count;
	row.counts.added_rows_count = info.added_rows_count;
	row.counts.existing_rows_count = info.existing_rows_count;
	row.counts.deleted_rows_count = info.deleted_rows_count;
	row.modified_rows_count = info.modified_rows_count;
	row.replaced_rows_count = info.replaced_rows_count;
}

static void ReadRootDescriptors(ClientContext &context, const IcebergResolvedMetadata &table,
                                const IcebergRootManifestRef &root, vector<ManifestRow> &rows) {
	auto file = ParquetManifestReader::ResolveRootFile(table.table_location, root, table.file_secret);
	ParquetManifestReader reader(context, file);
	table.metadata->GetSchemaFromId(reader.header.schema_id);
	auto &row = rows.emplace_back();
	row.path = file.path;
	row.file_format = "PARQUET";
	row.length = root.size_in_bytes;

	vector<IcebergTrackedFile> entries;
	while (reader.ReadRootChunk(entries)) {
		for (auto &entry : entries) {
			if (auto data = std::get_if<IcebergDataManifestRef>(&entry)) {
				AppendReference(rows, table.table_location, *data, IcebergManifestContentType::DATA);
			} else if (auto deletes = std::get_if<IcebergDeleteManifestRef>(&entry)) {
				AppendReference(rows, table.table_location, *deletes, IcebergManifestContentType::DELETE);
			}
		}
	}
}

static unique_ptr<FunctionData> IcebergManifestsBind(ClientContext &context, TableFunctionBindInput &input,
                                                     vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto bind_data = make_uniq<IcebergManifestsBindData>();

	IcebergOptions options(input.named_parameters);
	auto input_string = input.inputs[0].ToString();
	auto resolved_metadata = IcebergCatalogLookup::ResolveTableMetadata(context, input_string, options);

	auto snapshot = ResolveIcebergSnapshot(*resolved_metadata.metadata, *options.snapshot_lookup);
	if (snapshot.HasRootManifest()) {
		ReadRootDescriptors(context, resolved_metadata, *snapshot.snapshot->root_manifest, bind_data->rows);
	} else if (snapshot.snapshot) {
		ReadAvroDescriptors(context, resolved_metadata, snapshot, options, bind_data->rows);
	}

	names.emplace_back("content");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("path");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("length");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("partition_spec_id");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("added_snapshot_id");
	return_types.emplace_back(LogicalType::BIGINT);

	names.emplace_back("added_data_files_count");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("existing_data_files_count");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("deleted_data_files_count");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("added_delete_files_count");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("existing_delete_files_count");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("deleted_delete_files_count");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("partition_summaries");
	return_types.emplace_back(LogicalType::LIST(PartitionSummaryType()));

	names.emplace_back("manifest_kind");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("file_format");
	return_types.emplace_back(LogicalType::VARCHAR);

	names.emplace_back("modified_files_count");
	return_types.emplace_back(LogicalType::INTEGER);

	names.emplace_back("replaced_files_count");
	return_types.emplace_back(LogicalType::INTEGER);

	for (auto name : {"added_rows_count", "existing_rows_count", "deleted_rows_count", "modified_rows_count",
	                  "replaced_rows_count"}) {
		names.emplace_back(name);
		return_types.emplace_back(LogicalType::BIGINT);
	}

	return std::move(bind_data);
}

template <class T>
static Value OptionalNumber(const optional<T> &number) {
	return number ? Value::CreateValue(*number) : Value();
}

static Value FileCount(const ManifestRow &row, const optional<idx_t> &count, IcebergManifestContentType content) {
	if (row.content && *row.content != content) {
		return Value::INTEGER(0);
	}
	return count ? Value::INTEGER(NumericCast<int32_t>(*count)) : Value();
}

static void IcebergManifestsFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &rows = data.bind_data->Cast<IcebergManifestsBindData>().rows;
	auto &index = data.global_state->Cast<IcebergManifestsGlobalState>().manifest_idx;
	idx_t out = 0;
	while (index < rows.size() && out < STANDARD_VECTOR_SIZE) {
		auto &row = rows[index++];
		idx_t col = 0;
		output.SetValue(col++, out, row.content ? Value::INTEGER(static_cast<int32_t>(*row.content)) : Value());
		output.SetValue(col++, out, Value(row.path));
		output.SetValue(col++, out, OptionalNumber(row.length));
		output.SetValue(col++, out, OptionalNumber(row.spec_id));
		output.SetValue(col++, out, OptionalNumber(row.added_snapshot_id));
		for (auto content : {IcebergManifestContentType::DATA, IcebergManifestContentType::DELETE}) {
			output.SetValue(col++, out, FileCount(row, row.counts.added_files_count, content));
			output.SetValue(col++, out, FileCount(row, row.counts.existing_files_count, content));
			output.SetValue(col++, out, FileCount(row, row.counts.deleted_files_count, content));
		}
		output.SetValue(col++, out, row.partition_summaries);
		output.SetValue(col++, out, Value(row.content ? IcebergManifestContentTypeToString(*row.content) : "ROOT"));
		output.SetValue(col++, out, Value(row.file_format));
		output.SetValue(col++, out, OptionalNumber(row.modified_files_count));
		output.SetValue(col++, out, OptionalNumber(row.replaced_files_count));
		output.SetValue(col++, out, OptionalNumber(row.counts.added_rows_count));
		output.SetValue(col++, out, OptionalNumber(row.counts.existing_rows_count));
		output.SetValue(col++, out, OptionalNumber(row.counts.deleted_rows_count));
		output.SetValue(col++, out, OptionalNumber(row.modified_rows_count));
		output.SetValue(col++, out, OptionalNumber(row.replaced_rows_count));
		out++;
	}
	output.SetChildCardinality(out);
}

} // namespace

TableFunctionSet IcebergFunctions::GetIcebergManifestsFunction() {
	TableFunctionSet function_set("iceberg_manifests");
	TableFunction table_function(FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR),
	                             IcebergManifestsFunction, IcebergManifestsBind, IcebergManifestsGlobalState::Init);

	table_function.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("allow_moved_paths", LogicalType::BOOLEAN)
		    .Add("metadata_compression_codec", LogicalType::VARCHAR)
		    .Add("version", LogicalType::ANY)
		    .Add("version_name_format", LogicalType::VARCHAR)
		    .Add("snapshot_from_timestamp", LogicalType::ANY)
		    .Add("snapshot_from_id", LogicalType::UBIGINT);
	});
	function_set.AddFunction(table_function);
	return function_set;
}

} // namespace duckdb
