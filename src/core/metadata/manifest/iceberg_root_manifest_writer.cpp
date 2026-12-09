#include "core/metadata/manifest/iceberg_root_manifest_writer.hpp"

#include "common/iceberg_utils.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "iceberg_options.hpp"
#include "planning/metadata_io/parquet/parquet_manifest_reader.hpp"

namespace duckdb {
namespace {

using Column = MultiFileColumnDefinition;
using namespace tracked_file;

Column Field(const string &name, int32_t id, LogicalType type) {
	Column result(name, std::move(type));
	result.identifier = Value::INTEGER(id);
	return result;
}

Column Struct(const string &name, int32_t id, vector<Column> fields) {
	child_list_t<LogicalType> types;
	for (auto &field : fields) {
		types.emplace_back(field.name, field.type);
	}
	auto column = Field(name, id, LogicalType::STRUCT(std::move(types)));
	column.children = std::move(fields);
	return column;
}

Value FieldIds(const Column &field) {
	if (field.children.empty()) {
		return field.identifier;
	}
	child_list_t<Value> children {{"__duckdb_field_id", field.identifier}};
	for (const auto &child : field.children) {
		children.emplace_back(field.type.id() == LogicalTypeId::LIST ? "element" : child.name.GetIdentifierName(),
		                      FieldIds(child));
	}
	return Value::STRUCT(std::move(children));
}

vector<Column> ManifestInfoFields() {
	return {Field("format_version", 521, LogicalType::INTEGER),
	        Field("added_files_count", 504, LogicalType::INTEGER),
	        Field("existing_files_count", 505, LogicalType::INTEGER),
	        Field("modified_files_count", 525, LogicalType::INTEGER),
	        Field("deleted_files_count", 506, LogicalType::INTEGER),
	        Field("replaced_files_count", 523, LogicalType::INTEGER),
	        Field("added_rows_count", 512, LogicalType::BIGINT),
	        Field("existing_rows_count", 513, LogicalType::BIGINT),
	        Field("modified_rows_count", 526, LogicalType::BIGINT),
	        Field("deleted_rows_count", 514, LogicalType::BIGINT),
	        Field("replaced_rows_count", 524, LogicalType::BIGINT),
	        Field("min_sequence_number", 516, LogicalType::BIGINT)};
}

struct ManifestSchema {
	ManifestSchema(ClientContext &context, const IcebergTableMetadata &metadata, int32_t schema_id,
	               const vector<Column> &parent, bool has_legacy_manifests) {
		columns = {Field("content_type", CONTENT_TYPE, LogicalType::INTEGER),
		           Struct("tracking", TRACKING,
		                  {Field("status", manifest_file::STATUS, LogicalType::INTEGER),
		                   Field("snapshot_id", manifest_file::SNAPSHOT_ID, LogicalType::BIGINT),
		                   Field("modified_snapshot_id", 5, LogicalType::BIGINT),
		                   Field("sequence_number", manifest_file::SEQUENCE_NUMBER, LogicalType::BIGINT),
		                   Field("file_sequence_number", manifest_file::FILE_SEQUENCE_NUMBER, LogicalType::BIGINT),
		                   Field("first_row_id", manifest_file::FIRST_ROW_ID, LogicalType::BIGINT)}),
		           Field("location", LOCATION, LogicalType::VARCHAR),
		           Field("file_format", FILE_FORMAT, LogicalType::VARCHAR),
		           Field("file_size_in_bytes", FILE_SIZE, LogicalType::BIGINT),
		           Field("record_count", RECORD_COUNT, LogicalType::BIGINT),
		           Field("spec_id", SPEC_ID, LogicalType::INTEGER),
		           Field("sort_order_id", SORT_ORDER_ID, LogicalType::INTEGER)};

		const auto &spec = metadata.GetLatestPartitionSpec();
		auto fields = IcebergDataFile::GetFieldIdToTypeMapping(context, {nullptr, schema_id}, metadata, spec);
		for (const auto &field : spec.fields) {
			if (field.transform.Type() == IcebergTransformType::DAY) {
				fields[field.partition_field_id] = LogicalType::DATE;
			}
		}
		for (const auto &column : parent) {
			if (column.GetIdentifierFieldId() == manifest_file::PARTITION) {
				for (auto &child : column.children) {
					fields.emplace(child.GetIdentifierFieldId(), child.type);
				}
			}
		}
		if (!fields.empty()) {
			vector<Column> children;
			for (const auto &field : fields) {
				partition_fields.emplace(field.first, children.size());
				children.push_back(
				    Field("r" + std::to_string(field.first), NumericCast<int32_t>(field.first), field.second));
			}
			partition_index = columns.size();
			columns.push_back(Struct("partition", manifest_file::PARTITION, std::move(children)));
		}
		if (has_legacy_manifests) {
			key_index = columns.size();
			columns.push_back(Field("key_metadata", KEY_METADATA, LogicalType::BLOB));
		}
		// Copy these columns in their original physical types. In particular, stats can contain fields from
		// historical schemas, and a child manifest's visibility depends on its exact manifest_info.dv.
		static const pair<int32_t, const char *> passthrough[] = {
		    {KEY_METADATA, "key_metadata"}, {SPLIT_OFFSETS, "split_offsets"},     {CONTENT_STATS, "content_stats"},
		    {TIGHT_STATS, "tight_stats"},   {DELETION_VECTOR, "deletion_vector"}, {COLUMN_FILES, "column_files"}};
		auto info_fields = ManifestInfoFields();
		for (idx_t i = 0; i < parent.size(); i++) {
			if (parent[i].GetIdentifierFieldId() == MANIFEST_INFO) {
				parent_info = i;
				// Map by field ID: another writer can reorder or rename the fields. Preserve optional
				// children (especially the cumulative DV) as their original physical values.
				for (auto &child : parent[i].children) {
					auto id = child.GetIdentifierFieldId();
					idx_t target = 0;
					while (target < info_fields.size() && info_fields[target].GetIdentifierFieldId() != id) {
						target++;
					}
					if (target == info_fields.size()) {
						info_fields.push_back(child);
						info_fields.back().name = Identifier(id == 522 ? "dv" : "field_" + std::to_string(id));
					}
					parent_info_indexes.push_back(target);
				}
			}
			for (auto &field : passthrough) {
				if (parent[i].GetIdentifierFieldId() == field.first) {
					copied_columns.emplace_back(i, columns.size());
					columns.push_back(parent[i]);
					columns.back().name = Identifier(field.second);
				}
			}
		}
		// Only the root writer includes this last column. Leaf entries are all DATA.
		columns.push_back(Struct("manifest_info", MANIFEST_INFO, std::move(info_fields)));
	}

	Value TrackingValue(const IcebergTracking &tracking) const {
		auto optional_long = [](const optional<int64_t> &value) {
			return value ? Value::BIGINT(*value) : Value(LogicalType::BIGINT);
		};
		return Value::STRUCT(columns[1].type,
		                     {Value::INTEGER(static_cast<int32_t>(tracking.status)),
		                      optional_long(tracking.snapshot_id), optional_long(tracking.modified_snapshot_id),
		                      optional_long(tracking.sequence_number), optional_long(tracking.file_sequence_number),
		                      optional_long(tracking.first_row_id)});
	}

	vector<Value> Row(int32_t content, const IcebergTracking &tracking, const IcebergTrackedFileFields &file) const {
		vector<Value> values {Value::INTEGER(content),
		                      TrackingValue(tracking),
		                      Value(file.location),
		                      Value(file.file_format),
		                      Value::BIGINT(file.file_size_in_bytes),
		                      Value::BIGINT(file.record_count),
		                      file.spec_id ? Value::INTEGER(*file.spec_id) : Value(),
		                      file.sort_order_id ? Value::INTEGER(*file.sort_order_id) : Value()};
		values.resize(columns.size());
		if (file.partition && partition_index.IsValid()) {
			auto &column = columns[partition_index.GetIndex()];
			vector<Value> tuple(column.children.size());
			for (const auto &field : *file.partition) {
				auto index = partition_fields.at(field.field_id);
				auto &type = column.children[index].type;
				// The Avro write path supplies a day transform as an epoch-day integer.
				if (!field.value.IsNull() && type.id() == LogicalTypeId::DATE &&
				    field.value.type().id() == LogicalTypeId::INTEGER) {
					tuple[index] = Value::DATE(date_t(field.value.GetValue<int32_t>()));
				} else {
					tuple[index] = field.value;
				}
			}
			values[partition_index.GetIndex()] = Value::STRUCT(column.type, std::move(tuple));
		}
		return values;
	}

	void CopyParentFields(vector<Value> &row, DataChunk &chunk, idx_t i) const {
		for (auto &column : copied_columns) {
			row[column.second] = chunk.GetValue(column.first, i);
		}
		if (parent_info.IsValid()) {
			auto value = chunk.GetValue(parent_info.GetIndex(), i);
			if (!value.IsNull()) {
				vector<Value> fields(columns.back().children.size());
				auto &source = StructValue::GetChildren(value);
				for (idx_t j = 0; j < source.size(); j++) {
					fields[parent_info_indexes[j]] = source[j];
				}
				row.back() = Value::STRUCT(columns.back().type, std::move(fields));
			}
		}
	}

	Value ManifestInfoValue(int32_t version, const IcebergManifestCounts &counts, int64_t min_sequence) const {
		vector<Value> fields {Value::INTEGER(version),
		                      Value::INTEGER(NumericCast<int32_t>(*counts.added_files_count)),
		                      Value::INTEGER(NumericCast<int32_t>(*counts.existing_files_count)),
		                      Value::INTEGER(0),
		                      Value::INTEGER(NumericCast<int32_t>(*counts.deleted_files_count)),
		                      Value::INTEGER(0),
		                      Value::BIGINT(NumericCast<int64_t>(*counts.added_rows_count)),
		                      Value::BIGINT(NumericCast<int64_t>(*counts.existing_rows_count)),
		                      Value::BIGINT(0),
		                      Value::BIGINT(NumericCast<int64_t>(*counts.deleted_rows_count)),
		                      Value::BIGINT(0),
		                      Value::BIGINT(min_sequence)};
		fields.resize(columns.back().children.size());
		return Value::STRUCT(columns.back().type, std::move(fields));
	}

	vector<Value> LegacyManifestRow(ClientContext &context, const IcebergTableMetadata &metadata,
	                                const IcebergManifestListEntry &manifest) const {
		const auto &file = manifest.GetFile();
		if (file.manifest_length < 0 || file.sequence_number < 0 || file.min_sequence_number.value_or(0) < 0) {
			throw InvalidConfigurationException("Invalid length or sequence number on manifest '%s'",
			                                    file.manifest_path);
		}
		IcebergTrackedFileFields ref;
		ref.location = IcebergUtils::RelativizeLocation(metadata.location, file.manifest_path);
		ref.file_format = "avro";
		ref.file_size_in_bytes = file.manifest_length;
		if (ref.file_size_in_bytes == 0) {
			// V1 snapshots can embed just a list of manifest paths.
			ref.file_size_in_bytes = FileSystem::GetFileSystem(context)
			                             .OpenFile(file.manifest_path, FileFlags::FILE_FLAGS_READ)
			                             ->GetFileSize();
		}
		ref.record_count = NumericCast<int64_t>(*file.DeclaredEntryCount());
		ref.spec_id =
		    manifest.manifest_metadata ? manifest.manifest_metadata->partition_spec_id : file.partition_spec_id;
		IcebergTracking tracking;
		tracking.snapshot_id = file.added_snapshot_id;
		tracking.sequence_number = file.sequence_number;
		tracking.file_sequence_number = file.sequence_number;
		if (file.content == IcebergManifestContentType::DATA) {
			tracking.first_row_id = file.first_row_id;
		}
		auto row =
		    Row(file.content == IcebergManifestContentType::DATA ? DATA_MANIFEST : DELETE_MANIFEST, tracking, ref);
		row.back() = ManifestInfoValue(0, *file.counts, file.min_sequence_number.value_or(0));
		row[key_index.GetIndex()] = file.key_metadata;
		return row;
	}

	vector<Column> columns;
	optional_idx partition_index, key_index, parent_info;
	unordered_map<idx_t, idx_t> partition_fields;
	vector<pair<idx_t, idx_t>> copied_columns;
	vector<idx_t> parent_info_indexes;
};

struct ManifestWriteContext {
	ClientContext &context;
	CopyFunction &copy;
	const IcebergTableMetadata &metadata;
	const IcebergSnapshot &snapshot;
	const ManifestSchema &schema;
	vector<string> &created_files;
};

//! Stream a root or leaf through the same Parquet COPY binding and field IDs.
class ManifestOutput {
public:
	ManifestOutput(ManifestWriteContext &write, const string &path, bool is_leaf)
	    : write(write), thread(write.context), execution(write.context, thread, nullptr) {
		CopyInfo info;
		child_list_t<Value> ids;
		vector<Identifier> names;
		vector<LogicalType> types;
		for (const auto &field : write.schema.columns) {
			if (is_leaf && field.GetIdentifierFieldId() == MANIFEST_INFO) {
				continue;
			}
			ids.emplace_back(field.name, FieldIds(field));
			names.push_back(field.name);
			types.push_back(field.type);
		}
		info.options["field_ids"].push_back(Value::STRUCT(std::move(ids)));
		info.options["kv_metadata"].push_back(
		    Value::STRUCT({{"schema-id", Value(std::to_string(write.snapshot.GetSchemaId()))},
		                   {"format-version", Value("4")},
		                   {"snapshot-id", Value(std::to_string(write.snapshot.snapshot_id))}}));
		CopyFunctionBindInput input(info, write.copy.function_info);
		bind = write.copy.copy_to_bind(write.context, input, names, types);
		write.created_files.push_back(path);
		global = write.copy.copy_to_initialize_global(write.context, *bind, path);
		local = write.copy.copy_to_initialize_local(execution, *bind);
		write.copy.copy_to_get_written_statistics(write.context, *bind, *global, stats);
		output.Initialize(write.context, types);
	}

	void Append(const vector<Value> &values) {
		auto index = output.size();
		for (idx_t i = 0; i < output.ColumnCount(); i++) {
			output.data[i].Append(values[i].DefaultCastAs(output.data[i].GetType()));
		}
		output.SetChildCardinality(index + 1);
		if (output.size() == STANDARD_VECTOR_SIZE) {
			Flush();
		}
	}

	int64_t Finish() {
		Flush();
		write.copy.copy_to_combine(execution, *bind, *global, *local);
		write.copy.copy_to_finalize(write.context, *bind, *global);
		return NumericCast<int64_t>(stats.file_size_bytes);
	}

private:
	void Flush() {
		if (output.size()) {
			write.copy.copy_to_sink(execution, *bind, *global, *local, output);
			output.Reset();
		}
	}

	ManifestWriteContext &write;
	ThreadContext thread;
	ExecutionContext execution;
	CopyFunctionFileStatistics stats;
	unique_ptr<FunctionData> bind;
	unique_ptr<GlobalFunctionData> global;
	unique_ptr<LocalFunctionData> local;
	DataChunk output;
};

struct BufferedDataFile {
	vector<Value> row;
	IcebergTracking tracking;
	int64_t record_count;
	optional<int32_t> spec_id;
};

void WriteLeaves(ManifestWriteContext &write, ManifestOutput &root, vector<BufferedDataFile> &files,
                 int64_t next_row_id) {
	// Newly added leaf entries inherit both sequences and row IDs from their root reference.
	IcebergTracking added_tracking;
	added_tracking.status = IcebergTrackingStatus::ADDED;
	added_tracking.snapshot_id = write.snapshot.snapshot_id;
	auto inherited = write.schema.TrackingValue(added_tracking);
	// Every physical position in a leaf must be addressable by a future manifest DV.
	auto &fs = FileSystem::GetFileSystem(write.context);
	for (idx_t start = 0; start < files.size();) {
		auto count = MinValue<idx_t>(files.size() - start, MUMBLING_MAX_POSITIONS);
		auto path = fs.JoinPath(write.metadata.GetMetadataPath(fs),
		                        "leaf-" + UUID::ToString(UUID::GenerateRandomUUID()) + ".parquet");
		ManifestOutput leaf(write, path, true);
		auto counts = IcebergManifestCounts::Zero();
		auto min_sequence = *files[start].tracking.sequence_number;
		auto spec_id = files[start].spec_id;
		optional<int64_t> first_inherited_id;
		for (idx_t i = start; i < start + count; i++) {
			auto &file = files[i];
			min_sequence = MinValue(min_sequence, *file.tracking.sequence_number);
			if (file.spec_id != spec_id) {
				spec_id.reset();
			}
			bool added = file.tracking.status == IcebergTrackingStatus::ADDED;
			auto &rows = added ? *counts.added_rows_count : *counts.existing_rows_count;
			if (!TryAddOperator::Operation(rows, NumericCast<idx_t>(file.record_count), rows)) {
				throw InvalidConfigurationException("Iceberg leaf manifest row count overflow");
			}
			if (added) {
				++*counts.added_files_count;
				if (!first_inherited_id) {
					first_inherited_id = file.tracking.first_row_id;
				}
				file.row[1] = inherited;
			} else {
				++*counts.existing_files_count;
			}
			leaf.Append(file.row);
		}
		IcebergTrackedFileFields ref;
		ref.file_size_in_bytes = leaf.Finish();
		ref.file_format = "parquet";
		ref.location = IcebergUtils::RelativizeLocation(write.metadata.location, path);
		ref.record_count = NumericCast<int64_t>(count);
		ref.spec_id = spec_id;
		IcebergTracking tracking;
		tracking.status = IcebergTrackingStatus::ADDED;
		tracking.snapshot_id = write.snapshot.snapshot_id;
		tracking.sequence_number = write.snapshot.sequence_number;
		tracking.file_sequence_number = write.snapshot.sequence_number;
		// A leaf of existing files consumes no new IDs: all of its entries carry explicit identities.
		tracking.first_row_id = first_inherited_id.value_or(next_row_id);
		auto row = write.schema.Row(DATA_MANIFEST, tracking, ref);
		row.back() = write.schema.ManifestInfoValue(IcebergLeafManifest::FORMAT_VERSION, counts, min_sequence);
		root.Append(row);
		start += count;
	}
	files.clear();
}

} // namespace

int64_t WriteIcebergRootManifest(ClientContext &context, CopyFunction &copy, const string &path,
                                 const IcebergTableMetadata &metadata, const IcebergSnapshot &snapshot,
                                 const optional<IcebergRootManifestRef> &parent,
                                 const vector<IcebergManifestListEntry> &manifests,
                                 const vector<IcebergTrackedDataFile> &files, vector<string> &created_metadata_files) {
	unique_ptr<ParquetManifestReader> reader;
	vector<Column> parent_columns;
	if (parent) {
		if (parent->key_id) {
			throw NotImplementedException("Encrypted Iceberg root manifests are not supported");
		}
		reader = make_uniq<ParquetManifestReader>(
		    context, OpenFileInfo(IcebergUtils::ResolveTableRelativeLocation(metadata.location, parent->location)),
		    &parent_columns);
		metadata.GetSchemaFromId(reader->header.schema_id);
	}
	ManifestSchema schema(context, metadata, snapshot.GetSchemaId(), parent_columns, !manifests.empty());
	auto &fs = FileSystem::GetFileSystem(context);
	if (!fs.IsRemoteFile(path)) {
		fs.CreateDirectoriesRecursive(metadata.GetMetadataPath(fs));
	}
	ManifestWriteContext write {context, copy, metadata, snapshot, schema, created_metadata_files};
	ManifestOutput root(write, path, false);
	Value setting;
	auto max_inline = DEFAULT_ROOT_MANIFEST_MAX_INLINED_DATA_FILES;
	if (context.TryGetCurrentSetting(ROOT_MANIFEST_MAX_INLINED_DATA_FILES, setting) && !setting.IsNull()) {
		max_inline = setting.GetValue<uint64_t>();
	}
	const auto group_size = max_inline ? max_inline : DEFAULT_ROOT_MANIFEST_MAX_INLINED_DATA_FILES;
	const auto first_new_id = files.empty() ? *snapshot.first_row_id : *files.front().tracking.first_row_id;
	vector<BufferedDataFile> pending;
	auto append_data = [&](const auto &file, vector<Value> row) {
		if (pending.size() == group_size) {
			WriteLeaves(write, root, pending, first_new_id);
		}
		pending.push_back({std::move(row), file.tracking, file.record_count, file.spec_id});
	};
	if (reader) {
		vector<IcebergTrackedFile> entries;
		while (auto chunk = reader->ReadRootChunk(entries)) {
			for (idx_t i = 0; i < entries.size(); i++) {
				std::visit(
				    [&](auto &entry) {
					    auto &tracking = entry.tracking;
					    if (tracking.status == IcebergTrackingStatus::DELETED ||
					        tracking.status == IcebergTrackingStatus::REPLACED) {
						    return;
					    }
					    tracking.status = IcebergTrackingStatus::EXISTING;
					    auto row = schema.Row(entry.CONTENT, tracking, entry);
					    schema.CopyParentFields(row, *chunk, i);
					    if (entry.CONTENT == DATA) {
						    append_data(entry, std::move(row));
					    } else {
						    root.Append(row);
					    }
				    },
				    entries[i]);
			}
		}
	}
	for (const auto &manifest : manifests) {
		root.Append(schema.LegacyManifestRow(context, metadata, manifest));
	}
	for (const auto &file : files) {
		append_data(file, schema.Row(DATA, file.tracking, file));
	}
	if (max_inline == 0) {
		WriteLeaves(write, root, pending, first_new_id);
	} else {
		for (const auto &file : pending) {
			root.Append(file.row);
		}
	}
	return root.Finish();
}

} // namespace duckdb
