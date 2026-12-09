#include "core/metadata/manifest/iceberg_root_manifest_writer.hpp"

#include "common/iceberg_utils.hpp"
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

Column LegacyManifestInfo() {
	return Struct(
	    "manifest_info", MANIFEST_INFO,
	    {Field("format_version", 521, LogicalType::INTEGER), Field("added_files_count", 504, LogicalType::INTEGER),
	     Field("existing_files_count", 505, LogicalType::INTEGER),
	     Field("modified_files_count", 525, LogicalType::INTEGER),
	     Field("deleted_files_count", 506, LogicalType::INTEGER),
	     Field("replaced_files_count", 523, LogicalType::INTEGER), Field("added_rows_count", 512, LogicalType::BIGINT),
	     Field("existing_rows_count", 513, LogicalType::BIGINT), Field("modified_rows_count", 526, LogicalType::BIGINT),
	     Field("deleted_rows_count", 514, LogicalType::BIGINT), Field("replaced_rows_count", 524, LogicalType::BIGINT),
	     Field("min_sequence_number", 516, LogicalType::BIGINT)});
}

Value LegacyCounts(const IcebergManifestFile &file, const LogicalType &type) {
	const auto &counts = *file.counts;
	return Value::STRUCT(type, {Value::INTEGER(0), Value::INTEGER(NumericCast<int32_t>(*counts.added_files_count)),
	                            Value::INTEGER(NumericCast<int32_t>(*counts.existing_files_count)), Value::INTEGER(0),
	                            Value::INTEGER(NumericCast<int32_t>(*counts.deleted_files_count)), Value::INTEGER(0),
	                            Value::BIGINT(NumericCast<int64_t>(*counts.added_rows_count)),
	                            Value::BIGINT(NumericCast<int64_t>(*counts.existing_rows_count)), Value::BIGINT(0),
	                            Value::BIGINT(NumericCast<int64_t>(*counts.deleted_rows_count)), Value::BIGINT(0),
	                            Value::BIGINT(file.min_sequence_number.value_or(0))});
}

struct RootSchema {
	RootSchema(ClientContext &context, const IcebergTableMetadata &metadata, int32_t schema_id,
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
			manifest_index = columns.size();
			columns.push_back(LegacyManifestInfo());
			columns.push_back(Field("key_metadata", KEY_METADATA, LogicalType::BLOB));
		}
		// Copy these columns in their original physical types. In particular, stats can contain fields from
		// historical schemas, and a child manifest's visibility depends on its exact manifest_info.dv.
		static const pair<int32_t, const char *> passthrough[] = {
		    {KEY_METADATA, "key_metadata"}, {SPLIT_OFFSETS, "split_offsets"}, {CONTENT_STATS, "content_stats"},
		    {TIGHT_STATS, "tight_stats"},   {MANIFEST_INFO, "manifest_info"}, {DELETION_VECTOR, "deletion_vector"},
		    {COLUMN_FILES, "column_files"}};
		for (idx_t i = 0; i < parent.size(); i++) {
			for (auto &field : passthrough) {
				if (parent[i].GetIdentifierFieldId() == field.first) {
					copied_columns.emplace_back(i, columns.size());
					columns.push_back(parent[i]);
					columns.back().name = Identifier(field.second);
				}
			}
		}
	}

	vector<Value> Row(int32_t content, const IcebergTracking &tracking, const IcebergTrackedFileFields &file) const {
		auto optional_long = [](const optional<int64_t> &value) {
			return value ? Value::BIGINT(*value) : Value(LogicalType::BIGINT);
		};
		auto identity =
		    Value::STRUCT(columns[1].type,
		                  {Value::INTEGER(static_cast<int32_t>(tracking.status)), Value::BIGINT(*tracking.snapshot_id),
		                   optional_long(tracking.modified_snapshot_id), Value::BIGINT(*tracking.sequence_number),
		                   Value::BIGINT(*tracking.file_sequence_number), optional_long(tracking.first_row_id)});
		vector<Value> values {Value::INTEGER(content),
		                      std::move(identity),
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
		auto index = manifest_index.GetIndex();
		row[index] = LegacyCounts(file, columns[index].type);
		row[index + 1] = file.key_metadata;
		return row;
	}

	vector<Column> columns;
	optional_idx partition_index, manifest_index;
	unordered_map<idx_t, idx_t> partition_fields;
	vector<pair<idx_t, idx_t>> copied_columns;
};

} // namespace

int64_t WriteIcebergRootManifest(ClientContext &context, CopyFunction &copy, const string &path,
                                 const IcebergTableMetadata &metadata, int32_t schema_id,
                                 const optional<IcebergRootManifestRef> &parent,
                                 const vector<IcebergManifestListEntry> &manifests,
                                 const vector<IcebergTrackedDataFile> &files) {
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
	RootSchema schema(context, metadata, schema_id, parent_columns, !manifests.empty());
	CopyInfo info;
	child_list_t<Value> ids;
	vector<Identifier> names;
	vector<LogicalType> types;
	for (const auto &field : schema.columns) {
		ids.emplace_back(field.name, FieldIds(field));
		names.push_back(field.name);
		types.push_back(field.type);
	}
	info.options["field_ids"].push_back(Value::STRUCT(std::move(ids)));
	info.options["kv_metadata"].push_back(
	    Value::STRUCT({{"schema-id", Value(std::to_string(schema_id))}, {"format-version", Value("4")}}));
	CopyFunctionBindInput input(info, copy.function_info);
	auto bind = copy.copy_to_bind(context, input, names, types);
	ThreadContext thread(context);
	ExecutionContext execution(context, thread, nullptr);
	CopyFunctionFileStatistics stats;
	auto &fs = FileSystem::GetFileSystem(context);
	if (!fs.IsRemoteFile(path)) {
		fs.CreateDirectoriesRecursive(metadata.GetMetadataPath(fs));
	}
	auto global = copy.copy_to_initialize_global(context, *bind, path);
	auto local = copy.copy_to_initialize_local(execution, *bind);
	copy.copy_to_get_written_statistics(context, *bind, *global, stats);
	DataChunk output;
	output.Initialize(context, types);
	auto flush = [&]() {
		if (output.size()) {
			copy.copy_to_sink(execution, *bind, *global, *local, output);
			output.Reset();
		}
	};
	auto append = [&](const vector<Value> &values) {
		auto index = output.size();
		for (idx_t i = 0; i < values.size(); i++) {
			output.data[i].Append(values[i].DefaultCastAs(types[i]));
		}
		output.SetChildCardinality(index + 1);
		if (output.size() == STANDARD_VECTOR_SIZE) {
			flush();
		}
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
					    for (auto &column : schema.copied_columns) {
						    row[column.second] = chunk->GetValue(column.first, i);
					    }
					    append(row);
				    },
				    entries[i]);
			}
		}
	}
	for (const auto &manifest : manifests) {
		append(schema.LegacyManifestRow(context, metadata, manifest));
	}
	for (const auto &file : files) {
		append(schema.Row(file.CONTENT, file.tracking, file));
	}
	flush();
	copy.copy_to_combine(execution, *bind, *global, *local);
	copy.copy_to_finalize(context, *bind, *global);
	return NumericCast<int64_t>(stats.file_size_bytes);
}

} // namespace duckdb
