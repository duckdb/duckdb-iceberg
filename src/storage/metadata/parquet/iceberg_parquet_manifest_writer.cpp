#include "duckdb/function/copy_function.hpp"
#include "storage/metadata/mumbling_bitmap.hpp"
#include "common/iceberg_location.hpp"
#include "storage/metadata/parquet/iceberg_parquet_manifest_writer.hpp"

#include "core/metadata/iceberg_table_metadata.hpp"
#include "common/iceberg_utils.hpp"
#include "storage/metadata/parquet/iceberg_root_manifest_writer.hpp"

namespace duckdb {

using namespace tracked_file;

namespace {

using Column = MultiFileColumnDefinition;
constexpr idx_t TRACKING_INDEX = 1;

Column Field(const string &name, int32_t id, LogicalType type) {
	Column result(name, std::move(type));
	result.identifier = Value::INTEGER(id);
	return result;
}

LogicalType StructType(const vector<Column> &fields) {
	child_list_t<LogicalType> types;
	for (auto &field : fields) {
		types.emplace_back(field.name, field.type);
	}
	return LogicalType::STRUCT(std::move(types));
}

Column Struct(const string &name, int32_t id, vector<Column> fields) {
	auto column = Field(name, id, StructType(fields));
	column.children = std::move(fields);
	return column;
}

//! Iceberg type promotions for values copied into a Parquet manifest.
bool IsTypePromotion(const LogicalType &from, const LogicalType &to) {
	switch (from.id()) {
	case LogicalTypeId::INTEGER:
		return to.id() == LogicalTypeId::BIGINT;
	case LogicalTypeId::FLOAT:
		return to.id() == LogicalTypeId::DOUBLE;
	case LogicalTypeId::DATE:
		return to.id() == LogicalTypeId::TIMESTAMP || to.id() == LogicalTypeId::TIMESTAMP_NS;
	case LogicalTypeId::DECIMAL:
		return to.id() == LogicalTypeId::DECIMAL && DecimalType::GetScale(to) == DecimalType::GetScale(from) &&
		       DecimalType::GetWidth(to) > DecimalType::GetWidth(from);
	default:
		return false;
	}
}

LogicalType PartitionFieldResultType(ClientContext &context, const IcebergTableMetadata &metadata,
                                     const IcebergTableSchema &schema, uint64_t partition_field_id) {
	LogicalType result = LogicalType::INVALID;
	for (auto &spec : metadata.partition_specs) {
		for (auto &field : spec.second.fields) {
			if (field.partition_field_id != partition_field_id ||
			    field.transform.Type() == IcebergTransformType::INVALID ||
			    field.transform.Type() == IcebergTransformType::VOID_TRANSFORM) {
				continue;
			}
			auto source_type = metadata.GetSchemas().GetPartitionSourceType(context, field.source_id, schema);
			if (!source_type) {
				continue;
			}
			auto type = field.transform.GetResultType(*source_type);
			if (result != LogicalType::INVALID && result != type) {
				// A table upgraded from V1 can reuse a partition field ID for different types.
				return LogicalType::INVALID;
			}
			result = std::move(type);
		}
	}
	return result;
}

//! Stats-only bounds have either a declared type or the result type of a partition transform.
LogicalType StatsOnlyBoundType(ClientContext &context, const IcebergTableMetadata &metadata,
                               const IcebergTableSchema &schema, JSONValue definition) {
	auto data_type = definition.GetMember("data-type");
	if (data_type.IsString()) {
		auto type = IcebergColumnDefinition::TryParsePrimitiveTypeString(data_type.GetString());
		return type.value_or(LogicalType::INVALID);
	}
	auto kind = definition.GetMember("type");
	auto partition_id = definition.GetMember("partition-field-id");
	if (kind.IsString() && kind.GetString() == "partition-value" &&
	    partition_id.GetType() == JSONValueType::UNSIGNED_INTEGER) {
		return PartitionFieldResultType(context, metadata, schema, partition_id.GetUnsignedInteger());
	}
	// Preserve copied stats of a registered type this writer does not understand.
	return LogicalType::INVALID;
}

//! Return the parent indexes for the stats structs included in the new manifest, in output order.
vector<idx_t> ConformContentStats(ClientContext &context, Column &stats, const IcebergTableMetadata &metadata,
                                  const IcebergTableSchema &schema) {
	vector<idx_t> sources;
	vector<Column> kept;
	for (idx_t i = 0; i < stats.children.size(); i++) {
		auto &field = stats.children[i];
		auto base = field.GetIdentifierFieldId();
		auto id = ColumnIdFromStatsId(base);
		if (id) {
			auto column = schema.TryGetColumnByFieldId(*id);
			auto definition = metadata.stats_fields.find(*id);
			if (!column && definition == metadata.stats_fields.end()) {
				continue;
			}
			auto target =
			    column ? column->type : StatsOnlyBoundType(context, metadata, schema, definition->second->GetRoot());
			for (auto &stat : field.children) {
				auto stat_id = stat.GetIdentifierFieldId();
				if ((stat_id == base + 1 || stat_id == base + 2) && IsTypePromotion(stat.type, target)) {
					stat.type = target;
				}
			}
			field.type = StructType(field.children);
		}
		sources.push_back(i);
		kept.push_back(std::move(field));
	}
	stats.children = std::move(kept);
	if (!stats.children.empty()) {
		stats.type = StructType(stats.children);
	}
	return sources;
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

Value TrackingValue(const LogicalType &type, const IcebergTracking &tracking,
                    optional_ptr<const IcebergManifestTracking> changes) {
	auto optional_long = [](const optional<int64_t> &value) {
		return value ? Value::BIGINT(*value) : Value(LogicalType::BIGINT);
	};
	vector<Value> fields {Value::INTEGER(static_cast<int32_t>(tracking.status)),
	                      optional_long(tracking.snapshot_id),
	                      optional_long(tracking.modified_snapshot_id),
	                      optional_long(tracking.sequence_number),
	                      optional_long(tracking.file_sequence_number),
	                      optional_long(tracking.first_row_id),
	                      tracking.snapshot_timestamp ? Value::TIMESTAMPTZ(*tracking.snapshot_timestamp)
	                                                  : Value(LogicalType::TIMESTAMP_TZ)};
	if (changes) {
		auto bitmap = [](const optional<roaring::Roaring> &positions) {
			return positions ? Value::BLOB_RAW(EncodeMumblingBitmap(*positions)) : Value(LogicalType::BLOB);
		};
		fields.push_back(bitmap(changes->deleted_positions));
		fields.push_back(bitmap(changes->replaced_positions));
	}
	fields.resize(StructType::GetChildCount(type));
	return Value::STRUCT(type, std::move(fields));
}

} // namespace

IcebergTrackedDataFile TrackAddedDataFile(const string &table_location, const IcebergPartitionSpec &spec,
                                          const IcebergManifestEntry &entry, const IcebergSnapshot &snapshot) {
	const auto &file = entry.data_file;
	if (entry.status != IcebergManifestEntryStatusType::ADDED ||
	    file.content != IcebergManifestEntryContentType::DATA) {
		throw InternalException("V4 appends require added data files");
	}
	IcebergTrackedDataFile tracked;
	tracked.location = IcebergLocation::RelativizeLocation(table_location, file.file_path);
	tracked.file_format = file.file_format;
	tracked.file_size_in_bytes = file.file_size_in_bytes;
	tracked.record_count = file.record_count;
	tracked.sort_order_id = file.sort_order_id;
	if (spec.IsPartitioned()) {
		tracked.spec_id = spec.spec_id;
		tracked.partition = file.partition_info;
	}
	tracked.tracking.status = IcebergTrackingStatus::ADDED;
	tracked.tracking.snapshot_id = snapshot.snapshot_id;
	tracked.tracking.sequence_number = snapshot.sequence_number;
	tracked.tracking.file_sequence_number = snapshot.sequence_number;
	return tracked;
}

void IcebergRowDelta::AddDeletionVectors(const string &table_location, const vector<IcebergManifestEntry> &entries) {
	for (const auto &entry : entries) {
		const auto &file = entry.data_file;
		if (entry.status != IcebergManifestEntryStatusType::ADDED || !file.IsDeletionVector()) {
			throw InternalException("V4 row deletes require a deletion vector");
		}
		IcebergDeletionVectorRef dv {IcebergLocation::RelativizeLocation(table_location, file.file_path),
		                             *file.content_offset, *file.content_size_in_bytes, file.record_count, nullopt};
		if (!deletion_vectors.emplace(IcebergLocation::DeletePathKey(*file.referenced_data_file), std::move(dv))
		         .second) {
			throw InternalException("Multiple new deletion vectors for '%s'", *file.referenced_data_file);
		}
	}
}

optional<IcebergDeletionVectorRef>
ParquetManifestWriteContext::TakeDeletionVector(const IcebergTrackedDataFile &file) const {
	if (delta.deletion_vectors.empty()) {
		return nullopt;
	}
	auto path = IcebergLocation::ResolveTableRelativeLocation(metadata.location, file.location);
	auto it = delta.deletion_vectors.find(IcebergLocation::DeletePathKey(path));
	if (it == delta.deletion_vectors.end()) {
		return nullopt;
	}
	const auto &dv = it->second;
	if (dv.cardinality > file.record_count ||
	    dv.cardinality <= (file.deletion_vector ? file.deletion_vector->cardinality : 0)) {
		throw InvalidConfigurationException("Invalid replacement deletion vector cardinality for '%s'", path);
	}
	if (file.deletion_vector) {
		auto old_path =
		    IcebergLocation::ResolveTableRelativeLocation(metadata.location, file.deletion_vector->location);
		if (!delta.superseded_files.erase({IcebergLocation::DeletePathKey(old_path), file.deletion_vector->offset})) {
			throw InvalidConfigurationException("The previous deletion vector for '%s' was not read", path);
		}
		snapshot.metrics.RemoveDeletionVector(file.deletion_vector->size_in_bytes, file.deletion_vector->cardinality);
	}
	auto replacement = std::move(it->second);
	delta.deletion_vectors.erase(it);
	return replacement;
}

void ParquetManifestWriteContext::ModifyDataFile(IcebergTracking &tracking, vector<Value> &row,
                                                 const IcebergDeletionVectorRef &dv) const {
	schema.SetDeletionVector(row, dv);
	schema.ClearTightStats(row);
	tracking.status = IcebergTrackingStatus::MODIFIED;
	tracking.modified_snapshot_id = snapshot.snapshot_id;
}

ParquetManifestWriteSchema::ParquetManifestWriteSchema(ClientContext &context, const IcebergTableMetadata &metadata,
                                                       int32_t schema_id_p, const vector<Column> &parent,
                                                       ParquetManifestWriteOptions options)
    : schema_id(schema_id_p) {
	vector<Column> tracking_fields {
	    Field("status", manifest_file::STATUS, LogicalType::INTEGER),
	    Field("snapshot_id", manifest_file::SNAPSHOT_ID, LogicalType::BIGINT),
	    Field("modified_snapshot_id", 5, LogicalType::BIGINT),
	    Field("sequence_number", manifest_file::SEQUENCE_NUMBER, LogicalType::BIGINT),
	    Field("file_sequence_number", manifest_file::FILE_SEQUENCE_NUMBER, LogicalType::BIGINT),
	    Field("first_row_id", manifest_file::FIRST_ROW_ID, LogicalType::BIGINT),
	    Field("snapshot_timestamp", SNAPSHOT_TIMESTAMP, LogicalType::TIMESTAMP_TZ)};
	auto info_fields = ManifestInfoFields();
	if (options.write_manifest_masks) {
		tracking_fields.push_back(Field("deleted_positions", 6, LogicalType::BLOB));
		tracking_fields.push_back(Field("replaced_positions", 7, LogicalType::BLOB));
		info_fields.push_back(Field("dv", 522, LogicalType::BLOB));
	}
	columns = {Field("content_type", CONTENT_TYPE, LogicalType::INTEGER),
	           Struct("tracking", TRACKING, std::move(tracking_fields)),
	           Field("location", LOCATION, LogicalType::VARCHAR),
	           Field("file_format", FILE_FORMAT, LogicalType::VARCHAR),
	           Field("file_size_in_bytes", FILE_SIZE, LogicalType::BIGINT),
	           Field("record_count", RECORD_COUNT, LogicalType::BIGINT),
	           Field("spec_id", SPEC_ID, LogicalType::INTEGER),
	           Field("sort_order_id", SORT_ORDER_ID, LogicalType::INTEGER)};

	const auto &table_schema = metadata.GetSchemaFromId(schema_id);
	const auto &spec = options.legacy_data_spec ? *options.legacy_data_spec : metadata.GetLatestPartitionSpec();
	auto fields = IcebergDataFile::GetFieldIdToTypeMapping(context, schema_id, metadata, spec);
	for (const auto &field : spec.fields) {
		if (field.transform.Type() == IcebergTransformType::DAY) {
			fields[field.partition_field_id] = LogicalType::DATE;
		}
	}
	for (const auto &column : parent) {
		if (column.GetIdentifierFieldId() == manifest_file::PARTITION) {
			for (auto &child : column.children) {
				auto id = child.GetIdentifierFieldId();
				if (fields.count(id)) {
					continue;
				}
				// Copied files can use a field retired from the default partition spec.
				auto type = PartitionFieldResultType(context, metadata, table_schema, id);
				fields.emplace(id, IsTypePromotion(child.type, type) ? type : child.type);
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
	// Copy these columns in their original physical types, except that content_stats must conform to the schema
	// of the new manifest. A child manifest's visibility depends on its exact manifest_info.dv.
	static const pair<int32_t, const char *> passthrough[] = {{KEY_METADATA, "key_metadata"},
	                                                          {SPLIT_OFFSETS, "split_offsets"},
	                                                          {CONTENT_STATS, "content_stats"},
	                                                          {TIGHT_STATS, "tight_stats"},
	                                                          {COLUMN_FILES, "column_files"}};
	for (idx_t i = 0; i < parent.size(); i++) {
		if (parent[i].GetIdentifierFieldId() == DELETION_VECTOR) {
			options.write_deletion_vectors = true;
		}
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
				if (field.first == KEY_METADATA) {
					key_index = columns.size();
				} else if (field.first == TIGHT_STATS) {
					tight_stats_index = columns.size();
				}
				auto column = parent[i];
				column.name = Identifier(field.second);
				if (field.first == CONTENT_STATS) {
					auto children = ConformContentStats(context, column, metadata, table_schema);
					if (children.empty()) {
						// Parquet cannot store a struct without fields.
						continue;
					}
					if (column.type != parent[i].type) {
						stats_index = columns.size();
						stats_children = std::move(children);
					}
				}
				copied_columns.emplace_back(i, columns.size());
				columns.push_back(std::move(column));
			}
		}
	}
	if (options.has_legacy_manifests && !key_index.IsValid()) {
		key_index = columns.size();
		columns.push_back(Field("key_metadata", KEY_METADATA, LogicalType::BLOB));
	}
	if (options.legacy_data_spec) {
		auto offsets = Field("split_offsets", SPLIT_OFFSETS, LogicalType::LIST(LogicalType::BIGINT));
		offsets.children.push_back(Field("element", manifest_file::SPLIT_OFFSETS_ELEMENT, LogicalType::BIGINT));
		legacy_split_offsets_index = columns.size();
		columns.push_back(std::move(offsets));
	}
	if (options.write_deletion_vectors) {
		deletion_vector_index = columns.size();
		columns.push_back(
		    Struct("deletion_vector", DELETION_VECTOR,
		           {Field("location", 155, LogicalType::VARCHAR), Field("offset", 144, LogicalType::BIGINT),
		            Field("size_in_bytes", 145, LogicalType::BIGINT), Field("cardinality", 156, LogicalType::BIGINT),
		            Field("key_metadata", 149, LogicalType::BLOB)}));
	}
	// Only the root writer includes this last column. Leaf entries are all DATA.
	columns.push_back(Struct("manifest_info", MANIFEST_INFO, std::move(info_fields)));
}

array_ptr<const MultiFileColumnDefinition> ParquetManifestWriteSchema::Columns(ParquetManifestKind kind) const {
	D_ASSERT(columns.back().GetIdentifierFieldId() == MANIFEST_INFO);
	return {columns.data(), kind == ParquetManifestKind::ROOT ? columns.size() : columns.size() - 1};
}

vector<Value> ParquetManifestWriteSchema::FileRow(TrackedFileContent content,
                                                  const IcebergTrackedFileFields &file) const {
	vector<Value> values {Value::INTEGER(content),
	                      Value(),
	                      Value(file.location),
	                      Value(file.file_format),
	                      Value::BIGINT(file.file_size_in_bytes),
	                      Value::BIGINT(file.record_count),
	                      file.spec_id ? Value::INTEGER(*file.spec_id) : Value(),
	                      file.sort_order_id ? Value::INTEGER(*file.sort_order_id) : Value()};
	values.resize(columns.size());
	if (legacy_split_offsets_index.IsValid() && file.split_offsets) {
		vector<Value> offsets;
		for (auto offset : *file.split_offsets) {
			offsets.push_back(Value::BIGINT(offset));
		}
		values[legacy_split_offsets_index.GetIndex()] = Value::LIST(LogicalType::BIGINT, std::move(offsets));
	}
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

void ParquetManifestWriteSchema::SetDeletionVector(vector<Value> &row, const IcebergDeletionVectorRef &dv) const {
	auto index = deletion_vector_index.GetIndex();
	auto key =
	    dv.key_metadata ? Value::BLOB(dv.key_metadata->data(), dv.key_metadata->size()) : Value(LogicalType::BLOB);
	row[index] = Value::STRUCT(columns[index].type,
	                           {Value(dv.location), Value::BIGINT(dv.offset), Value::BIGINT(dv.size_in_bytes),
	                            Value::BIGINT(dv.cardinality), std::move(key)});
}

void ParquetManifestWriteSchema::ClearTightStats(vector<Value> &row) const {
	if (tight_stats_index.IsValid()) {
		row[tight_stats_index.GetIndex()] = Value::BOOLEAN(false);
	}
}

vector<Value> ParquetManifestWriteSchema::FileRow(TrackedFileContent content,
                                                  const IcebergTrackedDataFile &file) const {
	auto row = FileRow(content, static_cast<const IcebergTrackedFileFields &>(file));
	if (file.deletion_vector) {
		SetDeletionVector(row, *file.deletion_vector);
	}
	return row;
}

void ParquetManifestWriteSchema::CopyParentFields(vector<Value> &row, DataChunk &chunk, idx_t i) const {
	for (auto &mapping : copied_columns) {
		auto value = chunk.GetValue(mapping.first, i);
		if (stats_index == mapping.second && !value.IsNull()) {
			auto &column = columns[mapping.second];
			auto &source = StructValue::GetChildren(value);
			vector<Value> fields;
			for (idx_t j = 0; j < stats_children.size(); j++) {
				auto &field = source[stats_children[j]];
				auto &type = column.children[j].type;
				if (field.type() == type) {
					fields.push_back(field);
				} else {
					// A bound outside the promoted type's range makes that field's stats unknown.
					fields.push_back(field.DefaultTryCastAs(type).value_or(Value(type)));
				}
			}
			value = Value::STRUCT(column.type, std::move(fields));
		}
		row[mapping.second] = std::move(value);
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

vector<Value> ParquetManifestWriteSchema::NewManifestRow(TrackedFileContent content, const IcebergManifestRef &ref,
                                                         int32_t format_version, const Value &key_metadata) const {
	auto row = FileRow(content, ref);
	SetManifestInfo(row, ref.manifest_info, format_version);
	if (!key_metadata.IsNull()) {
		row[key_index.GetIndex()] = key_metadata;
	}
	return row;
}

void ParquetManifestWriteSchema::SetManifestInfo(vector<Value> &row, const IcebergManifestInfo &info,
                                                 int32_t format_version) const {
	vector<Value> fields {Value::INTEGER(format_version),
	                      Value::INTEGER(info.added_files_count),
	                      Value::INTEGER(info.existing_files_count),
	                      Value::INTEGER(info.modified_files_count),
	                      Value::INTEGER(info.deleted_files_count),
	                      Value::INTEGER(info.replaced_files_count),
	                      Value::BIGINT(info.added_rows_count),
	                      Value::BIGINT(info.existing_rows_count),
	                      Value::BIGINT(info.modified_rows_count),
	                      Value::BIGINT(info.deleted_rows_count),
	                      Value::BIGINT(info.replaced_rows_count),
	                      Value::BIGINT(info.min_sequence_number)};
	if (info.dv) {
		fields.push_back(Value::BLOB_RAW(EncodeMumblingBitmap(*info.dv)));
	}
	if (!row.back().IsNull()) {
		const auto &previous = StructValue::GetChildren(row.back());
		fields.insert(fields.end(), previous.begin() + fields.size(), previous.end());
	} else {
		fields.resize(columns.back().children.size());
	}
	row.back() = Value::STRUCT(columns.back().type, std::move(fields));
}

ParquetManifestWriter::ParquetManifestWriter(const ParquetManifestWriteContext &write, const string &path,
                                             ParquetManifestKind kind)
    : write(write), thread(write.context), execution(write.context, thread, nullptr) {
	CopyInfo info;
	child_list_t<Value> ids;
	vector<Identifier> names;
	vector<LogicalType> types;
	for (const auto &field : write.schema.Columns(kind)) {
		ids.emplace_back(field.name, FieldIds(field));
		names.push_back(field.name);
		types.push_back(field.type);
	}
	info.options["field_ids"].push_back(Value::STRUCT(std::move(ids)));
	info.options["kv_metadata"].push_back(
	    Value::STRUCT({{"schema-id", Value(std::to_string(write.schema.schema_id))},
	                   {"format-version", Value(std::to_string(IcebergTrackedManifestHeader::FORMAT_VERSION))},
	                   {"snapshot-id", Value(std::to_string(write.snapshot.snapshot_id))}}));
	CopyFunctionBindInput input(info, write.copy.function_info);
	bind = write.copy.copy_to_bind(write.context, input, names, types);
	write.created_files.push_back(path);
	global = write.copy.copy_to_initialize_global(write.context, *bind, path);
	local = write.copy.copy_to_initialize_local(execution, *bind);
	write.copy.copy_to_get_written_statistics(write.context, *bind, *global, stats);
	output.Initialize(write.context, types);
}

void ParquetManifestWriter::Append(vector<Value> row, const IcebergTracking &tracking,
                                   optional_ptr<const IcebergManifestTracking> changes) {
	row[TRACKING_INDEX] = TrackingValue(output.data[TRACKING_INDEX].GetType(), tracking, changes);
	auto index = output.size();
	for (idx_t i = 0; i < output.ColumnCount(); i++) {
		output.data[i].Append(row[i].DefaultCastAs(output.data[i].GetType()));
	}
	output.SetChildCardinality(index + 1);
	if (output.size() == STANDARD_VECTOR_SIZE) {
		Flush();
	}
}

int64_t ParquetManifestWriter::Finish() {
	Flush();
	write.copy.copy_to_combine(execution, *bind, *global, *local);
	write.copy.copy_to_finalize(write.context, *bind, *global);
	return NumericCast<int64_t>(stats.file_size_bytes);
}

void ParquetManifestWriter::Flush() {
	if (output.size()) {
		write.copy.copy_to_sink(execution, *bind, *global, *local, output);
		output.Reset();
	}
}

} // namespace duckdb
