#include "catalog/catalog_entry/table/iceberg_table.hpp"
#include "core/metadata/schema/iceberg_field_mapping.hpp"
#include "duckdb/logging/logger.hpp"

namespace duckdb {

//! Table properties that configure a single column. The key ends with the column's full name: the field names on
//! the path to it joined with '.' (e.g. 's.sf', 'l.element', 'm.key'), the name used to look the setting up on write.
static constexpr const char *PER_COLUMN_PROPERTY_PREFIXES[] = {
    "write.metadata.metrics.column.",         "write.parquet.bloom-filter-enabled.column.",
    "write.parquet.bloom-filter-fpp.column.", "write.parquet.bloom-filter-ndv.column.",
    "write.parquet.stats-enabled.column.",    "write.parquet.dict-encoding-enabled.column."};

//! Per-column properties name their column, so they have to follow it: when a field (or the struct, list or map it is
//! nested in) is renamed, its keys move to the new full name, and when a field is dropped, its keys are removed.
static void UpdatePerColumnProperties(IcebergTable &updated_table, IcebergTransactionData &transaction_data,
                                      const IcebergTableSchema &old_schema, const IcebergTableSchema &new_schema) {
	//! Case-insensitive, like the property lookup on write
	case_insensitive_map_t<int32_t> old_field_ids;
	for (auto &field : old_schema.GetFullNames()) {
		old_field_ids.emplace(field.second, field.first);
	}
	unordered_map<int32_t, string> new_full_names;
	for (auto &field : new_schema.GetFullNames()) {
		new_full_names.emplace(field.first, field.second);
	}

	auto &properties = updated_table.GetMetadataMutable().table_properties;
	vector<string> removed_keys;
	case_insensitive_map_t<string> moved_properties;
	for (auto &property : properties) {
		auto &key = property.first;
		for (auto prefix_p : PER_COLUMN_PROPERTY_PREFIXES) {
			const string prefix(prefix_p);
			if (key.size() <= prefix.size() || !StringUtil::CIEquals(key.substr(0, prefix.size()), prefix)) {
				continue;
			}
			auto old_field = old_field_ids.find(key.substr(prefix.size()));
			if (old_field == old_field_ids.end()) {
				break;
			}
			auto new_full_name = new_full_names.find(old_field->second);
			if (new_full_name == new_full_names.end()) {
				removed_keys.push_back(key);
			} else if (new_full_name->second != old_field->first) {
				removed_keys.push_back(key);
				moved_properties[key.substr(0, prefix.size()) + new_full_name->second] = property.second;
			}
			break;
		}
	}
	if (removed_keys.empty()) {
		return;
	}
	transaction_data.TableRemoveProperties(removed_keys);
	for (auto &key : removed_keys) {
		properties.erase(key);
	}
	if (!moved_properties.empty()) {
		transaction_data.TableSetProperties(moved_properties);
		for (auto &property : moved_properties) {
			properties[property.first] = property.second;
		}
	}
}

//! Compare field ids, including children introduced by UNKNOWN -> nested type promotion. A new subtree is added
//! once at its root; Update builds the entries for all its descendants.
static void CollectNameMappingChanges(const IcebergTableSchema &old_schema, const IcebergColumnDefinition &column,
                                      int32_t parent_id, unordered_map<int32_t, string> &renamed,
                                      vector<pair<int32_t, reference<const IcebergColumnDefinition>>> &added) {
	auto old_column = old_schema.TryGetColumnByFieldId(column.id);
	if (!old_column) {
		added.emplace_back(parent_id, column);
		return;
	}
	if (column.name != old_column->name) {
		renamed.emplace(column.id, column.name);
	}
	for (auto &child : column.GetChildren()) {
		CollectNameMappingChanges(old_schema, *child, column.id, renamed, added);
	}
}

//! The name mapping names the fields of data files that have no field ids, so it follows the schema the way Iceberg
//! Java keeps it: a renamed field keeps its old name and gets the new one, an added field gets an entry.
static void UpdateNameMapping(ClientContext &context, IcebergTable &updated_table,
                              IcebergTransactionData &transaction_data, const IcebergTableSchema &old_schema,
                              const IcebergTableSchema &new_schema) {
	auto &properties = updated_table.GetMetadataMutable().table_properties;
	auto mapping = properties.find(IcebergFieldMapping::PROPERTY);
	if (mapping == properties.end()) {
		return;
	}
	unordered_map<int32_t, string> renamed;
	vector<pair<int32_t, reference<const IcebergColumnDefinition>>> added;
	for (auto &column : new_schema.columns) {
		CollectNameMappingChanges(old_schema, *column, IcebergFieldMapping::TABLE_ROOT_ID, renamed, added);
	}
	if (renamed.empty() && added.empty()) {
		return;
	}
	auto updated = IcebergFieldMapping::Update(mapping->second, renamed, added);
	if (!updated) {
		//! As Iceberg Java, the schema change goes through and the mapping is left as it is
		DUCKDB_LOG_WARNING(context,
		                   "Table property '%s' of '%s' is not a valid name mapping, it is not updated for "
		                   "the schema change: %s",
		                   IcebergFieldMapping::PROPERTY, updated_table.name, mapping->second);
		return;
	}
	auto updated_mappings = IcebergFieldMapping::Parse(*updated);
	if (*updated != mapping->second) {
		transaction_data.TableSetProperties({{IcebergFieldMapping::PROPERTY, *updated}});
		mapping->second = *updated;
	}
	//! Scans in this transaction use the parsed mappings without reloading the table from the catalog.
	updated_table.GetMetadataMutable().mappings = std::move(updated_mappings);
}

//! The fields on the way to the field with this id, outermost first. Empty if the schema has no such field.
static vector<reference<const IcebergColumnDefinition>> GetFieldPath(const IcebergTableSchema &schema, idx_t field_id) {
	vector<reference<const IcebergColumnDefinition>> path;
	auto column_index = schema.TryGetColumnIndexByFieldId(field_id);
	if (!column_index) {
		return path;
	}
	reference<const IcebergColumnDefinition> column = *schema.columns[column_index->GetPrimaryIndex()];
	path.push_back(column);
	for (auto &child_index : column_index->GetChildIndexes()) {
		column = *column.get().GetChild(child_index.GetPrimaryIndex());
		path.push_back(column);
	}
	return path;
}

//! The current partition spec, the current sort order and the identifier fields name fields of the schema, so a schema
//! change that drops one of these fields, or makes an identifier field optional, is refused. The fields are looked up
//! by id in both schemas, which covers a field that is dropped or made optional through the struct that holds it.
static void VerifyReferencedFieldsKept(const IcebergTableMetadata &table_metadata, const IcebergTableSchema &old_schema,
                                       const IcebergTableSchema &new_schema) {
	//! 'changed' is the column that the statement names, 'field' the field in it that the table relies on
	auto refuse = [&](const string &action, const IcebergColumnDefinition &changed,
	                  const IcebergColumnDefinition &field, const string &reason) {
		auto changed_name = old_schema.GetFullColumnName(static_cast<idx_t>(changed.id));
		if (changed.id == field.id) {
			throw CatalogException("Can't %s column '%s' as it is %s", action, changed_name, reason);
		}
		throw CatalogException("Can't %s column '%s' as it holds '%s', which is %s", action, changed_name,
		                       old_schema.GetFullColumnName(static_cast<idx_t>(field.id)), reason);
	};
	//! 'path' leads to a field that the table relies on. The column that the statement drops is the outermost field
	//! on it that is gone.
	auto verify_not_dropped = [&](const vector<reference<const IcebergColumnDefinition>> &path, const string &reason) {
		for (auto &column : path) {
			if (!new_schema.TryGetColumnByFieldId(static_cast<idx_t>(column.get().id))) {
				refuse("drop", column, path.back(), reason);
			}
		}
	};

	for (auto &partition_field : table_metadata.GetLatestPartitionSpec().GetFields()) {
		// V1 partition evolution leaves a void field behind when a partition key is removed.
		if (partition_field.transform.Type() == IcebergTransformType::VOID_TRANSFORM) {
			continue;
		}
		verify_not_dropped(GetFieldPath(old_schema, partition_field.source_id),
		                   StringUtil::Format("referenced by the current partition spec's field: '%s' (field id: %d)",
		                                      partition_field.GetPartitionSpecFieldName(),
		                                      partition_field.partition_field_id));
	}
	if (table_metadata.HasSortOrder()) {
		auto &sort_order = table_metadata.GetLatestSortOrder();
		for (auto &sort_field : sort_order.fields) {
			verify_not_dropped(
			    GetFieldPath(old_schema, static_cast<idx_t>(sort_field.source_id)),
			    StringUtil::Format("referenced by sort order %d (transform: %s, direction: %s, null_order: %s)",
			                       sort_order.sort_order_id, sort_field.transform.RawType(), sort_field.direction,
			                       sort_field.null_order));
		}
	}
	for (auto identifier_field_id : old_schema.identifier_field_ids) {
		const string reason = "an identifier field";
		auto path = GetFieldPath(old_schema, static_cast<idx_t>(identifier_field_id));
		verify_not_dropped(path, reason);
		//! An identifier field is required, and so is every struct that holds it
		for (auto &column : path) {
			auto new_column = new_schema.TryGetColumnByFieldId(static_cast<idx_t>(column.get().id));
			if (column.get().required && !new_column->required) {
				refuse("drop NOT NULL on", column, path.back(), reason);
			}
		}
	}
}

void IcebergTable::IntroduceNewSchema(ClientContext &context, IcebergTransactionData &transaction_data,
                                      shared_ptr<IcebergTableSchema> new_schema, IcebergSchemaChange change) {
	auto &old_schema = GetMetadataMutable().GetLatestSchema();
	//! A replacement brings its own partition spec and sort order, ALTER keeps the ones the table has
	if (change != IcebergSchemaChange::REPLACE_DEFINITION) {
		VerifyReferencedFieldsKept(GetMetadataMutable(), old_schema, *new_schema);
	}
	auto &schemas = GetMetadataMutable().GetSchemasMutable();
	auto new_schema_id = static_cast<int32_t>(GetMaxSchemaId() + 1);
	new_schema->schema_id = new_schema_id;
	auto &result_schema = schemas.AddSchemaOrGetExisting(std::move(new_schema));
	if (result_schema.schema_id == new_schema_id) {
		CreateSchemaVersion(result_schema);
		transaction_data.TableAddSchema(new_schema_id, change);
	} else {
		transaction_data.TableSetCurrentSchema(result_schema.schema_id, change);
	}
	GetMetadataMutable().SetCurrentSchemaId(result_schema.schema_id);

	//! ALTER maintains schema-dependent properties, replacement preserves them unless explicitly supplied.
	if (change != IcebergSchemaChange::REPLACE_DEFINITION) {
		UpdatePerColumnProperties(*this, transaction_data, old_schema, result_schema);
		UpdateNameMapping(context, *this, transaction_data, old_schema, result_schema);
	}
}

} // namespace duckdb
