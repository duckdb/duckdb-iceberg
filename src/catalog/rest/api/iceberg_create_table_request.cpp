#include "storage/metadata/iceberg_schema_json.hpp"
#include "catalog/rest/api/iceberg_create_table_request.hpp"

#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/common/enums/catalog_type.hpp"
#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/external_file_cache/caching_file_system.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/planner/expression_binder/constant_binder.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/execution/expression_executor.hpp"

#include "catalog/transaction/iceberg_add_snapshot.hpp"
#include "core/metadata/partition/iceberg_partition_spec.hpp"
#include "common/iceberg_type.hpp"
#include "common/iceberg_default.hpp"

namespace duckdb {

IcebergCreateTableRequest::IcebergCreateTableRequest(string name_p, shared_ptr<IcebergTableSchema> schema_p,
                                                     IcebergPartitionSpec partition_spec_p,
                                                     IcebergSortOrder sort_order_p, idx_t iceberg_version_p,
                                                     case_insensitive_map_t<string> table_properties_p,
                                                     string location_p)
    : name(std::move(name_p)), schema(std::move(schema_p)), partition_spec(std::move(partition_spec_p)),
      sort_order(std::move(sort_order_p)), iceberg_version(iceberg_version_p),
      table_properties(std::move(table_properties_p)), location(std::move(location_p)) {
}

unique_ptr<IcebergColumnDefinition>
IcebergCreateTableRequest::CreateIcebergColumn(const ColumnDefinition &column_def, IcebergDefaultBinder &default_binder,
                                               bool required, const std::function<idx_t(void)> &next_field_id,
                                               idx_t iceberg_version) {
	const auto &name = column_def.Name();
	const auto &logical_type = column_def.GetType();
	auto minimum_version = IcebergTypeHelper::MinimumFormatVersion(logical_type);
	if (static_cast<idx_t>(minimum_version) > iceberg_version) {
		throw InvalidInputException("Column '%s' of type %s requires Iceberg format-version %d, the table uses %d",
		                            name.GetIdentifierName(), logical_type.ToString(), minimum_version,
		                            iceberg_version);
	}

	Value default_value;
	if (column_def.HasDefaultValue()) {
		auto &default_expr = column_def.DefaultValue();
		default_value = default_binder.Evaluate(default_expr, logical_type);
		if (iceberg_version < 3 && !default_value.IsNull()) {
			throw InvalidInputException("non-null DEFAULT values are not supported for <V3 tables");
		}
	}

	auto rest_type = IcebergSchemaJSON::CreateIcebergRestType(name.GetIdentifierName(), logical_type, required, "",
	                                                          default_value, next_field_id, iceberg_version);
	auto iceberg_column_def = IcebergColumnDefinition::ParseStructField(rest_type);
	return iceberg_column_def;
}

shared_ptr<IcebergTableSchema> IcebergCreateTableRequest::CreateIcebergSchema(
    ClientContext &context, const IcebergTableMetadata &table_metadata, const ColumnList &columns,
    optional_ptr<const vector<unique_ptr<Constraint>>> constraints_p, int32_t &last_column_id) {
	auto schema = make_shared_ptr<IcebergTableSchema>();
	schema->schema_id = table_metadata.GetCurrentSchemaId();

	// TODO: this can all be refactored out
	//  this makes the IcebergTableSchema, and we use that to dump data to JSON.
	//  we can just directly dump it to json.
	auto column_iterator = columns.Logical();
	int32_t field_id = 1;

	auto next_field_id = [&field_id]() -> idx_t {
		return field_id++;
	};

	unordered_set<idx_t> required_columns;
	if (constraints_p) {
		auto &constraints = *constraints_p;
		for (auto &constraint : constraints) {
			if (constraint->type != ConstraintType::NOT_NULL) {
				continue;
			}
			auto &not_null_constraint = constraint->Cast<NotNullConstraint>();
			if (!not_null_constraint.index.IsValid()) {
				continue;
			}
			required_columns.insert(not_null_constraint.index.index);
		}
	}

	IcebergDefaultBinder binder(context);
	for (auto column = column_iterator.begin(); column != column_iterator.end(); ++column) {
		auto &column_def = *column;
		const bool required = required_columns.count(column.pos);

		auto iceberg_column_def =
		    CreateIcebergColumn(column_def, binder, required, next_field_id, table_metadata.iceberg_version);
		schema->columns.push_back(std::move(iceberg_column_def));
	}
	last_column_id = field_id - 1;
	return schema;
}

static void AssignFieldIds(const vector<unique_ptr<IcebergColumnDefinition>> &columns, const string &parent,
                           unordered_map<string, int32_t> &ids, int32_t &last_id) {
	// Iceberg assigns sibling IDs before descending into structs, list elements or map keys/values
	for (auto &column : columns) {
		auto name = parent.empty() ? column->name : parent + "." + column->name;
		auto existing = ids.find(name);
		if (existing != ids.end()) {
			column->id = existing->second;
		} else {
			last_id = NumericCast<int32_t>(static_cast<int64_t>(last_id) + 1);
			column->id = last_id;
			ids.emplace(std::move(name), last_id);
		}
	}
	for (auto &column : columns) {
		auto name = parent.empty() ? column->name : parent + "." + column->name;
		AssignFieldIds(column->GetChildren(), name, ids, last_id);
	}
}

int32_t IcebergCreateTableRequest::AssignReplacementFieldIds(IcebergTableSchema &schema,
                                                             const IcebergTableMetadata &metadata) {
	unordered_map<string, int32_t> ids;
	for (auto &field : metadata.GetLatestSchema().GetFullNames()) {
		if (!ids.emplace(field.second, field.first).second) {
			throw InvalidConfigurationException("Invalid schema: multiple fields for name %s", field.second);
		}
	}
	unordered_set<string> replacement_names;
	for (auto &field : schema.GetFullNames()) {
		if (!replacement_names.insert(field.second).second) {
			throw InvalidConfigurationException("Invalid schema: multiple fields for name %s", field.second);
		}
	}
	vector<string> identifier_names;
	for (auto field_id : schema.identifier_field_ids) {
		identifier_names.push_back(schema.GetFullColumnName(field_id));
	}
	auto last_id = NumericCast<int32_t>(metadata.GetLastColumnId());
	schema.InvalidateSourceIdMap();
	AssignFieldIds(schema.columns, string(), ids, last_id);
	for (idx_t i = 0; i < identifier_names.size(); i++) {
		schema.identifier_field_ids[i] = ids.at(identifier_names[i]);
	}
	schema.last_column_id = last_id;
	return last_id;
}

string IcebergCreateTableRequest::CreateTableToJSON(bool stage_create) const {
	JSONWriter writer;
	auto root_object = writer.CreateObject();
	writer.SetRoot(root_object);

	// If stage create is supported, create the table with stage_create = true and the table update will
	// commit the table.
	root_object.Add("stage-create", writer.CreateBoolean(stage_create));
	root_object.AddString("name", name);
	auto schema_json = writer.CreateObject();
	root_object.Add("schema", schema_json);
	if (!schema) {
		throw InternalException("Attempted to create a CreateTableRequest without a schema payload");
	}
	IcebergSchemaJSON::PopulateSchema(writer, schema_json, *schema);

	auto partition_spec_json = writer.CreateObject();
	root_object.Add("partition-spec", partition_spec_json);
	partition_spec_json.Add("spec-id", writer.CreateUnsignedInteger(0));
	partition_spec_json.AddString("type", "struct");
	auto fields_arr = writer.CreateArray();
	partition_spec_json.Add("fields", fields_arr);

	for (auto &field : partition_spec.fields) {
		auto field_obj = writer.CreateObject();
		fields_arr.Append(field_obj);
		field_obj.AddString("name", field.GetPartitionSpecFieldName());
		field_obj.AddString("transform", field.transform.RawType());
		field_obj.Add("source-id", writer.CreateSignedInteger(field.source_id));
		field_obj.Add("field-id", writer.CreateSignedInteger(field.partition_field_id));
	}

	root_object.Add("write-order", sort_order.ToJSON(writer));

	auto properties = writer.CreateObject();
	root_object.Add("properties", properties);
	properties.AddString("format-version", std::to_string(iceberg_version));
	for (auto &property : table_properties) {
		properties.AddString(property.first, property.second);
	}
	if (!location.empty()) {
		root_object.AddString("location", location);
	}
	return writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);
}

} // namespace duckdb
