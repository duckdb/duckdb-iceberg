#include "catalog/catalog_entry/table/iceberg_table.hpp"
#include "catalog/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "catalog/iceberg_catalog.hpp"
#include "catalog/rest/api/iceberg_create_table_request.hpp"
#include "catalog/transaction/iceberg_transaction.hpp"
#include "common/iceberg_decimal.hpp"
#include "common/iceberg_default.hpp"
#include "storage/metadata/iceberg_schema_json.hpp"

#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/parsed_data/comment_on_column_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression_binder/table_function_binder.hpp"

namespace duckdb {
namespace {

static optional_ptr<const IcebergSortOrderField>
FindCurrentSortOrderFieldBySourceId(const IcebergTableMetadata &table_metadata, idx_t column_id,
                                    int32_t &sort_order_id) {
	if (!table_metadata.HasSortOrder()) {
		return nullptr;
	}
	auto &sort_order = table_metadata.GetLatestSortOrder();
	if (sort_order.fields.empty()) {
		return nullptr;
	}
	for (auto &sort_field : sort_order.fields) {
		if (sort_field.source_id != column_id) {
			continue;
		}
		sort_order_id = sort_order.sort_order_id;
		return sort_field;
	}
	return nullptr;
}

static void VerifySchemaEvolution(const IcebergTableMetadata &table_metadata, const IcebergColumnDefinition &column,
                                  const LogicalType &target_type) {
	auto &original_type = column.type;

	string extra_info;
	int32_t sort_order_id;
	auto sort_order_field = FindCurrentSortOrderFieldBySourceId(table_metadata, column.id, sort_order_id);
	if (sort_order_field) {
		extra_info = StringUtil::Format(
		    " (there is a sort order that refers to the column (sort_order_id: %d, transform: %s, direction: %s, "
		    "null_order: %s))",
		    sort_order_id, sort_order_field->transform.RawType(), sort_order_field->direction,
		    sort_order_field->null_order);
		auto error = StringUtil::Format("Column '%s' of type '%s' can't be altered to type '%s'%s", column.name,
		                                original_type.ToString(), target_type.ToString(), extra_info);
		throw CatalogException(error);
	}
	switch (original_type.id()) {
	case LogicalTypeId::SQLNULL: {
		//! UNKNOWN can be upgraded to anything
		return;
	}
	case LogicalTypeId::DECIMAL: {
		if (target_type.id() != LogicalTypeId::DECIMAL) {
			break;
		}
		// the new type is stored as is: it has to be a decimal that Iceberg can represent
		IcebergDecimal::Verify(target_type);
		auto width = DecimalType::GetWidth(original_type);
		auto scale = DecimalType::GetScale(original_type);

		auto other_width = DecimalType::GetWidth(target_type);
		auto other_scale = DecimalType::GetScale(target_type);

		if (scale != other_scale) {
			extra_info = "(DECIMAL evolution has to preserve the original scale, for reference: DECIMAL(width, scale))";
			break;
		}
		if (other_width < width) {
			extra_info =
			    "(DECIMAL evolution can only increase the width, not lower it, for reference: DECIMAL(width, scale))";
			break;
		}
		return;
	}
	case LogicalTypeId::INTEGER: {
		if (target_type.id() != LogicalTypeId::BIGINT) {
			break;
		}
		return;
	}
	case LogicalTypeId::FLOAT: {
		if (target_type.id() != LogicalTypeId::DOUBLE) {
			break;
		}
		return;
	}
	case LogicalTypeId::DATE: {
		if (target_type.id() == LogicalTypeId::TIMESTAMP || target_type.id() == LogicalTypeId::TIMESTAMP_NS) {
			auto &partition_spec = table_metadata.GetLatestPartitionSpec();
			auto partition_field = partition_spec.TryGetFieldBySourceId(column.id);
			if (partition_field) {
				extra_info = StringUtil::Format(
				    " (there is a partition field that refers to the column (name: %s, partition_field_id: %d))",
				    partition_field->GetPartitionSpecFieldName(), partition_field->partition_field_id);
				break;
			}
			// Promotion of `date` to `timestamp` or `timestamp_ns` is only valid for
			// format version 3 and later (see the Iceberg spec's type promotion table).
			if (table_metadata.iceberg_version >= 3) {
				return;
			}
			extra_info =
			    StringUtil::Format(" (DATE to %s is an Iceberg V3 feature)",
			                       target_type.id() == LogicalTypeId::TIMESTAMP_NS ? "TIMESTAMP_NS" : "TIMESTAMP");
			break;
		}
		break;
	}
	default:
		break;
	}
	auto error = StringUtil::Format("Column '%s' of type '%s' can't be altered to type '%s'%s", column.name,
	                                original_type.ToString(), target_type.ToString(), extra_info);
	throw CatalogException(error);
}

//! Iceberg doesn't allow changing a map's key, so a column path through one is refused
static void ThrowIfMapKey(const IcebergTableSchema &schema, const vector<Identifier> &column_path) {
	auto column = schema.GetFromPath({column_path[0]}, nullptr);
	for (idx_t i = 1; column && i < column_path.size(); i++) {
		if (column->type.id() == LogicalTypeId::VARIANT) {
			return;
		}
		if (column->type.id() == LogicalTypeId::MAP &&
		    StringUtil::CIEquals(column_path[i].GetIdentifierName(), "key")) {
			throw CatalogException("Cannot alter '%s': map keys can't be changed",
			                       StringUtil::Join(IdentifiersToStrings(column_path), "."));
		}
		column = column->GetChild(column_path[i].GetIdentifierName());
	}
}

static void ThrowIfMapKey(const IcebergTableSchema &schema, const ParsedExpression &expression) {
	ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(
	    expression, [&](const ColumnRefExpression &colref) { ThrowIfMapKey(schema, colref.ColumnNames()); });
}

static void RenameTable(ClientContext &context, IcebergTransaction &transaction, IcebergTable &table,
                        RenameTableInfo &rename_table_info) {
	rename_table_info.new_table_name =
	    Identifier(table.catalog.FoldIdentifier(rename_table_info.new_table_name.GetIdentifierName()));
	auto &new_name = rename_table_info.new_table_name;

	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(new_name));
	auto other_catalog_entry = table.schema.tables.GetEntry(context, lookup);
	if (other_catalog_entry) {
		//! The table exists at this point, check if it was deleted/renamed in the transaction
		auto &other_table_entry = other_catalog_entry->Cast<IcebergTableSchemaVersion>();
		auto &other_table_info = other_table_entry.table_info;
		auto other_table_id = other_table_info.GetEntryId();
		auto state = transaction.GetLatestTableState(other_table_id);
		if (!state || state->IsAlive()) {
			throw CatalogException("Table with name \"%s\" already exists!", new_name.GetIdentifierName());
		}
		D_ASSERT(state && state->IsDroppedOrRenamed());
	}
	transaction.RenameTable(context, table, new_name.GetIdentifierName());
}

//! Applies one statement to the transaction's writable table.
class TableAlter {
public:
	TableAlter(ClientContext &context, IcebergTable &table, IcebergTransaction &transaction)
	    : context(context), table(table), transaction_data(table.GetOrCreateTransactionData(transaction)),
	      current_schema(table.GetMetadataMutable().GetLatestSchema()) {
	}
	void Apply(AlterInfo &info);

private:
	void SetColumnComment(const SetColumnCommentInfo &comment_info);
	void SetPartitionedBy(const SetPartitionedByInfo &partition_info);
	void SetSortedBy(const SetSortedByInfo &sort_info);
	void AddColumn(const AddColumnInfo &add_column_info);
	void RemoveColumn(const RemoveColumnInfo &remove_column_info);
	void ChangeColumnType(const ChangeColumnTypeInfo &change_type_info);
	void DropNotNull(const DropNotNullInfo &drop_not_null_info);
	void RenameColumn(const RenameColumnInfo &rename_info);
	void SetTableOptions(const SetTableOptionsInfo &set_options_info);
	void ResetTableOptions(const ResetTableOptionsInfo &reset_options_info);
	void SetDefault(const SetDefaultInfo &set_default_info);
	void AddField(const AddFieldInfo &add_field_info);
	void RenameField(const RenameFieldInfo &rename_field_info);
	void RemoveField(const RemoveFieldInfo &remove_field_info);

	ClientContext &context;
	IcebergTable &table;
	IcebergTransactionData &transaction_data;
	const IcebergTableSchema &current_schema;
};

void TableAlter::Apply(AlterInfo &info) {
	if (info.type == AlterType::SET_COLUMN_COMMENT) {
		return SetColumnComment(info.Cast<SetColumnCommentInfo>());
	}
	if (info.type != AlterType::ALTER_TABLE) {
		throw NotImplementedException("Only ALTER TABLE is supported for Iceberg");
	}
	auto &alter_table_info = info.Cast<AlterTableInfo>();
	switch (alter_table_info.alter_table_type) {
	case AlterTableType::SET_PARTITIONED_BY:
		return SetPartitionedBy(alter_table_info.Cast<SetPartitionedByInfo>());
	case AlterTableType::SET_SORTED_BY:
		return SetSortedBy(alter_table_info.Cast<SetSortedByInfo>());
	case AlterTableType::ADD_COLUMN:
		return AddColumn(alter_table_info.Cast<AddColumnInfo>());
	case AlterTableType::REMOVE_COLUMN:
		return RemoveColumn(alter_table_info.Cast<RemoveColumnInfo>());
	case AlterTableType::ALTER_COLUMN_TYPE:
		return ChangeColumnType(alter_table_info.Cast<ChangeColumnTypeInfo>());
	case AlterTableType::SET_NOT_NULL:
		// Column integrity is not transactionally guaranteed by Iceberg catalogs during SET NOT NULL
		throw InvalidInputException("Cannot change nullable column to non-nullable");
	case AlterTableType::DROP_NOT_NULL:
		return DropNotNull(alter_table_info.Cast<DropNotNullInfo>());
	case AlterTableType::RENAME_COLUMN:
		return RenameColumn(alter_table_info.Cast<RenameColumnInfo>());
	case AlterTableType::SET_TABLE_OPTIONS:
		return SetTableOptions(alter_table_info.Cast<SetTableOptionsInfo>());
	case AlterTableType::RESET_TABLE_OPTIONS:
		return ResetTableOptions(alter_table_info.Cast<ResetTableOptionsInfo>());
	case AlterTableType::SET_DEFAULT:
		return SetDefault(alter_table_info.Cast<SetDefaultInfo>());
	case AlterTableType::ADD_FIELD:
		return AddField(alter_table_info.Cast<AddFieldInfo>());
	case AlterTableType::RENAME_FIELD:
		return RenameField(alter_table_info.Cast<RenameFieldInfo>());
	case AlterTableType::REMOVE_FIELD:
		return RemoveField(alter_table_info.Cast<RemoveFieldInfo>());
	default:
		throw NotImplementedException("Alter table type not supported: %s",
		                              EnumUtil::ToString(alter_table_info.alter_table_type));
	}
}

void TableAlter::SetColumnComment(const SetColumnCommentInfo &comment_info) {
	auto new_schema = current_schema.Copy();

	auto column_p = new_schema->GetMutableFromPath({comment_info.column_name}, nullptr);
	if (!column_p) {
		throw CatalogException("Column with name '%s' does not exist on the table '%s', COMMENT ON COLUMN failed",
		                       comment_info.column_name.GetIdentifierName(), table.name);
	}

	auto &column = *column_p;
	column.doc = std::nullopt;
	if (!comment_info.comment_value.IsNull()) {
		column.doc = comment_info.comment_value.GetValue<string>();
	}

	table.IntroduceNewSchema(context, transaction_data, std::move(new_schema));
}

void TableAlter::SetPartitionedBy(const SetPartitionedByInfo &partition_info) {
	for (auto &partition_key : partition_info.partition_keys) {
		ThrowIfMapKey(current_schema, *partition_key);
	}
	if (table.GetMetadataMutable().iceberg_version < 2) {
		throw NotImplementedException("Partition evolution on Iceberg V%d tables",
		                              table.GetMetadataMutable().iceberg_version);
	}

	// Ensure schema is the same as current
	transaction_data.TableAddAssertCurrentSchemaId();

	table.SetPartitionedBy(transaction_data.transaction, partition_info.partition_keys, current_schema);
}

void TableAlter::SetSortedBy(const SetSortedByInfo &sort_info) {
	for (auto &order : sort_info.orders) {
		ThrowIfMapKey(current_schema, *order.expression);
	}

	// Ensure schema is the same as current
	transaction_data.TableAddAssertCurrentSchemaId();

	table.SetSortedBy(context, transaction_data.transaction, sort_info.orders, current_schema);
}

void TableAlter::AddColumn(const AddColumnInfo &add_column_info) {
	auto &column_definition = add_column_info.new_column;
	if (add_column_info.if_column_not_exists) {
		for (auto &col : current_schema.columns) {
			if (col->name == column_definition.GetName()) {
				return;
			}
		}
	}

	auto &last_column_id = table.GetMetadataMutable().last_column_id;
	if (!last_column_id.IsValid()) {
		throw InvalidConfigurationException("No last_column_id when trying to ADD COLUMN %s",
		                                    add_column_info.GetQualifiedName().Name());
	}
	auto field_id = last_column_id.GetIndex() + 1;
	auto next_field_id = [&field_id]() -> idx_t {
		return field_id++;
	};

	IcebergDefaultBinder binder(context);
	auto new_iceberg_column = IcebergCreateTableRequest::CreateIcebergColumn(
	    column_definition, binder, false, next_field_id, table.GetMetadataMutable().iceberg_version);
	last_column_id = field_id - 1;

	auto new_schema = current_schema.Copy();
	new_schema->columns.push_back(std::move(new_iceberg_column));

	table.IntroduceNewSchema(context, transaction_data, std::move(new_schema));
}

void TableAlter::RemoveColumn(const RemoveColumnInfo &remove_column_info) {
	auto &to_remove_column = remove_column_info.removed_column;

	if (remove_column_info.cascade) {
		throw NotImplementedException("CASCADE is not implemented for Iceberg table DROP COLUMN");
	}

	optional_idx column_id;
	auto new_schema = current_schema.RemoveColumn(to_remove_column.GetIdentifierName(), column_id);
	const bool column_exists = column_id.IsValid();
	if (!column_exists) {
		if (!remove_column_info.if_column_exists) {
			throw CatalogException("Attempted to drop column '%s' from table '%s', but no column by this name exists "
			                       "in the current schema (id: %d)",
			                       to_remove_column.GetIdentifierName(), table.name, current_schema.schema_id);
		}
		//! Column doesn't exist, just return
		return;
	}

	if (new_schema->columns.empty()) {
		throw CatalogException("Cannot drop column: table '%s' only has one column remaining!", table.name);
	}

	table.IntroduceNewSchema(context, transaction_data, std::move(new_schema));
	transaction_data.drops_field = true;
}

void TableAlter::ChangeColumnType(const ChangeColumnTypeInfo &change_type_info) {
	ThrowIfMapKey(current_schema, change_type_info.column_path);

	auto new_schema = current_schema.Copy();

	if (change_type_info.expression->GetExpressionType() != ExpressionType::OPERATOR_CAST) {
		throw NotImplementedException("ALTER TYPE with a USING expression is not supported for Iceberg tables");
	}
	auto &cast = change_type_info.expression->Cast<CastExpression>();
	if (cast.Child().GetExpressionType() != ExpressionType::COLUMN_REF || cast.IsTryCast()) {
		throw NotImplementedException("ALTER TYPE with a USING expression is not supported for Iceberg tables");
	}
	auto &column_path = cast.Child().Cast<ColumnRefExpression>().ColumnNames();
	if (column_path != change_type_info.column_path) {
		throw NotImplementedException("ALTER TYPE with a USING expression is not supported for Iceberg tables");
	}
	auto column_p = new_schema->GetMutableFromPath(column_path, nullptr);
	if (!column_p) {
		throw BinderException("Table \"%s\" does not have a column with name \"%s\"", table.name,
		                      StringUtil::Join(IdentifiersToStrings(column_path), "."));
	}
	auto &column = *column_p;
	VerifySchemaEvolution(table.GetMetadataMutable(), column, change_type_info.target_type);
	if (column.type.id() == LogicalTypeId::SQLNULL) {
		// Preserve the existing field ID, but allocate fresh IDs for any new nested fields.
		auto &last_column_id = table.GetMetadataMutable().last_column_id;
		if (!last_column_id.IsValid()) {
			throw InvalidConfigurationException("No last_column_id when evolving UNKNOWN column %s", column.name);
		}
		auto field_id = last_column_id.GetIndex() + 1;
		bool root = true;
		auto next_field_id = [&]() -> idx_t {
			if (root) {
				root = false;
				return column.id;
			}
			return field_id++;
		};
		auto rest_field = IcebergSchemaJSON::CreateIcebergRestType(column.name, change_type_info.target_type,
		                                                           column.required, "", Value(), next_field_id,
		                                                           table.GetMetadataMutable().iceberg_version);
		auto new_column = IcebergColumnDefinition::ParseStructField(rest_field);
		column.type = new_column->type;
		for (auto &child : new_column->GetChildren()) {
			column.AddChild(child->Copy());
		}
		last_column_id = field_id - 1;
		if (column.initial_default) {
			column.initial_default = make_uniq<Value>(column.type);
		}
		if (column.write_default) {
			column.write_default = make_uniq<Value>(column.type);
		}
	}
	column.type = change_type_info.target_type;
	column.RewriteType();

	table.IntroduceNewSchema(context, transaction_data, std::move(new_schema));
}

void TableAlter::DropNotNull(const DropNotNullInfo &drop_not_null_info) {
	ThrowIfMapKey(current_schema, drop_not_null_info.column_path);

	auto new_schema = current_schema.Copy();

	auto column = new_schema->GetMutableFromPath(drop_not_null_info.column_path, nullptr);
	if (!column) {
		throw BinderException("Binder Error: Table \"%s\" does not have a column with name \"%s\"",
		                      drop_not_null_info.GetQualifiedName().ToString(),
		                      drop_not_null_info.column_path.back().GetIdentifierName());
	}
	column->required = false;

	table.IntroduceNewSchema(context, transaction_data, std::move(new_schema));
}

void TableAlter::RenameColumn(const RenameColumnInfo &rename_info) {
	auto &column_name = rename_info.old_name;
	auto &new_name = rename_info.new_name;

	auto new_schema = current_schema.Copy();

	auto column_p = new_schema->GetMutableFromPath({column_name}, nullptr);
	if (!column_p) {
		throw BinderException("Column with name '%s' does not exist on the table '%s', RENAME COLUMN failed",
		                      column_name.GetIdentifierName(), table.name);
	}
	auto collision_column_p = new_schema->GetMutableFromPath({new_name}, nullptr);
	if (collision_column_p) {
		throw BinderException("Column with name '%s' already exists on the table '%s', RENAME COLUMN failed",
		                      new_name.GetIdentifierName(), table.name);
	}
	auto &column = *column_p;
	column.name = new_name.GetIdentifierName();
	column.RewriteType();

	table.IntroduceNewSchema(context, transaction_data, std::move(new_schema));
}

void TableAlter::SetTableOptions(const SetTableOptionsInfo &set_options_info) {
	auto binder_ptr = Binder::CreateBinder(context);
	TableFunctionBinder property_binder(*binder_ptr, context, "SET TABLE OPTIONS");

	optional_idx new_format_version;
	case_insensitive_map_t<string> new_properties;

	for (auto &option : set_options_info.table_options) {
		auto &key = option.first;
		auto expr_copy = option.second->Copy();
		auto bound_expr = property_binder.Bind(expr_copy);
		if (bound_expr->HasParameter()) {
			throw ParameterNotResolvedException();
		}
		auto val = ExpressionExecutor::EvaluateScalar(context, *bound_expr, true);
		if (val.IsNull()) {
			throw BinderException("NULL is not supported as a valid option for '%s'", key);
		}

		if (StringUtil::CIEquals(key, "format-version")) {
			auto casted_val = val.DefaultTryCastAs(LogicalType::INTEGER, nullptr, true);
			if (!casted_val) {
				throw InvalidInputException("Can't cast 'format-version' property (%s) to INTEGER", val.ToString());
			}
			new_format_version = casted_val->GetValue<int32_t>();
		} else {
			IcebergTableMetadata::VerifyNotReservedProperty(key, "ALTER TABLE ... SET");
			auto casted_val = val.DefaultTryCastAs(LogicalType::VARCHAR, nullptr, true);
			if (!casted_val) {
				throw InvalidInputException("Can't cast '%s' property (%s) to VARCHAR", key, val.ToString());
			}
			new_properties[key] = casted_val->GetValue<string>();
		}
	}

	if (new_format_version.IsValid()) {
		auto current_version = table.GetMetadataMutable().iceberg_version;
		if ((int32_t)new_format_version.GetIndex() < current_version) {
			throw InvalidInputException("Cannot downgrade format-version from %d to %d", current_version,
			                            new_format_version.GetIndex());
		}
		if ((int32_t)new_format_version.GetIndex() > MAX_ICEBERG_APPEND_VERSION) {
			throw InvalidInputException("Cannot upgrade format-version to %d, the highest supported version is %d",
			                            new_format_version.GetIndex(), MAX_ICEBERG_APPEND_VERSION);
		}
		table.GetMetadataMutable().iceberg_version = (int32_t)new_format_version.GetIndex();
		transaction_data.TableAddUpradeFormatVersion();
	}

	if (!new_properties.empty()) {
		transaction_data.TableSetProperties(new_properties);
		for (auto &prop : new_properties) {
			table.GetMetadataMutable().table_properties[prop.first] = prop.second;
		}
	}
}

void TableAlter::ResetTableOptions(const ResetTableOptionsInfo &reset_options_info) {
	vector<string> properties_to_remove(reset_options_info.table_options.begin(),
	                                    reset_options_info.table_options.end());
	if (!properties_to_remove.empty()) {
		transaction_data.TableRemoveProperties(properties_to_remove);
		for (auto &key : properties_to_remove) {
			table.GetMetadataMutable().table_properties.erase(key);
		}
	}
}

void TableAlter::SetDefault(const SetDefaultInfo &set_default_info) {
	ThrowIfMapKey(current_schema, set_default_info.column_path);
	auto &column_path = set_default_info.column_path;
	auto &expression = set_default_info.expression;

	auto new_schema = current_schema.Copy();

	auto column_p = new_schema->GetMutableFromPath(column_path, nullptr);
	if (!column_p) {
		throw BinderException("Binder Error: Table \"%s\" does not have a column with name \"%s\"", table.name,
		                      column_path.back().GetIdentifierName());
	}
	auto &column = *column_p;

	IcebergDefaultBinder binder(context);
	auto default_constant_value = binder.Evaluate(expression.get(), column.type);
	column.SetWriteDefault(default_constant_value, table.GetMetadataMutable().iceberg_version);

	table.IntroduceNewSchema(context, transaction_data, std::move(new_schema));
}

void TableAlter::AddField(const AddFieldInfo &add_field_info) {
	ThrowIfMapKey(current_schema, add_field_info.column_path);
	auto &parent_path = add_field_info.column_path;
	auto &new_field = add_field_info.new_field;
	auto &if_field_not_exists = add_field_info.if_field_not_exists;

	auto new_schema = current_schema.Copy();

	auto column_path = parent_path;
	column_path.emplace_back(new_field.GetName());

	auto parent_p = new_schema->GetMutableFromPath(parent_path, nullptr);
	if (!parent_p) {
		throw CatalogException(
		    "The parent column ('%s') does not exist on the table '%s', ADD COLUMN failed to add a new field",
		    StringUtil::Join(IdentifiersToStrings(parent_path), "."), table.name);
	}
	auto &parent = *parent_p;

	auto column_p = new_schema->GetMutableFromPath(column_path, nullptr);
	if (column_p) {
		if (if_field_not_exists) {
			return;
		}
		throw CatalogException(
		    "The column ('%s') already exists on the table '%s', ADD COLUMN failed to add a new field",
		    StringUtil::Join(IdentifiersToStrings(column_path), "."), table.name);
	}

	if (parent.type.id() != LogicalTypeId::STRUCT) {
		throw CatalogException("Can't add field '%s' to column '%s', because the parent is not a struct (type: %s)",
		                       new_field.GetName().GetIdentifierName(),
		                       StringUtil::Join(IdentifiersToStrings(parent_path), "."), parent.type.ToString());
	}

	auto &last_column_id = table.GetMetadataMutable().last_column_id;
	if (!last_column_id.IsValid()) {
		throw InvalidConfigurationException("No last_column_id when trying to ADD COLUMN %s",
		                                    StringUtil::Join(IdentifiersToStrings(column_path), "."));
	}
	auto field_id = last_column_id.GetIndex() + 1;
	auto next_field_id = [&field_id]() -> idx_t {
		return field_id++;
	};

	IcebergDefaultBinder binder(context);
	auto new_iceberg_column = IcebergCreateTableRequest::CreateIcebergColumn(
	    new_field, binder, false, next_field_id, table.GetMetadataMutable().iceberg_version);
	last_column_id = field_id - 1;

	parent.AddChild(std::move(new_iceberg_column));
	table.IntroduceNewSchema(context, transaction_data, std::move(new_schema));
}

void TableAlter::RenameField(const RenameFieldInfo &rename_field_info) {
	auto &column_path = rename_field_info.column_path;
	auto &new_name = rename_field_info.new_name;

	auto new_schema = current_schema.Copy();

	auto column_p = new_schema->GetMutableFromPath(column_path, nullptr);
	if (!column_p) {
		throw CatalogException("The column ('%s') doesn't exist on the table '%s', RENAME COLUMN failed",
		                       StringUtil::Join(IdentifiersToStrings(column_path), "."), table.name);
	}

	auto parent_path = column_path;
	parent_path.pop_back();
	auto parent = new_schema->GetMutableFromPath(parent_path, nullptr);
	if (parent->type.id() != LogicalTypeId::STRUCT) {
		throw CatalogException("Cannot rename field %s from column %s - can only rename fields inside a struct",
		                       column_path.back(), column_path.front());
	}
	ThrowIfMapKey(current_schema, column_path);

	auto new_path = column_path;
	new_path.pop_back();
	new_path.emplace_back(new_name.GetIdentifierName());

	auto existing_column = new_schema->GetMutableFromPath(new_path, nullptr);
	if (existing_column) {
		throw CatalogException(
		    "The column ('%s') already exists on the table '%s', RENAME COLUMN failed to rename the field",
		    StringUtil::Join(IdentifiersToStrings(new_path), "."), table.name);
	}
	column_p->name = new_name.GetIdentifierName();
	column_p->RewriteType();
	table.IntroduceNewSchema(context, transaction_data, std::move(new_schema));
}

void TableAlter::RemoveField(const RemoveFieldInfo &remove_field_info) {
	auto &column_path = remove_field_info.column_path;
	auto &cascade = remove_field_info.cascade;
	auto &if_column_exists = remove_field_info.if_column_exists;

	auto new_schema = current_schema.Copy();

	D_ASSERT(column_path.size() > 1);
	auto parent_path = column_path;
	parent_path.pop_back();

	if (cascade) {
		throw NotImplementedException("DROP COLUMN with CASCADE is not implemented for Iceberg tables");
	}

	auto parent_p = new_schema->GetMutableFromPath(parent_path, nullptr);
	if (!parent_p) {
		if (if_column_exists) {
			return;
		}
		throw CatalogException(
		    "The column ('%s') doesnt exist on the table '%s', DROP COLUMN failed to remove the field",
		    StringUtil::Join(IdentifiersToStrings(column_path), "."), table.name);
	}
	auto &parent = *parent_p;
	auto child = parent.GetChild(column_path.back().GetIdentifierName());
	if (!child) {
		if (if_column_exists) {
			return;
		}
		throw CatalogException(
		    "The column ('%s') doesnt exist on the table '%s', DROP COLUMN failed to remove the field",
		    StringUtil::Join(IdentifiersToStrings(column_path), "."), table.name);
	}
	if (parent.type.id() != LogicalTypeId::STRUCT) {
		throw CatalogException("Cannot drop field %s from column %s - it's not a struct", column_path.back(),
		                       column_path.front());
	}
	ThrowIfMapKey(current_schema, column_path);

	if (parent.GetChildCount() == 1) {
		throw CatalogException("Can't drop field '%s' because it's the last field of the STRUCT!",
		                       StringUtil::Join(IdentifiersToStrings(column_path), "."));
	}
	parent.RemoveChild(child->name);
	table.IntroduceNewSchema(context, transaction_data, std::move(new_schema));
	transaction_data.drops_field = true;
}

} // namespace

void IcebergTable::Alter(ClientContext &context, IcebergTransaction &transaction, AlterInfo &info) {
	if (info.type == AlterType::ALTER_TABLE) {
		auto &table_info = info.Cast<AlterTableInfo>();
		if (table_info.alter_table_type == AlterTableType::RENAME_TABLE) {
			RenameTable(context, transaction, *this, table_info.Cast<RenameTableInfo>());
			return;
		}
	}

	auto &writable_table = transaction.GetOrCreateAlter().GetOrInitializeTable(context, *this);
	TableAlter(context, writable_table, transaction).Apply(info);
}

pair<int32_t, int32_t> IcebergTable::MoveColumn(ClientContext &context, const vector<Identifier> &column_path,
                                                IcebergColumnMove move, const vector<Identifier> &reference_path) {
	auto &irc_transaction = IcebergTransaction::Get(context, catalog);
	//! Held from reading the table to changing it: several calls in one statement run on different threads
	unique_lock<mutex> guard(irc_transaction.table_update_lock);
	//! The table as this transaction sees it; it is registered as changed only once the order does change
	auto table_state = irc_transaction.GetLatestTableState(GetEntryId());
	auto &current_table = table_state ? table_state->GetInfo() : *this;
	auto &current_schema = current_table.GetMetadata().GetLatestSchema();
	auto previous_schema_id = current_schema.schema_id;
	ThrowIfMapKey(current_schema, column_path);

	auto new_schema = current_schema.Copy();
	new_schema->MoveColumn(column_path, move, reference_path);
	if (new_schema->Equals(current_schema)) {
		//! The column stands there already: there is nothing to commit
		return make_pair(previous_schema_id, previous_schema_id);
	}
	auto current_schema_id = previous_schema_id;
	ApplyTableUpdate(context, guard, *this, irc_transaction, [&](IcebergTable &updated_table) {
		auto &transaction_data = updated_table.GetOrCreateTransactionData(irc_transaction);
		updated_table.IntroduceNewSchema(context, transaction_data, std::move(new_schema));
		current_schema_id = updated_table.GetMetadata().GetCurrentSchemaId();
	});
	return make_pair(previous_schema_id, current_schema_id);
}

} // namespace duckdb
