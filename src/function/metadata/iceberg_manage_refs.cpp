#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/planner/binder.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "common/iceberg_constants.hpp"
#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "function/iceberg_functions.hpp"

//! Tag management, following Spark's ALTER TABLE ... CREATE / REPLACE / DROP TAG (Iceberg's
//! UpdateSnapshotReferencesOperation), including their error messages.

namespace duckdb {

namespace {

enum class RefAction : uint8_t { CREATE, REPLACE, DROP };

struct RefFunctionInfo {
	const char *name;
	RefAction action;
};

constexpr RefFunctionInfo CREATE_TAG {"iceberg_create_tag", RefAction::CREATE};
constexpr RefFunctionInfo REPLACE_TAG {"iceberg_replace_tag", RefAction::REPLACE};
constexpr RefFunctionInfo DROP_TAG {"iceberg_drop_tag", RefAction::DROP};

//! Named parameters, after Spark's DDL clauses
constexpr const char *SNAPSHOT_ID = "snapshot_id";     // AS OF VERSION
constexpr const char *OR_REPLACE = "or_replace";       // CREATE OR REPLACE
constexpr const char *IF_NOT_EXISTS = "if_not_exists"; // CREATE ... IF NOT EXISTS
constexpr const char *IF_EXISTS = "if_exists";         // DROP ... IF EXISTS
constexpr const char *RETAIN = "retain";               // RETAIN n DAYS

struct IcebergRefBindData : public TableFunctionData {
	explicit IcebergRefBindData(const RefFunctionInfo &info) : info(info) {
	}

	const RefFunctionInfo &info;
	optional_ptr<IcebergTableSchemaVersion> iceberg_table;
	string ref_name;
	optional<int64_t> snapshot_id;
	bool or_replace = false;
	bool if_not_exists = false;
	bool if_exists = false;
	optional<int64_t> max_ref_age_ms;
};

struct IcebergRefGlobalState : public GlobalTableFunctionState {
	static unique_ptr<GlobalTableFunctionState> Init(ClientContext &, TableFunctionInitInput &) {
		return make_uniq<IcebergRefGlobalState>();
	}

	bool finished = false;
};

bool IsIcebergTable(optional_ptr<CatalogEntry> entry) {
	auto &catalog = entry->Cast<InCatalogEntry>().catalog;
	return catalog.GetCatalogType() == "iceberg" && entry->type == CatalogType::TABLE_ENTRY;
}

//! The ref 'ref_name' of 'metadata'. Metadata written before refs existed has main as its current snapshot.
optional<rest_api_objects::SnapshotReference> GetRef(const IcebergTableMetadata &metadata, const string &ref_name) {
	auto ref = metadata.FindRef(ref_name);
	if (ref) {
		return ref->Copy();
	}
	if (ref_name == IcebergConstants::MainBranch && !metadata.refs && metadata.current_snapshot_id) {
		rest_api_objects::SnapshotReference main;
		main.type = IcebergConstants::RefTypeBranch;
		main.snapshot_id = *metadata.current_snapshot_id;
		return main;
	}
	return nullopt;
}

unique_ptr<FunctionData> IcebergRefBind(ClientContext &context, TableFunctionBindInput &input,
                                        vector<LogicalType> &return_types, vector<Identifier> &names,
                                        const RefFunctionInfo &info) {
	auto result = make_uniq<IcebergRefBindData>(info);
	if (input.inputs[0].IsNull()) {
		throw InvalidInputException("%s: table_name cannot be NULL", info.name);
	}
	auto input_string = input.inputs[0].ToString();
	auto qualified_name = QualifiedName::ParseComponents(input_string);
	if (qualified_name.size() == 1) {
		auto &fs = FileSystem::GetFileSystem(context);
		if (fs.DirectoryExists(input_string) || fs.FileExists(input_string)) {
			throw InvalidInputException("Cannot call %s() on a file/directory", info.name);
		}
	}
	auto table_entry = IcebergUtils::GetTableEntry(context, input_string);
	if (!IsIcebergTable(table_entry)) {
		throw InvalidInputException("Cannot call %s on non-iceberg table", info.name);
	}
	result->iceberg_table = table_entry->Cast<IcebergTableSchemaVersion>();
	auto &tag = input.inputs[1];
	if (tag.IsNull()) {
		throw InvalidInputException("%s: tag cannot be NULL", info.name);
	}
	result->ref_name = StringValue::Get(tag);
	if (result->ref_name.empty()) {
		throw InvalidInputException("%s: tag cannot be empty", info.name);
	}

	for (auto &entry : input.named_parameters) {
		auto option = StringUtil::Lower(entry.first.GetIdentifierName());
		auto &value = entry.second;
		if (value.IsNull()) {
			continue;
		}
		if (option == SNAPSHOT_ID) {
			result->snapshot_id = value.GetValue<int64_t>();
		} else if (option == OR_REPLACE) {
			result->or_replace = value.GetValue<bool>();
		} else if (option == IF_NOT_EXISTS) {
			result->if_not_exists = value.GetValue<bool>();
		} else if (option == IF_EXISTS) {
			result->if_exists = value.GetValue<bool>();
		} else if (option == RETAIN) {
			//! The table metadata keeps max-ref-age-ms
			auto max_ref_age_ms = Interval::GetMicro(value.GetValue<interval_t>()) / Interval::MICROS_PER_MSEC;
			if (max_ref_age_ms <= 0) {
				throw InvalidInputException("%s: Max reference age must be greater than 0 ('%s' is %s)", info.name,
				                            RETAIN, value.ToString());
			}
			result->max_ref_age_ms = max_ref_age_ms;
		}
	}
	if (result->or_replace && result->if_not_exists) {
		//! Spark's grammar has no CREATE OR REPLACE ... IF NOT EXISTS
		throw InvalidInputException("%s: '%s' and '%s' cannot be combined", info.name, OR_REPLACE, IF_NOT_EXISTS);
	}

	if (input.binder) {
		DatabaseModificationType modification;
		modification |= DatabaseModificationType::ALTER_TABLE;
		input.binder->GetStatementProperties().RegisterDBModify(table_entry->ParentCatalog(), context, modification);
	}

	if (info.action == RefAction::DROP) {
		names = {"name", "type", "snapshot_id"};
		return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT};
	} else {
		//! The columns of iceberg_refs, for the tag after the change
		names = {"name",
		         "type",
		         "snapshot_id",
		         IcebergConstants::RefMaxReferenceAge,
		         IcebergConstants::RefMinSnapshotsToKeep,
		         IcebergConstants::RefMaxSnapshotAge};
		return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT,
		                LogicalType::BIGINT,  LogicalType::INTEGER, LogicalType::BIGINT};
	}
	return std::move(result);
}

template <const RefFunctionInfo &INFO>
unique_ptr<FunctionData> IcebergRefBindFor(ClientContext &context, TableFunctionBindInput &input,
                                           vector<LogicalType> &return_types, vector<Identifier> &names) {
	return IcebergRefBind(context, input, return_types, names, INFO);
}

void VerifyIsTag(const rest_api_objects::SnapshotReference &ref, const string &ref_name) {
	if (ref.type != IcebergConstants::RefTypeTag) {
		throw InvalidInputException("Ref %s is a branch not a tag", ref_name);
	}
}

//! CREATE [OR REPLACE] / REPLACE TAG. Returns the tag after the change.
rest_api_objects::SnapshotReference CreateOrReplaceTag(const IcebergRefBindData &bind_data, IcebergTable &table,
                                                       IcebergTransactionData &transaction_data) {
	auto &metadata = table.GetMetadataMutable();
	auto &ref_name = bind_data.ref_name;
	optional<int64_t> snapshot_id = bind_data.snapshot_id;
	if (!snapshot_id) {
		//! The snapshot of this transaction's writes only exists at commit, and a rollback only moves main at commit,
		//! so main's snapshot would be the one from before them
		if (!transaction_data.alters.empty() || transaction_data.rolls_back) {
			throw InvalidInputException("Cannot tag main of table \"%s\" after changing it in the same transaction: "
			                            "commit first, or give a snapshot_id",
			                            table.name);
		}
		snapshot_id = metadata.current_snapshot_id;
	}
	if (!snapshot_id) {
		throw InvalidInputException("Cannot complete create or replace tag operation on %s, main has no snapshot",
		                            table.name);
	}
	auto existing = GetRef(metadata, ref_name);
	const bool replace = bind_data.info.action == RefAction::REPLACE || (bind_data.or_replace && existing);

	rest_api_objects::SnapshotReference ref;
	if (replace) {
		if (!existing) {
			throw InvalidInputException("Tag does not exist: %s", ref_name);
		}
		VerifyIsTag(*existing, ref_name);
		//! As SnapshotRef.builderFrom: replacing keeps the retention settings
		ref = existing->Copy();
	} else {
		if (existing) {
			if (bind_data.if_not_exists) {
				return std::move(*existing);
			}
			throw InvalidInputException("Ref %s already exists", ref_name);
		}
		ref.type = IcebergConstants::RefTypeTag;
	}
	if (!metadata.FindSnapshotByIdInternal(*snapshot_id)) {
		throw InvalidInputException("Cannot set %s to unknown snapshot: %lld", ref_name, *snapshot_id);
	}
	ref.snapshot_id = *snapshot_id;
	if (bind_data.max_ref_age_ms) {
		ref.max_ref_age_ms = *bind_data.max_ref_age_ms;
	}
	transaction_data.TableSetRef(metadata, ref_name, ref.Copy());
	return ref;
}

//! DROP TAG. Returns the dropped tag, if any.
optional<rest_api_objects::SnapshotReference> DropTag(const IcebergRefBindData &bind_data, IcebergTable &table,
                                                      IcebergTransactionData &transaction_data) {
	auto &metadata = table.GetMetadataMutable();
	auto &ref_name = bind_data.ref_name;
	auto existing = GetRef(metadata, ref_name);
	if (!existing) {
		if (bind_data.if_exists) {
			return nullopt;
		}
		throw InvalidInputException("Tag does not exist: %s", ref_name);
	}
	VerifyIsTag(*existing, ref_name);
	transaction_data.TableRemoveRef(metadata, ref_name);
	return existing;
}

Value OptionalBigint(const optional<int64_t> &value) {
	return value ? Value::BIGINT(*value) : Value(LogicalType::BIGINT);
}

void IcebergRefFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<IcebergRefBindData>();
	auto &global_state = data.global_state->Cast<IcebergRefGlobalState>();
	if (global_state.finished) {
		output.SetChildCardinality(0);
		return;
	}
	global_state.finished = true;

	auto &table_info = bind_data.iceberg_table->table_info;
	auto &iceberg_transaction = IcebergTransaction::Get(context, bind_data.iceberg_table->catalog);
	idx_t count = 0;
	ApplyTableUpdate(context, table_info, iceberg_transaction, [&](IcebergTable &table) {
		auto &transaction_data = table.GetOrCreateTransactionData(iceberg_transaction);
		if (bind_data.info.action == RefAction::DROP) {
			auto ref = DropTag(bind_data, table, transaction_data);
			if (ref) {
				output.SetValue(0, 0, Value(bind_data.ref_name));
				output.SetValue(1, 0, Value(StringUtil::Upper(ref->type)));
				output.SetValue(2, 0, Value::BIGINT(ref->snapshot_id));
				count = 1;
			}
			return;
		}
		auto ref = CreateOrReplaceTag(bind_data, table, transaction_data);
		output.SetValue(0, 0, Value(bind_data.ref_name));
		output.SetValue(1, 0, Value(StringUtil::Upper(ref.type)));
		output.SetValue(2, 0, Value::BIGINT(ref.snapshot_id));
		output.SetValue(3, 0, OptionalBigint(ref.max_ref_age_ms));
		output.SetValue(
		    4, 0, ref.min_snapshots_to_keep ? Value::INTEGER(*ref.min_snapshots_to_keep) : Value(LogicalType::INTEGER));
		output.SetValue(5, 0, OptionalBigint(ref.max_snapshot_age_ms));
		count = 1;
	});
	output.SetChildCardinality(count);
}

template <const RefFunctionInfo &INFO>
TableFunctionSet GetRefFunction() {
	FunctionSignature signature;
	signature.AddPositionalOnly("table_name", LogicalType::VARCHAR).AddPositionalOnly("tag", LogicalType::VARCHAR);
	TableFunction function(std::move(signature), IcebergRefFunction, IcebergRefBindFor<INFO>,
	                       IcebergRefGlobalState::Init);
	function.stability = FunctionStability::VOLATILE;
	function.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		if (INFO.action == RefAction::DROP) {
			options.Add(IF_EXISTS, LogicalType::BOOLEAN);
			return;
		}
		options.Add(SNAPSHOT_ID, LogicalType::BIGINT).Add(RETAIN, LogicalType::INTERVAL);
		if (INFO.action == RefAction::CREATE) {
			options.Add(OR_REPLACE, LogicalType::BOOLEAN).Add(IF_NOT_EXISTS, LogicalType::BOOLEAN);
		}
	});
	TableFunctionSet function_set(INFO.name);
	function_set.AddFunction(function);
	return function_set;
}

} // namespace

vector<TableFunctionSet> IcebergFunctions::GetIcebergRefManagementFunctions() {
	return {GetRefFunction<CREATE_TAG>(), GetRefFunction<REPLACE_TAG>(), GetRefFunction<DROP_TAG>()};
}

} // namespace duckdb
