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

//! Branch and tag management, following Spark's ALTER TABLE ... CREATE / REPLACE / DROP BRANCH / TAG and its
//! fast_forward procedure (Iceberg's UpdateSnapshotReferencesOperation), including their error messages.

namespace duckdb {

namespace {

enum class RefAction : uint8_t { CREATE, REPLACE, DROP, FAST_FORWARD };

struct RefFunctionInfo {
	const char *name;
	RefAction action;
	//! The ref is a branch (a tag otherwise). Unused by FAST_FORWARD, whose target is always a branch.
	bool is_branch;
};

constexpr RefFunctionInfo CREATE_BRANCH {"iceberg_create_branch", RefAction::CREATE, true};
constexpr RefFunctionInfo REPLACE_BRANCH {"iceberg_replace_branch", RefAction::REPLACE, true};
constexpr RefFunctionInfo DROP_BRANCH {"iceberg_drop_branch", RefAction::DROP, true};
constexpr RefFunctionInfo CREATE_TAG {"iceberg_create_tag", RefAction::CREATE, false};
constexpr RefFunctionInfo REPLACE_TAG {"iceberg_replace_tag", RefAction::REPLACE, false};
constexpr RefFunctionInfo DROP_TAG {"iceberg_drop_tag", RefAction::DROP, false};
constexpr RefFunctionInfo FAST_FORWARD {"iceberg_fast_forward", RefAction::FAST_FORWARD, true};

//! Named parameters, after Spark's DDL clauses
constexpr const char *SNAPSHOT_ID = "snapshot_id";                     // AS OF VERSION
constexpr const char *OR_REPLACE = "or_replace";                       // CREATE OR REPLACE
constexpr const char *IF_NOT_EXISTS = "if_not_exists";                 // CREATE ... IF NOT EXISTS
constexpr const char *IF_EXISTS = "if_exists";                         // DROP ... IF EXISTS
constexpr const char *RETAIN = "retain";                               // RETAIN n DAYS
constexpr const char *MIN_SNAPSHOTS_TO_KEEP = "min_snapshots_to_keep"; // WITH SNAPSHOT RETENTION n SNAPSHOTS
constexpr const char *MAX_SNAPSHOT_AGE = "max_snapshot_age";           // WITH SNAPSHOT RETENTION n DAYS

struct IcebergRefBindData : public TableFunctionData {
	explicit IcebergRefBindData(const RefFunctionInfo &info) : info(info) {
	}

	const RefFunctionInfo &info;
	optional_ptr<IcebergTableSchemaVersion> iceberg_table;
	string ref_name;
	//! FAST_FORWARD: the ref the branch moves to
	string to_ref_name;
	optional<int64_t> snapshot_id;
	bool or_replace = false;
	bool if_not_exists = false;
	bool if_exists = false;
	optional<int64_t> max_ref_age_ms;
	optional<int32_t> min_snapshots_to_keep;
	optional<int64_t> max_snapshot_age_ms;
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

const char *RefTypeName(bool is_branch) {
	return is_branch ? IcebergConstants::RefTypeBranch : IcebergConstants::RefTypeTag;
}

bool IsBranch(const rest_api_objects::SnapshotReference &ref) {
	return ref.type == IcebergConstants::RefTypeBranch;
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

int64_t PositiveMilliseconds(const Value &value, const char *function_name, const char *option, const char *message) {
	auto interval = value.GetValue<interval_t>();
	auto milliseconds = Interval::GetMicro(interval) / Interval::MICROS_PER_MSEC;
	if (milliseconds <= 0) {
		throw InvalidInputException("%s: %s ('%s' is %s)", function_name, message, option, value.ToString());
	}
	return milliseconds;
}

string GetRefNameArgument(const Value &value, const RefFunctionInfo &info, const char *argument) {
	if (value.IsNull()) {
		throw InvalidInputException("%s: %s cannot be NULL", info.name, argument);
	}
	auto name = StringValue::Get(value);
	if (name.empty()) {
		throw InvalidInputException("%s: %s cannot be empty", info.name, argument);
	}
	return name;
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
	if (info.action == RefAction::FAST_FORWARD) {
		result->ref_name = GetRefNameArgument(input.inputs[1], info, "branch");
		result->to_ref_name = GetRefNameArgument(input.inputs[2], info, "to");
	} else {
		result->ref_name = GetRefNameArgument(input.inputs[1], info, info.is_branch ? "branch" : "tag");
	}

	for (auto &entry : input.named_parameters) {
		auto option = StringUtil::Lower(entry.first.GetIdentifierName());
		auto &value = entry.second;
		if (value.IsNull()) {
			continue;
		}
		if (option == SNAPSHOT_ID) {
			result->snapshot_id = value.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>();
		} else if (option == OR_REPLACE) {
			result->or_replace = value.GetValue<bool>();
		} else if (option == IF_NOT_EXISTS) {
			result->if_not_exists = value.GetValue<bool>();
		} else if (option == IF_EXISTS) {
			result->if_exists = value.GetValue<bool>();
		} else if (option == RETAIN) {
			result->max_ref_age_ms =
			    PositiveMilliseconds(value, info.name, RETAIN, "Max reference age must be greater than 0");
		} else if (option == MIN_SNAPSHOTS_TO_KEEP) {
			auto min_snapshots = value.GetValue<int64_t>();
			if (min_snapshots <= 0 || min_snapshots > NumericLimits<int32_t>::Maximum()) {
				throw InvalidInputException("%s: Min snapshots to keep must be greater than 0 ('%s' is %lld)",
				                            info.name, MIN_SNAPSHOTS_TO_KEEP, min_snapshots);
			}
			result->min_snapshots_to_keep = NumericCast<int32_t>(min_snapshots);
		} else if (option == MAX_SNAPSHOT_AGE) {
			result->max_snapshot_age_ms =
			    PositiveMilliseconds(value, info.name, MAX_SNAPSHOT_AGE, "Max snapshot age must be greater than 0 ms");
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

	switch (info.action) {
	case RefAction::CREATE:
	case RefAction::REPLACE:
		//! The columns of iceberg_refs, for the ref after the change
		names = {"name",
		         "type",
		         "snapshot_id",
		         "max_reference_age_in_ms",
		         "min_snapshots_to_keep",
		         "max_snapshot_age_in_ms"};
		return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT,
		                LogicalType::BIGINT,  LogicalType::INTEGER, LogicalType::BIGINT};
		break;
	case RefAction::DROP:
		names = {"name", "type", "snapshot_id"};
		return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT};
		break;
	case RefAction::FAST_FORWARD:
		//! The output of Spark's fast_forward procedure
		names = {"branch_updated", "previous_ref", "updated_ref"};
		return_types = {LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::BIGINT};
		break;
	}
	return std::move(result);
}

template <const RefFunctionInfo &INFO>
unique_ptr<FunctionData> IcebergRefBindFor(ClientContext &context, TableFunctionBindInput &input,
                                           vector<LogicalType> &return_types, vector<Identifier> &names) {
	return IcebergRefBind(context, input, return_types, names, INFO);
}

void ApplyRetention(const IcebergRefBindData &bind_data, rest_api_objects::SnapshotReference &ref) {
	if (bind_data.max_ref_age_ms) {
		ref.max_ref_age_ms = *bind_data.max_ref_age_ms;
	}
	if (bind_data.min_snapshots_to_keep) {
		ref.min_snapshots_to_keep = *bind_data.min_snapshots_to_keep;
	}
	if (bind_data.max_snapshot_age_ms) {
		ref.max_snapshot_age_ms = *bind_data.max_snapshot_age_ms;
	}
}

void VerifyRefType(const rest_api_objects::SnapshotReference &ref, const string &ref_name, bool is_branch) {
	if (IsBranch(ref) == is_branch) {
		return;
	}
	if (is_branch) {
		throw InvalidInputException("Ref %s is a tag not a branch", ref_name);
	}
	throw InvalidInputException("Ref %s is a branch not a tag", ref_name);
}

void ThrowRefDoesNotExist(const string &ref_name, bool is_branch) {
	if (is_branch) {
		throw InvalidInputException("Branch does not exist: %s", ref_name);
	}
	throw InvalidInputException("Tag does not exist: %s", ref_name);
}

//! CREATE [OR REPLACE] / REPLACE BRANCH or TAG. Returns the ref after the change.
//! 'snapshot_pending': the ref points at a snapshot the commit creates, whose id is not known yet
rest_api_objects::SnapshotReference CreateOrReplaceRef(ClientContext &context, const IcebergRefBindData &bind_data,
                                                       IcebergTable &table, IcebergTransactionData &transaction_data,
                                                       bool &snapshot_pending) {
	auto &metadata = table.GetMetadataMutable();
	auto &ref_name = bind_data.ref_name;
	const bool is_branch = bind_data.info.is_branch;
	optional<int64_t> snapshot_id = bind_data.snapshot_id;
	if (!snapshot_id) {
		snapshot_id = metadata.current_snapshot_id;
	}
	if (!is_branch && !snapshot_id) {
		throw InvalidInputException("Cannot complete create or replace tag operation on %s, main has no snapshot",
		                            table.name);
	}
	auto existing = GetRef(metadata, ref_name);
	const bool replace = bind_data.info.action == RefAction::REPLACE || (bind_data.or_replace && existing);

	rest_api_objects::SnapshotReference ref;
	if (replace) {
		if (!snapshot_id) {
			throw InvalidInputException("Cannot complete replace branch operation on %s, main has no snapshot",
			                            table.name);
		}
		if (!existing) {
			ThrowRefDoesNotExist(ref_name, is_branch);
		}
		VerifyRefType(*existing, ref_name, is_branch);
		//! As SnapshotRef.builderFrom: replacing keeps the retention settings
		ref = existing->Copy();
	} else {
		if (existing) {
			if (bind_data.if_not_exists) {
				return std::move(*existing);
			}
			throw InvalidInputException("Ref %s already exists", ref_name);
		}
		ref.type = RefTypeName(is_branch);
		if (!snapshot_id) {
			//! As Spark, a branch of a table without snapshots points at a new empty snapshot
			ApplyRetention(bind_data, ref);
			transaction_data.CreateBranchWithEmptySnapshot(context, metadata, ref_name, ref.Copy());
			snapshot_pending = true;
			return ref;
		}
	}
	if (!metadata.FindSnapshotByIdInternal(*snapshot_id)) {
		throw InvalidInputException("Cannot set %s to unknown snapshot: %lld", ref_name, *snapshot_id);
	}
	ref.snapshot_id = *snapshot_id;
	ApplyRetention(bind_data, ref);
	transaction_data.TableSetRef(metadata, ref_name, ref.Copy());
	return ref;
}

//! DROP BRANCH or TAG. Returns the dropped ref, if any.
optional<rest_api_objects::SnapshotReference> DropRef(const IcebergRefBindData &bind_data, IcebergTable &table,
                                                      IcebergTransactionData &transaction_data) {
	auto &metadata = table.GetMetadataMutable();
	auto &ref_name = bind_data.ref_name;
	const bool is_branch = bind_data.info.is_branch;
	auto existing = GetRef(metadata, ref_name);
	if (!existing && bind_data.if_exists) {
		return nullopt;
	}
	if (is_branch && ref_name == IcebergConstants::MainBranch) {
		throw InvalidInputException("Cannot remove main branch");
	}
	if (!existing) {
		ThrowRefDoesNotExist(ref_name, is_branch);
	}
	VerifyRefType(*existing, ref_name, is_branch);
	transaction_data.TableRemoveRef(metadata, ref_name);
	return existing;
}

struct FastForwardResult {
	optional<int64_t> previous_snapshot_id;
	int64_t updated_snapshot_id;
};

FastForwardResult FastForward(const IcebergRefBindData &bind_data, IcebergTable &table,
                              IcebergTransactionData &transaction_data) {
	auto &metadata = table.GetMetadataMutable();
	auto &branch_name = bind_data.ref_name;
	auto &to_name = bind_data.to_ref_name;
	auto to = GetRef(metadata, to_name);
	if (!to) {
		throw InvalidInputException("Ref does not exist: %s", to_name);
	}
	FastForwardResult result;
	result.updated_snapshot_id = to->snapshot_id;
	auto branch = GetRef(metadata, branch_name);
	if (!branch) {
		//! A missing branch is created where 'to' points
		rest_api_objects::SnapshotReference ref;
		ref.type = IcebergConstants::RefTypeBranch;
		ref.snapshot_id = to->snapshot_id;
		transaction_data.TableSetRef(metadata, branch_name, std::move(ref));
		return result;
	}
	VerifyRefType(*branch, branch_name, true);
	result.previous_snapshot_id = branch->snapshot_id;
	if (branch->snapshot_id == to->snapshot_id) {
		return result;
	}
	if (!metadata.IsAncestorOf(branch->snapshot_id, to->snapshot_id)) {
		//! Spark's message, which names the refs the other way around
		throw InvalidInputException("Cannot fast-forward: %s is not an ancestor of %s", branch_name, to_name);
	}
	branch->snapshot_id = to->snapshot_id;
	transaction_data.TableSetRef(metadata, branch_name, std::move(*branch));
	return result;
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
		switch (bind_data.info.action) {
		case RefAction::CREATE:
		case RefAction::REPLACE: {
			bool snapshot_pending = false;
			auto ref = CreateOrReplaceRef(context, bind_data, table, transaction_data, snapshot_pending);
			output.SetValue(0, 0, Value(bind_data.ref_name));
			output.SetValue(1, 0, Value(StringUtil::Upper(ref.type)));
			output.SetValue(2, 0, snapshot_pending ? Value(LogicalType::BIGINT) : Value::BIGINT(ref.snapshot_id));
			output.SetValue(3, 0, OptionalBigint(ref.max_ref_age_ms));
			output.SetValue(4, 0,
			                ref.min_snapshots_to_keep ? Value::INTEGER(*ref.min_snapshots_to_keep)
			                                          : Value(LogicalType::INTEGER));
			output.SetValue(5, 0, OptionalBigint(ref.max_snapshot_age_ms));
			count = 1;
			break;
		}
		case RefAction::DROP: {
			auto ref = DropRef(bind_data, table, transaction_data);
			if (ref) {
				output.SetValue(0, 0, Value(bind_data.ref_name));
				output.SetValue(1, 0, Value(StringUtil::Upper(ref->type)));
				output.SetValue(2, 0, Value::BIGINT(ref->snapshot_id));
				count = 1;
			}
			break;
		}
		case RefAction::FAST_FORWARD: {
			auto result = FastForward(bind_data, table, transaction_data);
			output.SetValue(0, 0, Value(bind_data.ref_name));
			output.SetValue(1, 0, OptionalBigint(result.previous_snapshot_id));
			output.SetValue(2, 0, Value::BIGINT(result.updated_snapshot_id));
			count = 1;
			break;
		}
		}
	});
	output.SetChildCardinality(count);
}

template <const RefFunctionInfo &INFO>
TableFunctionSet GetRefFunction() {
	FunctionSignature signature;
	signature.AddPositionalOnly("table_name", LogicalType::VARCHAR);
	if (INFO.action == RefAction::FAST_FORWARD) {
		signature.AddPositionalOnly("branch", LogicalType::VARCHAR).AddPositionalOnly("to", LogicalType::VARCHAR);
	} else {
		signature.AddPositionalOnly(INFO.is_branch ? "branch" : "tag", LogicalType::VARCHAR);
	}
	TableFunction function(std::move(signature), IcebergRefFunction, IcebergRefBindFor<INFO>,
	                       IcebergRefGlobalState::Init);
	function.stability = FunctionStability::VOLATILE;
	if (INFO.action != RefAction::FAST_FORWARD) {
		function.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
			if (INFO.action == RefAction::DROP) {
				options.Add(IF_EXISTS, LogicalType::BOOLEAN);
				return;
			}
			options.Add(SNAPSHOT_ID, LogicalType::BIGINT).Add(RETAIN, LogicalType::INTERVAL);
			if (INFO.action == RefAction::CREATE) {
				options.Add(OR_REPLACE, LogicalType::BOOLEAN).Add(IF_NOT_EXISTS, LogicalType::BOOLEAN);
			}
			//! Tags keep one snapshot: Spark has no snapshot retention for them
			if (INFO.is_branch) {
				options.Add(MIN_SNAPSHOTS_TO_KEEP, LogicalType::BIGINT).Add(MAX_SNAPSHOT_AGE, LogicalType::INTERVAL);
			}
		});
	}
	TableFunctionSet function_set(INFO.name);
	function_set.AddFunction(function);
	return function_set;
}

} // namespace

vector<TableFunctionSet> IcebergFunctions::GetIcebergRefManagementFunctions() {
	return {GetRefFunction<CREATE_BRANCH>(), GetRefFunction<REPLACE_BRANCH>(), GetRefFunction<DROP_BRANCH>(),
	        GetRefFunction<CREATE_TAG>(),    GetRefFunction<REPLACE_TAG>(),    GetRefFunction<DROP_TAG>(),
	        GetRefFunction<FAST_FORWARD>()};
}

} // namespace duckdb
