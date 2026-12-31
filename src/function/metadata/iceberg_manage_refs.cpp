#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"

#include "catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "catalog/rest/transaction/iceberg_transaction.hpp"
#include "catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "common/iceberg_constants.hpp"
#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "function/iceberg_functions.hpp"
#include "function/iceberg_ref_columns.hpp"

//! Tag management: iceberg_create_tag, iceberg_replace_tag and iceberg_drop_tag create, move and remove a tag in the
//! table's refs.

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

//! Named parameters
constexpr const char *SNAPSHOT_ID = "snapshot_id";     // the snapshot to tag, main's current one if not given
constexpr const char *OR_REPLACE = "or_replace";       // create: move the tag if it exists already
constexpr const char *IF_NOT_EXISTS = "if_not_exists"; // create: keep an existing ref of that name
constexpr const char *IF_EXISTS = "if_exists";         // drop: a missing tag is not an error
constexpr const char *RETAIN = "retain";               // how long the tag is kept, its max-ref-age-ms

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

unique_ptr<FunctionData> IcebergRefBind(ClientContext &context, TableFunctionBindInput &input,
                                        vector<LogicalType> &return_types, vector<Identifier> &names,
                                        const RefFunctionInfo &info) {
	auto result = make_uniq<IcebergRefBindData>(info);
	auto &table = IcebergUtils::GetIcebergTable(context, input.inputs[0], info.name);
	result->iceberg_table = table;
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
		//! One replaces an existing tag, the other keeps it
		throw InvalidInputException("%s: '%s' and '%s' cannot be combined", info.name, OR_REPLACE, IF_NOT_EXISTS);
	}

	IcebergUtils::RegisterTableChange(context, input.binder, table);

	//! The columns of iceberg_refs, for the tag after the change. Drop returns the tag without its retention settings.
	IcebergRefColumns::Add(names, return_types, info.action != RefAction::DROP);
	return std::move(result);
}

template <const RefFunctionInfo &INFO>
unique_ptr<FunctionData> IcebergRefBindFor(ClientContext &context, TableFunctionBindInput &input,
                                           vector<LogicalType> &return_types, vector<Identifier> &names) {
	return IcebergRefBind(context, input, return_types, names, INFO);
}

void VerifyIsTag(const rest_api_objects::SnapshotReference &ref, const string &ref_name) {
	if (!IcebergTableMetadata::IsTag(ref)) {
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
		throw InvalidInputException("Cannot complete create or replace tag operation on %s, ref main has no snapshot",
		                            table.name);
	}
	auto existing = metadata.GetRef(ref_name);
	const bool replace = bind_data.info.action == RefAction::REPLACE || (bind_data.or_replace && existing);

	rest_api_objects::SnapshotReference ref;
	if (replace) {
		if (!existing) {
			throw InvalidInputException("Tag does not exist: %s", ref_name);
		}
		VerifyIsTag(*existing, ref_name);
		//! Replacing moves the tag and keeps its retention settings, unless 'retain' is given
		ref = existing->Copy();
	} else {
		if (existing) {
			if (bind_data.if_not_exists) {
				return std::move(*existing);
			}
			throw InvalidInputException("Ref %s already exists", ref_name);
		}
		//! A table that was replaced has snapshots, but no main until its next write
		if (StringUtil::CIEquals(ref_name, IcebergConstants::MainBranch)) {
			throw InvalidInputException("Cannot set %s to a tag, it must be a branch", ref_name);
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
	auto existing = metadata.GetRef(ref_name);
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
	ApplyTableUpdate(table_info, iceberg_transaction, [&](IcebergTable &table) {
		auto &transaction_data = table.GetOrCreateTransactionData(iceberg_transaction);
		if (bind_data.info.action == RefAction::DROP) {
			auto ref = DropTag(bind_data, table, transaction_data);
			if (ref) {
				IcebergRefColumns::Write(output, 0, bind_data.ref_name, *ref, false);
				count = 1;
			}
			return;
		}
		auto ref = CreateOrReplaceTag(bind_data, table, transaction_data);
		IcebergRefColumns::Write(output, 0, bind_data.ref_name, ref);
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
