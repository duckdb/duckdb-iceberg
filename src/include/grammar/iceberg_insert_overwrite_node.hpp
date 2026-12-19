#pragma once

#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"

namespace duckdb {

//! An entry of the PARTITION clause: 'column = value' (static) or 'column'
struct IcebergOverwritePartitionEntry {
	string column;
	//! Null for an entry without a value
	unique_ptr<ParsedExpression> value;

	IcebergOverwritePartitionEntry Copy() const {
		IcebergOverwritePartitionEntry result;
		result.column = column;
		result.value = value ? value->Copy() : nullptr;
		return result;
	}
};

//! The insert node of an INSERT OVERWRITE. The core binder binds it like any insert node; the planner hooks below carry
//! what it replaces to the insert operator. The overwrite is part of the node, not of the statement around it: the
//! node is what the core moves, copies, prints and serializes
class IcebergInsertOverwriteNode : public InsertQueryNode {
public:
	vector<IcebergOverwritePartitionEntry> partition;

public:
	//! The copy the base class makes: an insert node without the overwrite
	static unique_ptr<InsertQueryNode> CopyInsert(const InsertQueryNode &node) {
		return unique_ptr_cast<QueryNode, InsertQueryNode>(node.InsertQueryNode::Copy());
	}

	unique_ptr<QueryNode> Copy() const override {
		auto result = make_uniq<IcebergInsertOverwriteNode>();
		result->TakeInsert(*CopyInsert(*this));
		//! TakeInsert lists the fields of an insert node by hand
		D_ASSERT(result->InsertQueryNode::Equals(this));
		for (auto &entry : partition) {
			result->partition.push_back(entry.Copy());
		}
		return std::move(result);
	}

	string ToString() const override {
		//! The text of the INSERT, with INTO replaced and the PARTITION clause after the table name
		auto insert = InsertQueryNode::ToString();
		const string into = cte_map.ToString() + "INSERT INTO " + qualified_name.ToString();
		if (insert.compare(0, into.size(), into) != 0) {
			throw InternalException("Unexpected INSERT text for INSERT OVERWRITE: %s", insert);
		}
		auto result = cte_map.ToString() + "INSERT OVERWRITE " + qualified_name.ToString();
		if (!partition.empty()) {
			result += " PARTITION (";
			for (idx_t i = 0; i < partition.size(); i++) {
				if (i > 0) {
					result += ", ";
				}
				result += StringUtil::Format("%s", SQLIdentifier(partition[i].column));
				if (partition[i].value) {
					result += " = " + partition[i].value->ToString();
				}
			}
			result += ')';
		}
		return result + insert.substr(into.size());
	}

	bool Equals(const QueryNode *other_p) const override {
		//! The node class is defined in this extension, so the cast does not cross a linking boundary
		auto other = dynamic_cast<const IcebergInsertOverwriteNode *>(other_p);
		if (!other || !InsertQueryNode::Equals(other_p) || partition.size() != other->partition.size()) {
			return false;
		}
		for (idx_t i = 0; i < partition.size(); i++) {
			if (partition[i].column != other->partition[i].column ||
			    !ParsedExpression::Equals(partition[i].value, other->partition[i].value)) {
				return false;
			}
		}
		return true;
	}

	void Serialize(Serializer &serializer) const override {
		//! A deserialized node is a plain insert node: it would run as an INSERT INTO
		throw SerializationException("INSERT OVERWRITE cannot be serialized");
	}

private:
	//! Moves the fields of an insert node into this one
	void TakeInsert(InsertQueryNode &insert) {
		select_statement = std::move(insert.select_statement);
		columns = std::move(insert.columns);
		qualified_name = std::move(insert.qualified_name);
		returning_list = std::move(insert.returning_list);
		on_conflict_info = std::move(insert.on_conflict_info);
		table_ref = std::move(insert.table_ref);
		default_values = insert.default_values;
		column_order = insert.column_order;
		modifiers = std::move(insert.modifiers);
		cte_map = std::move(insert.cte_map);
	}
};

optional_ptr<IcebergInsertOverwriteNode> FindOverwriteNode(SQLStatement &statement);

} // namespace duckdb
