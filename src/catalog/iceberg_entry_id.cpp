#include "catalog/iceberg_entry_id.hpp"

#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/types/hash.hpp"

namespace duckdb {

string IcebergEntryId::ToString() const {
	auto display = [](const string &part) {
		return part.empty() || part.find_first_of(".\"") != string::npos ? SQLQuotedIdentifier::ToString(part) : part;
	};
	string result;
	for (const auto &level : namespace_items) {
		result += display(level) + ".";
	}
	return result + display(name);
}

size_t IcebergEntryIdHash::operator()(const IcebergEntryId &id) const {
	auto hash = Hash(id.name.data(), id.name.size());
	for (const auto &level : id.namespace_items) {
		hash = CombineHash(Hash(hash), Hash(level.data(), level.size()));
	}
	return hash;
}

} // namespace duckdb
