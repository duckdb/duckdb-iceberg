#include "catalog/iceberg_catalog_types.hpp"

#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/hash.hpp"

namespace duckdb {

IcebergNamespace IcebergNamespace::Parse(const string &schema_name) {
	idx_t start = 0;
	idx_t end = schema_name.find(DELIMITER, start);
	vector<string> levels;
	while (end != std::string::npos) {
		levels.push_back(schema_name.substr(start, end - start));
		start = end + 1;
		end = schema_name.find(DELIMITER, start);
	}
	levels.push_back(schema_name.substr(start, end - start));
	return IcebergNamespace(std::move(levels));
}

string IcebergNamespace::ToString() const {
	return StringUtil::Join(levels, DELIMITER);
}

string IcebergEntryId::ToString() const {
	auto display = [](const string &part) {
		return part.empty() || part.find_first_of(".\"") != string::npos ? SQLQuotedIdentifier::ToString(part) : part;
	};
	string result;
	for (const auto &level : ns.levels) {
		result += display(level) + ".";
	}
	return result + display(name);
}

size_t IcebergEntryIdHash::operator()(const IcebergEntryId &id) const {
	auto hash = Hash(id.name.data(), id.name.size());
	for (const auto &level : id.ns.levels) {
		hash = CombineHash(Hash(hash), Hash(level.data(), level.size()));
	}
	return hash;
}

IcebergCatalogError::IcebergCatalogError(IcebergCatalogStatus status, ErrorData error_p, string error_type_p)
    : status(status), error(std::move(error_p)), error_type(std::move(error_type_p)) {
}

void IcebergCatalogError::Throw() const {
	error.Throw();
}

IcebergLoadedTable::IcebergLoadedTable(IcebergTableAccess access_p) : access(std::move(access_p)) {
}

IcebergLoadedTable::~IcebergLoadedTable() {
}

IcebergTableLoad::IcebergTableLoad(IcebergEntryId id_p) : id(std::move(id_p)) {
}

IcebergTableLoad::~IcebergTableLoad() {
}

shared_ptr<const IcebergLoadedTable> IcebergTableLoad::Publish(shared_ptr<const IcebergLoadedTable> table) {
	return nullptr;
}

} // namespace duckdb
