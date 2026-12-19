#include "iceberg_options.hpp"
#include "storage/metadata/iceberg_manifest_cache_utils.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

namespace manifest_cache {
idx_t ValueMemory(const Value &value) {
	// Include the logical type/extra-info allocation, even for shared types.
	idx_t size = 64 + value.type().ToString().size();
	if (value.IsNull()) {
		return size;
	}
	if (value.type().InternalType() == PhysicalType::VARCHAR) {
		return size + sizeof(string) + StringValue::Get(value).capacity() + 1;
	}
	optional_ptr<const vector<Value>> children;
	switch (value.type().id()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::UNION:
		children = &StructValue::GetChildren(value);
		break;
	case LogicalTypeId::LIST:
	case LogicalTypeId::MAP:
		children = &ListValue::GetChildren(value);
		break;
	case LogicalTypeId::ARRAY:
		children = &ArrayValue::GetChildren(value);
		break;
	default:
		break;
	}
	if (children) {
		size += sizeof(vector<Value>) + children->capacity() * sizeof(Value);
		for (auto &child : *children) {
			size += ValueMemory(child);
		}
	}
	return size;
}

void KeyPart(string &key, const string &part) {
	key += std::to_string(part.size()) + ":" + part;
}

string ManifestFileKey(FileSystem &fs, const IcebergFileSecret &secret, const IcebergTableMetadata &metadata,
                       const string &location, optional<int64_t> length) {
	auto path = fs.ExpandPath(location);
	if (!FileSystem::IsRemoteFile(path) && !fs.IsPathAbsolute(path)) {
		path = fs.JoinPath(FileSystem::GetWorkingDirectory(), path);
	}
	string key;
	KeyPart(key, secret.cache_scope);
	KeyPart(key, metadata.table_uuid);
	KeyPart(key, metadata.location);
	KeyPart(key, path);
	KeyPart(key, length ? std::to_string(*length) : string());
	return key;
}

void AddPartitionSpecs(string &key, const IcebergTableMetadata &metadata) {
	map<int32_t, string> specs;
	for (auto &spec : metadata.partition_specs) {
		specs.emplace(spec.first, spec.second.FieldsToJSONString());
	}
	for (auto &spec : specs) {
		KeyPart(key, std::to_string(spec.first));
		KeyPart(key, spec.second);
	}
}

} // namespace manifest_cache

bool ManifestCacheEnabled(ClientContext &context) {
	Value setting;
	return context.TryGetCurrentSetting(ENABLE_MANIFEST_CACHE_CONFIG_VARIABLE, setting) && setting.GetValue<bool>();
}

} // namespace duckdb
