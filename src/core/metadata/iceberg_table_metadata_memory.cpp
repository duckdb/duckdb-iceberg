#include "core/metadata/iceberg_table_metadata_memory.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "duckdb/common/stl_allocator.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

idx_t IcebergTableMetadataMemory::ParserBudget(idx_t length) {
	// JSONDocument does not expose its allocator. yyjson_read_max_memory_usage for a non-in-situ parse
	// allows 12 bytes of value storage and one byte of input copy per byte of input, plus padding.
	if (length > (NumericLimits<int64_t>::Maximum() - 256) / 13) {
		throw OutOfMemoryException("Iceberg metadata JSON exceeds the maximum document size");
	}
	return 13 * length + 256;
}

IcebergMetadataReservation IcebergTableMetadataMemory::ReserveParser(ClientContext &context, idx_t length) {
	IcebergMetadataReservation parser(context);
	parser.Resize(ParserBudget(length));
	return parser;
}

namespace {

//! Conservative allocation estimates for the generated and converted models. Count elements, map nodes and
//! string contents separately: the same number of JSON bytes can describe one string or thousands of fields.
idx_t ModelMemory(ClientContext &context, JSONValue root, bool schema) {
	idx_t bytes = 0;
	using Node = pair<JSONValue, idx_t>;
	vector<Node, true, stl_allocator<Node>> pending(BufferAllocator::Get(context));
	pending.emplace_back(root, 0);
	idx_t processed = 0;
	while (!pending.empty()) {
		if (processed++ % STANDARD_VECTOR_SIZE == 0) {
			context.InterruptCheck();
		}
		auto value = pending.back().first;
		auto depth = pending.back().second;
		pending.pop_back();
		if (value.IsArray()) {
			value.IterateArray([&](JSONValue item) {
				// Allow geometric growth of the vector containing the item.
				bytes += 2 * sizeof(string);
				pending.emplace_back(item, depth + 1);
			});
		} else if (value.IsObject()) {
			if (schema && value.GetMember("id").IsValid() && value.GetMember("required").IsValid()) {
				// A field owns a generated union Type and a StructField, including its inline default-value unions.
				bytes += sizeof(rest_api_objects::Type) + sizeof(rest_api_objects::StructField);
				// The internal schema also indexes each field by its full path from the root.
				bytes += (1 + depth) * sizeof(ColumnIndex);
			}
			if (value.GetMember("snapshot-id").IsValid() && value.GetMember("summary").IsValid()) {
				bytes += 2 * MaxValue(sizeof(IcebergSnapshot), sizeof(rest_api_objects::Snapshot));
			}
			value.IterateObject([&](const string &name, JSONValue item) {
				// Includes space for map nodes, buckets and the additional parsed numeric snapshot metrics.
				bytes += name.size() + 1 + 2 * sizeof(string) + 5 * sizeof(void *);
				pending.emplace_back(item, depth + 1);
			});
		} else if (value.IsString()) {
			bytes += value.GetString().size() + 1;
		}
	}
	return bytes;
}

} // namespace

IcebergTableMetadataMemory::IcebergTableMetadataMemory(ClientContext &context, JSONValue root, bool load_table)
    : wire(context), history(sizeof(IcebergTableMetadata)) {
	auto metadata = load_table ? root.GetMember("metadata") : root;
	idx_t extra = 0;
	if (load_table) {
		extra = sizeof(rest_api_objects::LoadTableResult);
		root.IterateObject([&](const string &key, JSONValue value) {
			if (key != "metadata") {
				extra += ModelMemory(context, value, false);
			}
		});
	}
	metadata.IterateObject([&](const string &key, JSONValue value) {
		if (key == "schema" || key == "schemas") {
			schemas += ModelMemory(context, value, true);
			// Copies share schema objects, but each copy owns a map of schema IDs to those objects.
			auto node = sizeof(pair<int32_t, shared_ptr<const IcebergTableSchema>>) + 4 * sizeof(void *);
			if (value.IsArray()) {
				value.IterateArray([&](JSONValue) { history += node; });
			} else {
				history += node;
			}
		} else {
			history += ModelMemory(context, value, false);
		}
	});
	wire.Resize(extra + schemas + history);
}

} // namespace duckdb
