#include "execution/scan/deletes/iceberg_deletion_vector.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/array.hpp"
#include "duckdb/common/bswap.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"

namespace duckdb {

idx_t IcebergDeletionVector::Filter(row_t start_row_index, idx_t count, SelectionVector &result_sel) {
	if (count == 0) {
		return 0;
	}
	result_sel.Initialize(count);
	idx_t selection_idx = 0;
	//! The next row, relative to start_row_index, that is not yet known to be kept or deleted
	idx_t offset = 0;

	//! Visit only the deleted positions in the range, like Iceberg Java's RoaringPositionBitmap.forEachInRange.
	//! Filters can be called out of order and concurrently for one data file, so all state is local and the shared
	//! bitmaps are only read.
	const auto start = static_cast<uint64_t>(start_row_index);
	const auto end = start + count;
	const auto first_key = start >> 32;
	const auto last_key = (end - 1) >> 32;
	constexpr idx_t BATCH_SIZE = 256;
	uint32_t positions[BATCH_SIZE];
	for (auto key = first_key; key <= last_key; key++) {
		auto entry = data->bitmaps.find(static_cast<int32_t>(key));
		if (entry == data->bitmaps.end()) {
			continue;
		}
		const auto key_start = key << 32;
		const auto low_end = MinValue<uint64_t>(end - key_start, uint64_t(1) << 32);
		roaring::api::roaring_uint32_iterator_t deleted;
		roaring::api::roaring_iterator_init(&entry->second.roaring, &deleted);
		roaring::api::roaring_uint32_iterator_move_equalorlarger(
		    &deleted, key == first_key ? static_cast<uint32_t>(start - key_start) : 0);
		while (deleted.has_value && deleted.current_value < low_end) {
			const auto read = roaring::api::roaring_uint32_iterator_read(&deleted, positions, BATCH_SIZE);
			for (idx_t i = 0; i < read && positions[i] < low_end; i++) {
				const auto deleted_offset = key_start + positions[i] - start;
				while (offset < deleted_offset) {
					result_sel.set_index(selection_idx++, offset++);
				}
				offset = deleted_offset + 1;
			}
		}
	}
	while (offset < count) {
		result_sel.set_index(selection_idx++, offset++);
	}
	return selection_idx;
}

unique_ptr<DeleteFilter> IcebergDeletionVectorData::ToFilter() const {
	return make_uniq<IcebergDeletionVector>(shared_from_this());
}

namespace {

struct RoaringIterateContext {
	set<idx_t> *out;
	idx_t high;
};

} // namespace

void IcebergDeletionVectorData::ToSet(set<idx_t> &out) const {
	for (auto &entry : bitmaps) {
		RoaringIterateContext ctx {&out, static_cast<idx_t>(entry.first)};
		auto &bitmap = entry.second;

		bitmap.iterate(
		    [](uint32_t value, void *ptr) -> bool {
			    auto *ctx = static_cast<RoaringIterateContext *>(ptr);
			    idx_t full_value = (ctx->high << 32) | static_cast<idx_t>(value);
			    ctx->out->insert(full_value);
			    return true;
		    },
		    &ctx);
	}
}

} // namespace duckdb
