#pragma once

#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "core/deletes/iceberg_delete_data.hpp"
#include <roaring/roaring.hh>
#include <roaring/roaring64.h>

namespace duckdb {

struct IcebergDeletionVectorData : public enable_shared_from_this<IcebergDeletionVectorData>, IcebergDeleteData {
public:
	IcebergDeletionVectorData(const IcebergFileIdentity &file)
	    : IcebergDeleteData(IcebergDeleteType::DELETION_VECTOR, file) {
	}
	virtual ~IcebergDeletionVectorData() override {
	}

public:
	static shared_ptr<IcebergDeletionVectorData> FromBlob(const IcebergFileIdentity &file, data_ptr_t blob_start,
	                                                      idx_t blob_length);
	static vector<data_t> ToBlob(const unordered_map<int32_t, roaring::Roaring> &bitmaps);
	//! The deletion-vector-v1 blob of a set of row positions.
	static vector<data_t> ToBlob(const set<idx_t> &positions);
	static vector<data_t> ToBlob(const roaring::api::roaring64_bitmap_t &positions);

public:
	unique_ptr<DeleteFilter> ToFilter() const override;
	void ToSet(set<idx_t> &out) const override;

public:
	unordered_map<int32_t, roaring::Roaring> bitmaps;
};

struct IcebergDeletionVector : public DeleteFilter {
public:
	IcebergDeletionVector(shared_ptr<const IcebergDeletionVectorData> data) : data(data) {
	}

public:
	idx_t Filter(row_t start_row_index, idx_t count, SelectionVector &result_sel) override;

public:
	//! Immutable state of the deletion vector. One instance is shared by every thread scanning the data file.
	shared_ptr<const IcebergDeletionVectorData> data;
};

} // namespace duckdb
