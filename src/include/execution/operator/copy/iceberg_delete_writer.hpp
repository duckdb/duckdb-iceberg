#pragma once

#include "core/metadata/manifest/iceberg_manifest.hpp"
#include "core/metadata/puffin/iceberg_puffin_metadata.hpp"
#include "catalog/rest/transaction/iceberg_transaction_metadata.hpp"

namespace duckdb {

struct IcebergMultiFileList;

//! A single `column = constant` predicate extracted from a DELETE's WHERE clause, used to
//! materialize an Iceberg equality-delete file.
struct IcebergEqualityDeletePredicate {
	//! The Iceberg field-id of the column
	int32_t field_id;
	//! The column name (used both for the parquet column name and its field-id metadata)
	string column_name;
	//! The column type
	LogicalType type;
	//! The set of values to delete for this column (cast to `type`). A single value for `col = c`,
	//! multiple for `col IN (c1, c2, ...)` or `col = c1 OR col = c2 OR ...`. The equality-delete rows
	//! are the cross product of every predicate's value set.
	vector<Value> values;
};

//! Output for one target file. A deletion vector still needs its Puffin range before staging.
struct IcebergDeleteFileWrite {
	int32_t spec_id;
	IcebergManifestEntry entry;
	vector<IcebergFileIdentity> superseded_files;
	vector<string> updated_leaves;
	vector<data_t> deletion_vector;
};

//! Only completed manifest entries and invalidations cross the statement staging boundary.
struct IcebergDeleteWriteResult {
	IcebergDeleteWriteResult() = default;
	IcebergDeleteWriteResult(IcebergDeleteWriteResult &&) = default;
	IcebergDeleteWriteResult &operator=(IcebergDeleteWriteResult &&) = default;

	partitioned_manifest_entry_map_t entries;
	IcebergManifestDeletes altered_manifests;
	unordered_set<string> updated_leaves;

	void Add(IcebergDeleteFileWrite &&write);
};

struct IcebergDeleteWriter {
	static IcebergDeleteFileWrite Materialize(ClientContext &context, const IcebergTableMetadata &metadata,
	                                          const IcebergMultiFileList &files, const string &filename,
	                                          set<idx_t> positions);
	static IcebergPuffinBlobMetadata VectorMetadata(const IcebergDataFile &file);
	static void WriteDeletionVectors(ClientContext &context, vector<reference<IcebergDeleteFileWrite>> &inputs);
	static IcebergDeleteWriteResult WriteEqualityDelete(ClientContext &context, const IcebergTableMetadata &metadata,
	                                                    const vector<IcebergEqualityDeletePredicate> &predicates);
};

} // namespace duckdb
