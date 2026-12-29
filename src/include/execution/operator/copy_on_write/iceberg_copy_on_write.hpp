//===----------------------------------------------------------------------===//
//                         DuckDB
//
// execution/operator/copy_on_write/iceberg_copy_on_write.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {

class IcebergDelete;
class IcebergTableSchemaVersion;
class LogicalDelete;
class LogicalMergeInto;
class LogicalUpdate;
class PhysicalPlanGenerator;

//! A DELETE on a table whose write.delete.mode is copy-on-write rewrites every data file that holds a matching row,
//! instead of writing delete files. It is planned as
//!
//!   WITH raw  AS MATERIALIZED (SELECT filename, file_row_number FROM <the DELETE's scan>),
//!        dict AS MATERIALIZED (SELECT filename, row_number() OVER () AS file_no
//!                              FROM (SELECT DISTINCT filename FROM raw))
//!   SELECT keep.* FROM <table> keep
//!   JOIN dict ON keep.filename = dict.filename
//!   ANTI JOIN (SELECT dict.file_no, raw.file_row_number FROM raw JOIN dict USING (filename)) deletee
//!     ON dict.file_no = deletee.file_no AND keep.file_row_number = deletee.file_row_number
//!
//! where on V3 `keep.*` ends with the row lineage columns _row_id and _last_updated_sequence_number, and the kept
//! rows are written by an IcebergFileRewrite, which replaces the touched files in one snapshot.
//!
//! The paths are long, and the anti join's hash table holds one entry per deleted row, so it holds an 8-byte file
//! number instead: `dict` numbers the touched files, one row per file. `raw` keeps the path, but the scan produces it
//! as one value per chunk, which the materialized CTE stores compactly. The join with dict, whose build side becomes a
//! runtime filter on the keep scan's `filename`, skips the untouched files.
//!
//! DELETE ... USING can match a row more than once, so `deletee` can hold a position twice. The anti join removes the
//! row either way, so the number of deleted rows is not counted on `deletee` but on the probe side, where each row
//! of the table appears once: the rows of the touched files (the join with dict) minus the kept rows (the rows the
//! writer wrote). The counter of the touched rows also records their files, which the rewrite replaces: a file whose
//! rows are all deleted produces no kept row, but its rows still pass the join with dict.
//!
//! A copy-on-write UPDATE is planned the same way, with the new version of each matched row in `raw`, and writes the
//! kept rows UNION ALL those new versions. Every live row of a touched file is then written exactly once, unless an
//! UPDATE ... FROM matched a row more than once, which the rewrite detects as more rows written than touched.
//!
//! A copy-on-write MERGE is planned as merge-on-read, except that the IcebergDelete of its UPDATE and DELETE actions
//! collects the rows they take instead of writing delete files (IcebergCopyOnWriteMergeRows): a file number and the
//! file_row_number per row, and the filename once per file. Those are deletee and dict directly, so there is no raw:
//!
//!   WITH merged AS MATERIALIZED (<the MERGE>)            -- its one-row output, the count
//!   SELECT keep.* FROM <table> keep
//!   JOIN (SELECT files.* FROM files, merged) dict ON keep.filename = dict.filename
//!   ANTI JOIN (SELECT positions.* FROM positions, merged) deletee
//!     ON dict.file_no = deletee.file_no AND keep.file_row_number = deletee.file_row_number
//!
//! The cross products with `merged` make the MERGE run, and stage its own files, before the collections are read.
//! The rewrite writes only the kept rows; more positions than touched - kept means a row was matched more than once.
struct IcebergCopyOnWrite {
	//! Whether the plan of a DELETE or UPDATE is the scan of its table alone: no filter and no join. Every file with a
	//! live row is then replaced whole, without reading the table again: a DELETE drops the files, an UPDATE writes
	//! the new version of every row from its own scan. That is cheaper than merge-on-read too, which would write a
	//! delete file covering every row, so a merge-on-read table plans such a statement here as well.
	static bool RewritesWholeFiles(LogicalOperator &match_plan);
	static PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
	                                    IcebergTableSchemaVersion &table);
	static PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
	                                    IcebergTableSchemaVersion &table);
	//! A copy-on-write MERGE: merge_plan is the MERGE planned on plan (its join), and delete_actions the IcebergDelete
	//! of each of its UPDATE and DELETE actions, which are made to collect the rows they take
	static PhysicalOperator &PlanMerge(ClientContext &context, PhysicalPlanGenerator &planner, LogicalMergeInto &op,
	                                   PhysicalOperator &plan, PhysicalOperator &merge_plan,
	                                   const vector<reference<IcebergDelete>> &delete_actions,
	                                   IcebergTableSchemaVersion &table);
};

} // namespace duckdb
