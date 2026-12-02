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

#include <functional>

namespace duckdb {

class IcebergTableSchemaVersion;
class LogicalDelete;
class LogicalMergeInto;
class LogicalUpdate;
class PhysicalPlanGenerator;
class PhysicalTableScan;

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
//! A copy-on-write MERGE materializes its join as `matched`, which both the MERGE and raw read:
//!
//!   WITH matched AS MATERIALIZED (<the MERGE's join>),
//!        raw AS MATERIALIZED (SELECT m.filename, m.file_row_number
//!                             FROM matched m, (<the MERGE on matched>) merged WHERE <removes>), dict …
//!
//! The MERGE writes its new rows itself, and its UPDATE and DELETE actions write no delete files; removes is true for
//! the rows those actions take, so raw holds the positions whose old version the rewrite drops. The cross product with
//! the MERGE's one-row output makes the MERGE run, and stage its files, before raw is read. The rewrite writes only
//! the kept rows; raw holding more rows than touched - kept means a row was matched more than once.
struct IcebergCopyOnWrite {
	static PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
	                                    IcebergTableSchemaVersion &table);
	static PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
	                                    IcebergTableSchemaVersion &table);
	//! Plans the MERGE itself on the given input: the catalog's merge-on-read planning with the copy-on-write flags set
	using MergePlanner = std::function<PhysicalOperator &(PhysicalOperator &input)>;
	//! A copy-on-write MERGE: its join (merge_input) is materialized as `matched`, which feeds both the MERGE, which
	//! writes the new rows itself, and raw: the positions of the matched rows that an UPDATE or DELETE action takes.
	//! The rewrite writes only the kept rows.
	static PhysicalOperator &PlanMerge(ClientContext &context, PhysicalPlanGenerator &planner, LogicalMergeInto &op,
	                                   PhysicalOperator &merge_input, IcebergTableSchemaVersion &table,
	                                   MergePlanner plan_merge);
};

} // namespace duckdb
