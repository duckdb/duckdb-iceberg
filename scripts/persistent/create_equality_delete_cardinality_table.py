#!/usr/bin/env python3
"""Builds data/persistent/equality_delete_cardinality: equality delete records that match fewer rows than they count.

Run from the repository root.

  snapshot 1 (sequence number 1)  one data file, id 0 to 9
  snapshot 2 (sequence number 2)  one equality delete file on id: 0 and 100 to 108

The delete file holds 10 records but removes only the row with id 0, so the table has 9 rows while the manifest
counts give 10 - 10 = 0. Flink's upsert writer produces the same shape: it writes an equality delete for every
key it touches, including new keys and keys whose only rows are in the same commit.
"""

from __future__ import annotations

import importlib.util
import shutil
from pathlib import Path

import pyarrow as pa
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField

# Reuse the table builder of the nested-field tables, with this table's output directory.
spec = importlib.util.spec_from_file_location(
    "nested", Path(__file__).with_name("create_equality_delete_nested_field_table.py")
)
nested = importlib.util.module_from_spec(spec)
spec.loader.exec_module(nested)
nested.OUTPUT_ROOT = Path("data/persistent")

NAME = "equality_delete_cardinality"


def main() -> None:
    shutil.rmtree(nested.OUTPUT_ROOT / NAME, ignore_errors=True)
    schema = Schema(NestedField(1, "id", LongType(), required=False), schema_id=0)
    data_schema = pa.schema([nested.field("id", pa.int64(), 1)])
    rows = [{"id": i} for i in range(10)]
    deletes = [([1], data_schema, [{"id": i} for i in [0, *range(100, 109)]])]
    print(nested.build_table(NAME, [schema], data_schema, rows, deletes))


if __name__ == "__main__":
    main()
