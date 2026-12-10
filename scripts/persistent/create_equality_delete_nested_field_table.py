#!/usr/bin/env python3
"""Builds the tables in data/persistent/equality_delete_nested_field: equality deletes on fields inside structs.

Run from the repository root. Each table has one data file and one snapshot per delete file after it. The delete
files store a nested field inside its structs, as Iceberg writers do, unless a delete says otherwise.

  struct_field   id, s struct<x, y>. Deletes: s.x = 2; (id, s.y) in (7, 'g'), (8, 'h'); s.x NULL and s NULL;
                 then x = 1 stored as a top-level column, as DuckDB's equality-delete writer does
  dropped_field  The first three deletes of struct_field, then s.x is dropped from the schema
  deep_field     id, s struct<t struct<x>, y>. Deletes: s.t.x = 2; s.t.x NULL
  list_field     id, l list<int>, with a delete on the list's element, which equality deletes can't use
  large_delete   5000 rows with s.x = id, and a delete file of 3000 rows: s.x from 0 to 2999
"""

from __future__ import annotations

import json
import shutil
import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    ManifestContent,
    ManifestEntry,
    ManifestEntryStatus,
    ManifestWriterV2,
    write_manifest_list,
)
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.typedef import Record
from pyiceberg.types import IntegerType, ListType, LongType, NestedField, StringType, StructType

OUTPUT_ROOT = Path("data/persistent/equality_delete_nested_field")
# File names hold UUIDs, as Iceberg writers make them. They are derived from the table name, so running the script
# again writes the same names.
UUID_NAMESPACE = uuid.UUID("4f0c9a52-6f0e-4b8e-9d55-2b2c6f1d3e7a")
DATA_SNAPSHOT_ID = 5_000_000_000_000_000_000
FIRST_TIMESTAMP_MS = 1_764_000_000_000


class DeleteManifestWriterV2(ManifestWriterV2):
    def content(self) -> ManifestContent:
        return ManifestContent.DELETES

    @property
    def _meta(self) -> dict[str, str]:
        return {**super()._meta, "content": "deletes"}


def field_id(value: int) -> dict[bytes, bytes]:
    return {b"PARQUET:field_id": str(value).encode()}


def field(name: str, arrow_type: pa.DataType, value: int) -> pa.Field:
    return pa.field(name, arrow_type, metadata=field_id(value))


def schema_json(schema: Schema) -> dict:
    return json.loads(schema.model_dump_json(by_alias=True))


def write_parquet(path: Path, rows: list[dict], schema: pa.Schema) -> int:
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
    return path.stat().st_size


def build_table(name: str, schemas: list[Schema], data_schema: pa.Schema, rows: list[dict],
                deletes: list[tuple[list[int], pa.Schema, list[dict]]]) -> Path:
    """'schemas' holds every schema of the table, the current one last. The snapshots use the first one."""
    table_root = OUTPUT_ROOT / name
    (table_root / "data").mkdir(parents=True)
    (table_root / "metadata").mkdir()
    io = PyArrowFileIO()
    snapshot_schema = schemas[0]

    snapshots = []
    manifests = []
    for index in range(len(deletes) + 1):
        snapshot_id = DATA_SNAPSHOT_ID + index
        sequence_number = index + 1
        commit_uuid = uuid.uuid5(UUID_NAMESPACE, f"{name}/{snapshot_id}")
        if index == 0:
            path = table_root / "data" / f"00000-0-{commit_uuid}.parquet"
            data_file = DataFile.from_args(
                content=DataFileContent.DATA,
                file_path=str(path),
                file_format="PARQUET",
                partition=Record(),
                record_count=len(rows),
                file_size_in_bytes=write_parquet(path, rows, data_schema),
                spec_id=0,
            )
            writer_class = ManifestWriterV2
            summary = {"operation": "append", "added-data-files": "1", "added-records": str(len(rows))}
        else:
            equality_ids, delete_schema, delete_rows = deletes[index - 1]
            path = table_root / "data" / f"eq-delete-{commit_uuid}.parquet"
            data_file = DataFile.from_args(
                content=DataFileContent.EQUALITY_DELETES,
                file_path=str(path),
                file_format="PARQUET",
                partition=Record(),
                record_count=len(delete_rows),
                file_size_in_bytes=write_parquet(path, delete_rows, delete_schema),
                equality_ids=equality_ids,
                spec_id=0,
            )
            writer_class = DeleteManifestWriterV2
            summary = {"operation": "delete", "added-delete-files": "1",
                       "added-equality-deletes": str(len(delete_rows))}

        manifest_path = table_root / "metadata" / f"{commit_uuid}-m0.avro"
        with writer_class(
            spec=PartitionSpec(spec_id=0),
            schema=snapshot_schema,
            output_file=io.new_output(str(manifest_path)),
            snapshot_id=snapshot_id,
            avro_compression="gzip",
        ) as writer:
            writer.add(
                ManifestEntry.from_args(
                    status=ManifestEntryStatus.ADDED,
                    snapshot_id=snapshot_id,
                    sequence_number=sequence_number,
                    file_sequence_number=sequence_number,
                    data_file=data_file,
                )
            )
        manifests.append(writer.to_manifest_file())

        manifest_list_path = table_root / "metadata" / f"snap-{snapshot_id}-1-{commit_uuid}.avro"
        parent_snapshot_id = snapshot_id - 1 if index > 0 else None
        with write_manifest_list(
            format_version=2,
            output_file=io.new_output(str(manifest_list_path)),
            snapshot_id=snapshot_id,
            parent_snapshot_id=parent_snapshot_id,
            sequence_number=sequence_number,
            avro_compression="gzip",
        ) as manifest_list_writer:
            manifest_list_writer.add_manifests(manifests)

        snapshot = {
            "sequence-number": sequence_number,
            "snapshot-id": snapshot_id,
            "timestamp-ms": FIRST_TIMESTAMP_MS + 1000 * index,
            "summary": summary,
            "manifest-list": str(manifest_list_path),
            "schema-id": snapshot_schema.schema_id,
        }
        if parent_snapshot_id is not None:
            snapshot["parent-snapshot-id"] = parent_snapshot_id
        snapshots.append(snapshot)

    current = snapshots[-1]
    metadata = {
        "format-version": 2,
        "table-uuid": str(uuid.uuid5(UUID_NAMESPACE, name)),
        "location": str(table_root),
        "last-sequence-number": current["sequence-number"],
        "last-updated-ms": current["timestamp-ms"],
        "last-column-id": max(schema.highest_field_id for schema in schemas),
        "current-schema-id": schemas[-1].schema_id,
        "schemas": [schema_json(schema) for schema in schemas],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": current["snapshot-id"],
        "refs": {"main": {"snapshot-id": current["snapshot-id"], "type": "branch"}},
        "snapshots": snapshots,
        "snapshot-log": [{"snapshot-id": s["snapshot-id"], "timestamp-ms": s["timestamp-ms"]} for s in snapshots],
        "metadata-log": [],
    }
    metadata_path = table_root / "metadata" / "v1.metadata.json"
    metadata_path.write_text(json.dumps(metadata, indent=2))
    (table_root / "metadata" / "version-hint.text").write_text("1")
    return metadata_path


def struct_field_tables():
    """struct_field and dropped_field: id (1), s (2) struct<x (3), y (4)>"""
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "s", StructType(NestedField(3, "x", IntegerType(), required=False),
                                       NestedField(4, "y", StringType(), required=False)), required=False),
        schema_id=0,
    )
    without_x = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "s", StructType(NestedField(4, "y", StringType(), required=False)), required=False),
        schema_id=1,
    )
    x, y, id_ = field("x", pa.int32(), 3), field("y", pa.string(), 4), field("id", pa.int64(), 1)
    data_schema = pa.schema([id_, field("s", pa.struct([x, y]), 2)])
    rows = [
        {"id": 1, "s": {"x": 1, "y": "a"}},
        {"id": 2, "s": {"x": 2, "y": "b"}},
        {"id": 3, "s": {"x": 3, "y": "c"}},
        {"id": 4, "s": {"x": 2, "y": "d"}},
        {"id": 5, "s": {"x": None, "y": "e"}},
        {"id": 6, "s": None},
        {"id": 7, "s": {"x": 7, "y": "g"}},
        {"id": 8, "s": {"x": 8, "y": None}},
    ]
    s_x = pa.schema([field("s", pa.struct([x]), 2)])
    deletes = [
        # s.x = 2
        ([3], s_x, [{"s": {"x": 2}}]),
        # (id, s.y) = (7, 'g') or (8, 'h')
        ([1, 4], pa.schema([id_, field("s", pa.struct([y]), 2)]), [{"id": 7, "s": {"y": "g"}}, {"id": 8, "s": {"y": "h"}}]),
        # s.x = NULL
        ([3], s_x, [{"s": {"x": None}}, {"s": None}]),
    ]
    # x = 1, stored as a top-level column
    top_level_delete = ([3], pa.schema([x]), [{"x": 1}])
    build_table("struct_field", [schema], data_schema, rows, deletes + [top_level_delete])
    build_table("dropped_field", [schema, without_x], data_schema, rows, deletes)


def deep_field_table():
    """id (1), s (2) struct<t (3) struct<x (4)>, y (5)>"""
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "s", StructType(
            NestedField(3, "t", StructType(NestedField(4, "x", IntegerType(), required=False)), required=False),
            NestedField(5, "y", StringType(), required=False)), required=False),
        schema_id=0,
    )
    x = field("x", pa.int32(), 4)
    data_schema = pa.schema([field("id", pa.int64(), 1),
                             field("s", pa.struct([field("t", pa.struct([x]), 3), field("y", pa.string(), 5)]), 2)])
    rows = [
        {"id": 1, "s": {"t": {"x": 1}, "y": "a"}},
        {"id": 2, "s": {"t": {"x": 2}, "y": "b"}},
        {"id": 3, "s": {"t": None, "y": "c"}},
        {"id": 4, "s": None},
        {"id": 5, "s": {"t": {"x": None}, "y": "e"}},
        {"id": 6, "s": {"t": {"x": 2}, "y": "f"}},
    ]
    s_t_x = pa.schema([field("s", pa.struct([field("t", pa.struct([x]), 3)]), 2)])
    deletes = [
        # s.t.x = 2
        ([4], s_t_x, [{"s": {"t": {"x": 2}}}]),
        # s.t.x = NULL
        ([4], s_t_x, [{"s": {"t": {"x": None}}}]),
    ]
    build_table("deep_field", [schema], data_schema, rows, deletes)


def list_field_table():
    """id (1), l (2) list<int (3)>"""
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "l", ListType(3, IntegerType(), element_required=False), required=False),
        schema_id=0,
    )
    data_schema = pa.schema([field("id", pa.int64(), 1),
                             field("l", pa.list_(field("element", pa.int32(), 3)), 2)])
    rows = [{"id": 1, "l": [1, 2]}, {"id": 2, "l": [3]}]
    deletes = [([3], data_schema.remove(0), [{"l": [3]}])]
    build_table("list_field", [schema], data_schema, rows, deletes)


def large_delete_table():
    """id (1), s (2) struct<x (3)>"""
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "s", StructType(NestedField(3, "x", IntegerType(), required=False)), required=False),
        schema_id=0,
    )
    x = field("x", pa.int32(), 3)
    data_schema = pa.schema([field("id", pa.int64(), 1), field("s", pa.struct([x]), 2)])
    rows = [{"id": i, "s": {"x": i}} for i in range(5000)]
    deletes = [([3], pa.schema([field("s", pa.struct([x]), 2)]), [{"s": {"x": i}} for i in range(3000)])]
    build_table("large_delete", [schema], data_schema, rows, deletes)


if __name__ == "__main__":
    shutil.rmtree(OUTPUT_ROOT, ignore_errors=True)
    struct_field_tables()
    deep_field_table()
    list_field_table()
    large_delete_table()
    print(OUTPUT_ROOT)
