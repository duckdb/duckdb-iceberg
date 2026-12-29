import json
from operator import itemgetter
from pathlib import Path
from urllib.parse import urlparse

import pytest
from pyiceberg.conversions import from_json
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.table import StaticTable
from pyiceberg.types import ListType, LongType, MapType, StructType


TABLES = Path(__file__).resolve().parents[2] / "data/persistent/iceberg_verification"
UPSTREAM_ROOT = Path("/tmp/iceberg-verification/reference-tables")


class ReferenceFileIO(PyArrowFileIO):
    """Resolve the absolute file URIs embedded in the Apache tables in this checkout."""

    def new_input(self, location):
        uri = urlparse(location)
        path = Path(uri.path)
        if uri.scheme == "file" and path.is_relative_to(UPSTREAM_ROOT):
            location = str(TABLES / path.relative_to(UPSTREAM_ROOT))
        return super().new_input(location)


def snapshots():
    for entry in json.loads((TABLES / "index.json").read_text())["tables"]:
        oracle = TABLES / entry["name"] / "expected/scan.json"
        for snapshot in json.loads(oracle.read_text())["snapshots"]:
            yield pytest.param(entry["metadata"], snapshot, id=f"{entry['name']}@{snapshot['snapshot-id']}")


def decode_expected(value, field_type):
    if value is None:
        return None
    if isinstance(field_type, StructType):
        return {f.name: decode_expected(value[str(f.field_id)], f.field_type) for f in field_type.fields}
    if isinstance(field_type, ListType):
        return [decode_expected(v, field_type.element_type) for v in value]
    if isinstance(field_type, MapType):
        return {
            decode_expected(k, field_type.key_type): decode_expected(v, field_type.value_type)
            for k, v in zip(value["keys"], value["values"], strict=True)
        }
    if isinstance(field_type, LongType):
        # The Apache corpus encodes 64-bit integers as JSON strings.
        return int(value)
    return from_json(field_type, value)


@pytest.mark.parametrize(("metadata", "snapshot"), snapshots())
def test_reference_scan(metadata, snapshot):
    table = StaticTable.from_metadata(str(TABLES / metadata), {"py-io-impl": f"{__name__}.ReferenceFileIO"})
    scan = table.scan(snapshot_id=int(snapshot["snapshot-id"]))
    actual = scan.to_arrow().to_pylist(maps_as_pydicts="strict")
    schema = scan.projection().as_struct()
    expected = [decode_expected(row, schema) for row in snapshot["rows"]]
    assert sorted(actual, key=itemgetter("id")) == sorted(expected, key=itemgetter("id"))
