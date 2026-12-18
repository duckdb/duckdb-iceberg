"""Backport the DuckLake writer fixes needed with the pinned DuckDB core to the build copy."""

import argparse
from pathlib import Path


FIXES = {
    # duckdb/ducklake#1820: write Iceberg's reserved position-delete field IDs.
    "src/storage/ducklake_delete.cpp": [
        ("MultiFileReader::FILENAME_FIELD_ID", "MultiFileReader::DELETE_FILE_PATH_FIELD_ID"),
        ("MultiFileReader::ORDINAL_FIELD_ID", "MultiFileReader::DELETE_POS_FIELD_ID"),
    ],
    # duckdb/ducklake#1881: RESET PARTITIONED BY leaves a spec with zero fields.
    "src/storage/ducklake_insert.cpp": [
        (
            "if (copy_input.partition_data) {\n\t\tcopy.partition_output = true;",
            "if (GetPartitionId(copy_input.partition_data).IsValid()) {\n\t\tcopy.partition_output = true;",
        ),
        (
            "if (copy_input.partition_data) {\n\t\t// we are partitioning - generate partition expressions (if any)",
            "if (copy.partition_output) {\n\t\t// generate the partition expressions",
        ),
    ],
}


def prepare(source: Path, destination: Path):
    source = source.resolve()
    destination = destination.resolve()
    if source == destination or source in destination.parents:
        raise ValueError("The generated DuckLake source directory must be separate from its checkout")
    files = [source / "CMakeLists.txt"]
    for folder in ("src", "test", "data"):
        files.extend(path for path in (source / folder).rglob("*") if path.is_file())
    for path in files:
        relative = path.relative_to(source)
        contents = path.read_bytes()
        if relative.as_posix() in FIXES:
            text = contents.decode()
            for old, new in FIXES[relative.as_posix()]:
                if new in text:
                    continue
                if text.count(old) != 1:
                    raise ValueError(f"Rebase the DuckLake compatibility fix for {relative}")
                text = text.replace(old, new)
            contents = text.encode()
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        if not target.exists() or target.read_bytes() != contents:
            target.write_bytes(contents)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    prepare(args.source, args.destination)
