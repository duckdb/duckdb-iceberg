#!/usr/bin/env python3
"""Live check of iceberg_remove_orphan_files against a OneLake Iceberg table (abfss://).

Usage: onelake_remove_orphan_files.py <iceberg.duckdb_extension>

Needs an az cli login whose identity can read the table through the OneLake Iceberg REST catalog and write to
its folder (CI: azure/login with GitHub OIDC), plus:
  ONELAKE_WAREHOUSE  '<workspace id>/<lakehouse id>'
  ONELAKE_TABLE      '<schema>.<table>' in that lakehouse

Each run drops a marker orphan next to the table's data files. A physical cleanup deletes only files older than
the 3-day retention floor, so a run deletes the markers of runs at least 3 days old. The script refuses to run
the physical cleanup unless every candidate is a marker, so it never deletes a file it did not create.
"""

import os
import subprocess
import sys
import time

import duckdb

MARKER = "zz-orphan-marker-"
CATALOG_URI = "https://onelake.table.fabric.microsoft.com/iceberg"


def storage_token():
    return subprocess.run(
        [
            "az",
            "account",
            "get-access-token",
            "--resource",
            "https://storage.azure.com",
            "--query",
            "accessToken",
            "-o",
            "tsv",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def literal(value):
    return "'" + value.replace("'", "''") + "'"


def check(condition, message):
    if not condition:
        raise AssertionError(message)
    print(f"ok   {message}")


def main():
    extension = sys.argv[1]
    warehouse = os.environ["ONELAKE_WAREHOUSE"]
    table = "onelake." + os.environ["ONELAKE_TABLE"]

    con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
    # core_nightly: the azure extension of DuckDB 2.0.1 fails any listing that meets OneLake's sparse _delta_log
    # entry (duckdb-azure#226, fixed in #227)
    con.execute("INSTALL azure FROM core_nightly; LOAD azure")
    con.execute(f"LOAD {literal(extension)}")
    con.execute("SET azure_transport_option_type = 'curl'")
    print(
        con.execute(
            "SELECT extension_name, extension_version FROM duckdb_extensions() "
            "WHERE extension_name IN ('iceberg', 'azure')"
        ).fetchall()
    )
    # The catalog takes a bearer token for storage.azure.com; the files use the az cli login, with the same identity
    con.execute(f"CREATE SECRET onelake_catalog (TYPE iceberg, TOKEN {literal(storage_token())})")
    con.execute("CREATE SECRET onelake_files (TYPE azure, PROVIDER credential_chain, CHAIN 'cli')")
    con.execute(
        f"ATTACH {literal(warehouse)} AS onelake (TYPE iceberg, URI {literal(CATALOG_URI)}, "
        "SECRET onelake_catalog, ACCESS_DELEGATION_MODE 'none')"
    )

    def scan():
        return con.execute(f"SELECT count(*), sum(hash(t)::HUGEINT) FROM {table} AS t").fetchone()

    def cleanup(dry_run, older_than=None):
        cutoff = f", older_than => {literal(older_than)}::TIMESTAMP" if older_than else ""
        return con.execute(
            f"SELECT error_code, orphan_file_locations, deleted_file_count, failed_file_locations, scanned_files, "
            f"referenced_files FROM iceberg_remove_orphan_files({literal(table)}, dry_run => {str(dry_run).lower()}"
            f"{cutoff})"
        ).fetchone()

    def listed(pattern):
        return {row[0] for row in con.execute(f"SELECT file FROM glob({literal(pattern)})").fetchall()}

    before = scan()
    check(before[0] > 0, f"{table} has {before[0]} rows")
    data_files = [
        row[0]
        for row in con.execute(
            f"SELECT file_path FROM iceberg_metadata({literal(table)}) WHERE status != 'DELETED'"
        ).fetchall()
    ]
    check(len(data_files) > 0, f"{len(data_files)} referenced manifest entries")
    data_dir = data_files[0].rsplit("/", 1)[0]
    table_dir = data_dir.rsplit("/", 1)[0] if data_dir.endswith("/data") else data_dir
    print(f"table folder: {table_dir}")
    delta_log_before = listed(table_dir + "/_delta_log/**")
    print(f"_delta_log entries: {len(delta_log_before)}")

    # A new orphan in the folder of the live data files, in the spelling the table uses
    marker = f"{data_dir}/{MARKER}{int(time.time())}-{os.environ.get('GITHUB_RUN_ID', 'local')}.parquet"
    con.execute(f"COPY (SELECT 42 AS marker) TO {literal(marker)} (FORMAT parquet)")
    check(marker in listed(data_dir + "/*.parquet"), f"wrote marker {marker}")

    # Any cutoff works for a preview: with one in the future, every unreferenced file is a candidate
    code, preview, deleted, failed, scanned, referenced = cleanup(True, "2999-01-01")
    print(f"preview: {code}, scanned {scanned}, referenced {referenced}, candidates {len(preview)}")
    for path in preview:
        print(f"  candidate {path}")
    check(code == "SUCCESS" and deleted == 0, "the preview succeeds and deletes nothing")
    check(marker in preview, "the new marker is a candidate")
    check(not set(data_files) & set(preview), "no referenced data file is a candidate")

    def hidden(path):
        parts = path[len(table_dir) + 1 :].split("/") if path.startswith(table_dir + "/") else []
        return any(part[:1] in ("_", ".") and "=" not in part for part in parts)

    check(not any(hidden(p) for p in preview), "no hidden path (_delta_log, _x, .x) is a candidate")

    # The physical run only deletes files past the retention floor. Refuse to run it unless those are all markers.
    _, due, _, _, _, _ = cleanup(True)
    print(f"due for deletion (older than 3 days): {len(due)}")
    foreign = [p for p in due if MARKER not in p.rsplit("/", 1)[-1]]
    check(not foreign, f"every file due for deletion is a marker of an earlier run (foreign: {foreign})")

    code, deleted_paths, deleted, failed, _, _ = cleanup(False)
    check(code == "SUCCESS" and not failed, f"the cleanup succeeds ({code}, failed {failed})")
    check(sorted(deleted_paths) == sorted(due), f"the cleanup deleted exactly the {len(due)} markers due")

    remaining = listed(data_dir + "/*.parquet")
    check(not set(deleted_paths) & remaining, "the deleted markers are gone from storage")
    check(marker in remaining, "the new marker, inside the retention period, is still there")
    stored = listed(table_dir + "/**")
    missing = [p for p in data_files if p not in stored]
    check(not missing, f"every referenced data file is still in storage (missing: {missing})")
    check(listed(table_dir + "/_delta_log/**") == delta_log_before, "_delta_log is unchanged")
    check(scan() == before, "the table reads the same rows after the cleanup")
    if not due:
        print("note: no marker was old enough to delete; a run at least 3 days after this one deletes this marker")
    return 0


if __name__ == "__main__":
    sys.exit(main())
