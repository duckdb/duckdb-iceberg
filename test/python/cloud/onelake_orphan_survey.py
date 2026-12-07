#!/usr/bin/env python3
"""Temporary: dry run of iceberg_remove_orphan_files on every table of a OneLake lakehouse. Deletes nothing."""

import os
import subprocess
import sys

import duckdb

CATALOG_URI = "https://onelake.table.fabric.microsoft.com/iceberg"


def literal(value):
    return "'" + value.replace("'", "''") + "'"


def main():
    token = subprocess.run(
        ["az", "account", "get-access-token", "--resource", "https://storage.azure.com", "--query", "accessToken"]
        + ["-o", "tsv"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
    con.execute("INSTALL azure FROM core_nightly; LOAD azure")
    con.execute(f"LOAD {literal(sys.argv[1])}")
    con.execute("SET azure_transport_option_type = 'curl'")
    con.execute(f"CREATE SECRET onelake_catalog (TYPE iceberg, TOKEN {literal(token)})")
    con.execute("CREATE SECRET onelake_files (TYPE azure, PROVIDER credential_chain, CHAIN 'cli')")
    con.execute(
        f"ATTACH {literal(os.environ['ONELAKE_WAREHOUSE'])} AS onelake (TYPE iceberg, URI {literal(CATALOG_URI)}, "
        "SECRET onelake_catalog, ACCESS_DELEGATION_MODE 'none')"
    )
    tables = con.execute(
        "SELECT schema_name, table_name FROM duckdb_tables() WHERE database_name = 'onelake' ORDER BY ALL"
    ).fetchall()
    print(f"{len(tables)} tables")
    total = 0
    for schema, name in tables:
        table = f"onelake.{schema}.{name}"
        try:
            # No older_than: the default 3-day cutoff, exactly what a physical run would delete
            code, orphans, scanned, referenced = con.execute(
                "SELECT error_code, orphan_file_locations, scanned_files, referenced_files "
                f"FROM iceberg_remove_orphan_files({literal(table)}, dry_run => true)"
            ).fetchone()
        except Exception as error:
            print(f"\n{table}: ERROR {str(error)[:400]}")
            continue
        print(f"\n{table}: {code}, scanned {scanned}, referenced {referenced}, old orphans {len(orphans)}")
        if not orphans:
            continue
        total += len(orphans)
        # Is any candidate still named by the Delta log? Deleting it would break Delta readers.
        root = os.path.commonpath([o.split("://", 1)[1] for o in orphans])
        delta_text = ""
        for base in {orphans[0].split("/Tables/", 1)[0]}:
            folder = f"{base}/Tables/{schema}/{name}" if "/Tables/" in orphans[0] else None
            if folder:
                try:
                    rows = con.execute(
                        f"SELECT content FROM read_text({literal(folder + '/_delta_log/*.json')})"
                    ).fetchall()
                    delta_text = "\n".join(r[0] for r in rows)
                    print(f"  _delta_log json files: {len(rows)}")
                except Exception as error:
                    print(f"  _delta_log not readable: {str(error)[:200]}")
        in_delta = [o for o in orphans if delta_text and o.rsplit("/", 1)[1] in delta_text]
        print(f"  candidates still named in _delta_log json: {len(in_delta)}")
        for path in orphans[:15]:
            mark = "  [in _delta_log]" if path in in_delta else ""
            print(f"  {path}{mark}")
        if len(orphans) > 15:
            print(f"  ... {len(orphans) - 15} more (common root {root})")
    print(f"\ntotal old orphans: {total}")


if __name__ == "__main__":
    main()
