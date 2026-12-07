#!/usr/bin/env python3
"""Physical orphan cleanup against a copy of a real OneLake Iceberg table, served by a fake OneLake.

Usage: onelake_orphan_files_replay.py <iceberg.duckdb_extension>

The live test (onelake_remove_orphan_files.py) can only delete files older than the 3-day retention floor, and
Azure does not let a client set a file's modification time. This test copies the table's files from OneLake
(metadata, manifests, data and _delta_log) and serves them from a local server that speaks the DFS and Blob
endpoints the azure extension uses, dated 2020. Like OneLake, it accepts both the names and the IDs of the
workspace and the item. A mock REST catalog answers LoadTable as OneLake does, with every path in the ID form,
while the copied files keep the names. Then:

- with a metadata file that differs under the two spellings, the cleanup refuses and deletes nothing;
- otherwise it deletes exactly the planted orphans, keeps fresh and hidden files, and the table reads the same rows.

Needs the same az cli login and environment as onelake_remove_orphan_files.py.
"""

import email.utils
import http.server
import json
import os
import sys
import threading
import time
import urllib.parse
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from scripts.mock_rest_catalog.server import MockServer  # noqa: E402

ONELAKE_HOST = "onelake.dfs.fabric.microsoft.com"
CATALOG_URI = "https://onelake.table.fabric.microsoft.com/iceberg"
OLD = email.utils.formatdate(time.mktime((2020, 1, 1, 0, 0, 0, 0, 0, 0)), usegmt=True)


def literal(value):
    return "'" + value.replace("'", "''") + "'"


def check(condition, message):
    if not condition:
        raise AssertionError(message)
    print(f"ok   {message}")


def connect(extension):
    con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
    con.execute("INSTALL azure FROM core_nightly; LOAD azure")
    con.execute(f"LOAD {literal(extension)}")
    con.execute("SET azure_transport_option_type = 'curl'")
    return con


def copy_live_table(extension, warehouse, table):
    """Return (workspace name, item name, path of the table below the item, files) for the live table."""
    con = connect(extension)
    token = (
        os.popen("az account get-access-token --resource https://storage.azure.com --query accessToken -o tsv")
        .read()
        .strip()
    )
    con.execute(f"CREATE SECRET onelake_catalog (TYPE iceberg, TOKEN {literal(token)})")
    con.execute("CREATE SECRET onelake_files (TYPE azure, PROVIDER credential_chain, CHAIN 'cli')")
    con.execute(
        f"ATTACH {literal(warehouse)} AS onelake (TYPE iceberg, URI {literal(CATALOG_URI)}, "
        "SECRET onelake_catalog, ACCESS_DELEGATION_MODE 'none')"
    )
    data_file = con.execute(
        f"SELECT file_path FROM iceberg_metadata({literal('onelake.' + table)}) LIMIT 1"
    ).fetchone()[0]
    table_dir = data_file.rsplit("/", 2)[0]
    # abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<item>/<path>
    authority, _, rest = table_dir[len("abfss://") :].partition("/")
    workspace = authority.split("@")[0]
    item, _, table_path = rest.partition("/")
    files = {}
    for name, content in con.execute(
        f"SELECT filename, content FROM read_blob({literal(table_dir + '/**')})"
    ).fetchall():
        # Leave out the live test's markers: they are orphans of the live table, not of this copy's scenario
        if "zz-orphan-marker-" not in name:
            files[name.split("/", 3)[3]] = content
    print(f"copied {len(files)} files of {table_dir}")
    return workspace, item, table_path, files


class FakeOneLake(http.server.ThreadingHTTPServer):
    """DFS and Blob endpoints of one OneLake workspace, addressable by name or by ID."""

    def __init__(self, workspace, workspace_id, item, item_id, files):
        super().__init__(("127.0.0.1", 0), FakeHandler)
        self.workspace, self.workspace_id, self.item, self.item_id = workspace, workspace_id, item, item_id
        # path below the workspace in the name form -> [bytes, Last-Modified]
        self.files = {path: [content, OLD] for path, content in files.items()}
        self.deleted = []
        self.tampered = None  # a path that reads differently when addressed by name

    def resolve(self, container, path):
        """Map a request to (name-form path, whether the request used IDs)."""
        if container not in (self.workspace, self.workspace_id):
            return None, False
        first, _, rest = path.partition("/")
        by_id = container == self.workspace_id or first == self.item_id
        if first == self.item_id:
            first = self.item
        return (first + ("/" + rest if rest else "")), by_id

    def spell(self, path, by_id):
        if not by_id:
            return path
        first, _, rest = path.partition("/")
        return (self.item_id if first == self.item else first) + ("/" + rest if rest else "")

    def directories(self):
        return {"/".join(f.split("/")[:i]) for f in self.files for i in range(1, f.count("/") + 1)}


class FakeHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def parse(self):
        url = urllib.parse.urlsplit(self.path)
        query = {k: v[0] for k, v in urllib.parse.parse_qs(url.query, keep_blank_values=True).items()}
        parts = urllib.parse.unquote(url.path).lstrip("/").split("/", 2)  # account, container, path
        container = parts[1] if len(parts) > 1 else ""
        return container, (parts[2] if len(parts) > 2 else ""), query

    def reply(self, code, body=b"", headers=None, head=False):
        self.send_response(code)
        headers = dict(headers or {})
        headers.setdefault("x-ms-request-id", "00000000-0000-0000-0000-000000000000")
        headers.setdefault("x-ms-version", "2023-11-03")
        for k, v in headers.items():
            self.send_header(k, v)
        if not head or "Content-Length" not in headers:
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if not head:
            self.wfile.write(body)

    def not_found(self, head=False):
        body = b"" if head else b'{"error":{"code":"PathNotFound","message":"not found"}}'
        self.reply(404, body, {"x-ms-error-code": "PathNotFound", "Content-Type": "application/json"}, head)

    def content(self, path, by_id):
        data, modified = self.server.files[path]
        if self.server.tampered == path and not by_id:
            data = data + b" "
        return data, modified

    def headers_for(self, data, modified):
        return {
            "Last-Modified": modified,
            "ETag": '"0x1"',
            "x-ms-blob-type": "BlockBlob",
            "x-ms-creation-time": modified,
            "x-ms-server-encrypted": "true",
            "x-ms-lease-state": "available",
            "x-ms-lease-status": "unlocked",
            "x-ms-resource-type": "file",
            "Content-Type": "application/octet-stream",
            "Content-Length": str(len(data)),
        }

    def do_HEAD(self):
        container, raw, _ = self.parse()
        path, by_id = self.server.resolve(container, raw)
        if path in self.server.files:
            self.reply(200, headers=self.headers_for(*self.content(path, by_id)), head=True)
        elif path is not None and path.rstrip("/") in self.server.directories():
            headers = {
                "Last-Modified": OLD,
                "ETag": '"0x1"',
                "x-ms-meta-hdi_isfolder": "true",
                "x-ms-resource-type": "directory",
                "x-ms-blob-type": "BlockBlob",
            }
            self.reply(200, headers=headers, head=True)
        else:
            self.not_found(head=True)

    def do_GET(self):
        container, raw, query = self.parse()
        if query.get("resource") == "filesystem":
            return self.list_paths(container, query)
        path, by_id = self.server.resolve(container, raw)
        if path not in self.server.files:
            return self.not_found()
        data, modified = self.content(path, by_id)
        headers, code = self.headers_for(data, modified), 200
        rng = self.headers.get("x-ms-range") or self.headers.get("Range")
        if rng:
            lo, hi = rng.split("=")[1].split("-")
            lo, hi = int(lo), min(int(hi) if hi else len(data) - 1, len(data) - 1)
            headers["Content-Range"] = f"bytes {lo}-{hi}/{len(data)}"
            data, code = data[lo : hi + 1], 206
            headers["Content-Length"] = str(len(data))
        self.reply(code, data, headers)

    def do_DELETE(self):
        container, raw, _ = self.parse()
        path, _ = self.server.resolve(container, raw)
        if path not in self.server.files:
            return self.not_found()
        del self.server.files[path]
        self.server.deleted.append(path)
        self.reply(200)

    def list_paths(self, container, query):
        directory, by_id = self.server.resolve(container, query.get("directory", "").strip("/"))
        if directory is None:
            return self.not_found()
        dirs = self.server.directories()
        if directory and directory not in dirs:
            return self.not_found()
        prefix = directory + "/" if directory else ""
        entries = [(n, True) for n in sorted(dirs) if n.startswith(prefix)]
        entries += [(n, False) for n in sorted(self.server.files) if n.startswith(prefix)]
        if query.get("recursive") != "true":
            entries = [(n, d) for n, d in entries if "/" not in n[len(prefix) :]]
        paths = []
        for name, is_dir in entries:
            modified = OLD if is_dir else self.server.files[name][1]
            entry = dict(
                name=self.server.spell(name, by_id),
                lastModified=modified,
                etag="0x1",
                owner="$superuser",
                group="$superuser",
                permissions="rwxr-x---",
                contentLength="0" if is_dir else str(len(self.server.files[name][0])),
            )
            if is_dir:
                entry["isDirectory"] = "true"
            paths.append(entry)
        self.reply(200, json.dumps({"paths": paths}).encode(), {"Content-Type": "application/json"})


def main():
    extension = sys.argv[1]
    warehouse = os.environ["ONELAKE_WAREHOUSE"]
    table = os.environ["ONELAKE_TABLE"]
    workspace_id, item_id = warehouse.split("/")
    namespace, table_name = table.split(".")
    workspace, item, table_path, files = copy_live_table(extension, warehouse, table)

    metadata_files = sorted(
        p for p in files if p.startswith(f"{item}/{table_path}/metadata/") and p.endswith(".metadata.json")
    )
    current = metadata_files[-1]
    name_root = f"abfss://{workspace}@{ONELAKE_HOST}/{item}"
    id_root = f"abfss://{workspace_id}@{ONELAKE_HOST}/{item_id}"
    # OneLake's LoadTable: the current metadata, with every path in the ID form
    metadata = json.loads(files[current].decode().replace(name_root, id_root))
    check(metadata["location"].startswith(id_root), f"LoadTable spells the location {metadata['location']}")

    table_dir = f"{item}/{table_path}"
    original = set(files)
    planted_orphans = [
        f"{table_dir}/data/orphan-old.parquet",
        f"{table_dir}/metadata/orphan-old.avro",
        f"{table_dir}/data/_col=1/orphan.parquet",
    ]
    planted_kept = [
        f"{table_dir}/_delta_log/99999999999999999999.json",
        f"{table_dir}/data/_tmp/part.parquet",
        f"{table_dir}/data/.part.parquet.crc",
        f"{table_dir}/data/orphan-fresh.parquet",
    ]
    store = FakeOneLake(workspace, workspace_id, item, item_id, files)
    for path in planted_orphans + planted_kept:
        store.files[path] = [b"PAR1 planted PAR1", OLD]
    store.files[f"{table_dir}/data/orphan-fresh.parquet"][1] = email.utils.formatdate(usegmt=True)
    threading.Thread(target=store.serve_forever, daemon=True).start()
    endpoint = f"http://127.0.0.1:{store.server_address[1]}/onelake"

    with MockServer(Path(os.environ.get("RUNNER_TEMP", "/tmp")) / "onelake-replay-catalog") as rest:
        rest.catalog.create_namespace({"namespace": [namespace]})
        schema = {"type": "struct", "fields": [{"id": 1, "name": "id", "type": "int", "required": False}]}
        response = rest.catalog.create((namespace,), {"name": table_name, "schema": schema, "stage-create": True})
        response["metadata"] = metadata
        response["metadata-location"] = f"{id_root}/{current.split('/', 1)[1]}"
        rest.catalog.tables[((namespace,), table_name)] = response

        con = connect(extension)
        con.execute(
            "CREATE SECRET fake_onelake (TYPE azure, CONNECTION_STRING "
            f"{literal(f'DefaultEndpointsProtocol=http;AccountName=onelake;AccountKey=a2V5;BlobEndpoint={endpoint};DfsEndpoint={endpoint}')})"
        )
        con.execute(
            f"ATTACH '' AS lake (TYPE iceberg, URI {literal(rest.uri)}, AUTHORIZATION_TYPE 'none', "
            "ACCESS_DELEGATION_MODE 'none')"
        )
        qualified = f"lake.{namespace}.{table_name}"

        def scan():
            return con.execute(f"SELECT count(*), sum(hash(t)::HUGEINT) FROM {qualified} AS t").fetchone()

        def cleanup(dry_run):
            return con.execute(
                "SELECT error_code, orphan_file_locations, deleted_file_count, failed_file_locations "
                f"FROM iceberg_remove_orphan_files({literal(qualified)}, dry_run => {str(dry_run).lower()})"
            ).fetchone()

        before = scan()
        check(before[0] > 0, f"the copied table reads {before[0]} rows through the fake OneLake")

        # The two spellings must reach the same metadata file
        store.tampered = current
        try:
            cleanup(False)
            check(False, "a metadata file that differs under the two spellings stops the cleanup")
        except duckdb.Error as error:
            check("do not reach the same metadata file" in str(error), f"refused: {str(error)[:160]}")
        check(store.deleted == [], "nothing was deleted")
        store.tampered = None

        expected = sorted(f"{name_root}/{p.split('/', 1)[1]}" for p in planted_orphans)
        code, preview, deleted, failed = cleanup(True)
        print("preview:", *preview, sep="\n  ")
        check(code == "SUCCESS" and sorted(preview) == expected, "the preview lists exactly the planted orphans")
        check(store.deleted == [], "the preview deletes nothing")

        code, removed, deleted, failed = cleanup(False)
        check(code == "SUCCESS" and not failed, f"the cleanup succeeds ({code}, failed {failed})")
        check(sorted(removed) == expected, "it reports exactly the planted orphans as deleted")
        check(
            sorted(store.deleted) == sorted(planted_orphans),
            f"the server received exactly those DELETEs: {store.deleted}",
        )
        check(original <= set(store.files), "every file of the real table is still there")
        check(all(p in store.files for p in planted_kept), "fresh, _delta_log, _tmp and .crc files are still there")
        check(scan() == before, "the table reads the same rows after the cleanup")
    store.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
