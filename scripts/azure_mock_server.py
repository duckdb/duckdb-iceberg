#!/usr/bin/env python3
"""
Mock Azure token endpoint plus mock REST catalog, for OAuth2 with a duckdb-azure token secret.

One port serves both sides:

- A managed identity (IMDS) token endpoint under /metadata/. Point the Azure SDK at it with
  AZURE_POD_IDENTITY_AUTHORITY_HOST=http://127.0.0.1:<port>, then a
  'CREATE SECRET (TYPE azure, PROVIDER credential_chain, CHAIN 'managed_identity', EXPORT_TOKEN true)'
  fetches its token here. Each issued token is new: azure-mock-token-1, azure-mock-token-2, ...
- A minimal Iceberg REST catalog that records the bearer token of every request.

Test controls (never authenticated, never recorded):

- /reset                   forget all state
- /state                   {"token_requests", "token_failures", "catalog_requests", "unauthorized", "last_bearer"}
                           token_requests counts the tokens issued, token_failures the token requests answered
                           with an error
- /reject_next?n=          answer the next n catalog requests with 401
- /token_lifetime?seconds= tokens issued from now on expire after this many seconds (default 3600)
- /fail_token_next?n=      answer the next n token requests with 400, which the Azure SDK does not retry
                           (n=0 stops failing)

Usage:
    python3 azure_mock_server.py [port]
    Default port: 19131
"""

import json
import sys
import threading
import time
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.parse import parse_qs, urlsplit

TOKEN_LIFETIME_SECONDS = 3600

_lock = threading.Lock()
_state = {}


def _reset():
    with _lock:
        _state.clear()
        _state.update(
            token_requests=0,
            token_failures=0,
            catalog_requests=0,
            unauthorized=0,
            last_bearer=None,
            reject_next=0,
            token_lifetime=TOKEN_LIFETIME_SECONDS,
            fail_token_next=0,
        )


_reset()

_CONTROL_PATHS = ("/reset", "/state", "/reject_next", "/token_lifetime", "/fail_token_next")


class MockHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlsplit(self.path)
        path = url.path
        if path == "/reset":
            _reset()
            self._respond(200, {"ok": True})
        elif path == "/state":
            with _lock:
                body = {
                    k: _state[k]
                    for k in ("token_requests", "token_failures", "catalog_requests", "unauthorized", "last_bearer")
                }
            self._respond(200, body)
        elif path == "/reject_next":
            n = int(parse_qs(url.query).get("n", ["1"])[0])
            with _lock:
                _state["reject_next"] = n
            self._respond(200, {"ok": True})
        elif path == "/token_lifetime":
            seconds = int(parse_qs(url.query).get("seconds", [str(TOKEN_LIFETIME_SECONDS)])[0])
            with _lock:
                _state["token_lifetime"] = seconds
            self._respond(200, {"ok": True})
        elif path == "/fail_token_next":
            n = int(parse_qs(url.query).get("n", ["1"])[0])
            with _lock:
                _state["fail_token_next"] = n
            self._respond(200, {"ok": True})
        elif path.startswith("/metadata/"):
            self._token()
        else:
            self._catalog(path)

    def do_HEAD(self):
        path = urlsplit(self.path).path
        if path in _CONTROL_PATHS:
            # read_json may probe a control path first; only the GET acts on it
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            return
        self._catalog(path, head=True)

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        if length:
            self.rfile.read(length)
        self._catalog(urlsplit(self.path).path)

    def _token(self):
        with _lock:
            fail = _state["fail_token_next"] > 0
            if fail:
                _state["fail_token_next"] -= 1
                _state["token_failures"] += 1
            else:
                _state["token_requests"] += 1
                token = f"azure-mock-token-{_state['token_requests']}"
                lifetime = _state["token_lifetime"]
        if fail:
            # What IMDS answers for an unknown identity; not a status the Azure SDK retries
            self._respond(400, {"error": "invalid_request", "error_description": "Identity not found"})
            return
        self._respond(
            200,
            {
                "access_token": token,
                "expires_in": str(lifetime),
                "expires_on": str(int(time.time()) + lifetime),
                "token_type": "Bearer",
                "resource": "https://storage.azure.com",
            },
        )

    def _catalog(self, path, head=False):
        auth = self.headers.get("Authorization", "")
        bearer = auth[len("Bearer ") :] if auth.startswith("Bearer ") else None
        with _lock:
            _state["catalog_requests"] += 1
            _state["last_bearer"] = bearer
            reject = _state["reject_next"] > 0
            if reject:
                _state["reject_next"] -= 1
                _state["unauthorized"] += 1
        if bearer is None or reject:
            self._respond(
                401,
                {"error": {"message": "Unauthorized", "type": "NotAuthorizedException", "code": 401}},
                head=head,
            )
            return
        if path.endswith("/v1/config"):
            self._respond(200, {"defaults": {}, "overrides": {}}, head=head)
        elif path.endswith("/namespaces"):
            self._respond(200, {"namespaces": [["default"]]}, head=head)
        elif path.endswith("/namespaces/default"):
            self._respond(200, {"namespace": ["default"], "properties": {}}, head=head)
        elif path.endswith("/tables"):
            self._respond(200, {"identifiers": []}, head=head)
        else:
            self._respond(200, {}, head=head)

    def _respond(self, code, body, head=False):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if not head:
            self.wfile.write(data)

    def log_message(self, format, *args):
        pass


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 19131
    server = HTTPServer(("127.0.0.1", port), MockHandler)
    print(f"Mock Azure token endpoint and REST catalog listening on http://127.0.0.1:{port}")
    sys.stdout.flush()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    server.server_close()


if __name__ == "__main__":
    main()
