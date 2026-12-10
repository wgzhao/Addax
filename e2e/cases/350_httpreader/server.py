#!/usr/bin/env python3
"""Minimal local HTTP test server for httpreader E2E tests."""

import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

ITEMS = [
    {"id": 1, "info": {"name": "alpha-中文"}, "note": "first"},
    {"id": 2, "info": {"name": "a,b"}, "note": None},
    {"id": 3, "info": {"name": ""}, "note": 'quote"here'},
    {"id": 4, "info": {"name": "fourth"}, "note": "  spaced  "},
    {"id": 5, "info": {"name": "last"}, "note": "tail"},
]


class Handler(BaseHTTPRequestHandler):
    def _send_json(self, code: int, payload: object) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path != "/items":
            self._send_json(404, {"error": "not found"})
            return

        if self.headers.get("X-Test-Client") != "addax-e2e":
            self._send_json(400, {"error": "missing X-Test-Client header"})
            return

        qs = parse_qs(parsed.query)
        if qs.get("env", [""])[0] != "test":
            self._send_json(400, {"error": "missing env=test"})
            return

        page_index = int(qs.get("pageIndex", ["1"])[0])
        page_size = int(qs.get("pageSize", ["2"])[0])
        start = (page_index - 1) * page_size
        chunk = ITEMS[start : start + page_size] if start >= 0 else []
        self._send_json(200, {"data": {"items": chunk}})

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        if length > 0:
            self.rfile.read(length)

        parsed = urlparse(self.path)
        if parsed.path == "/auth":
            self._send_json(200, {"auth": {"token": "secret-token-42"}})
            return

        if parsed.path == "/protected":
            if self.headers.get("Authorization") != "Bearer secret-token-42":
                self._send_json(401, {"error": "unauthorized"})
                return
            self._send_json(
                200,
                {
                    "rows": [
                        {"id": 10, "label": "ok-中文"},
                        {"id": 20, "label": "second"},
                    ]
                },
            )
            return

        self._send_json(404, {"error": "not found"})

    def log_message(self, format: str, *args: object) -> None:
        sys.stderr.write("%s - %s\n" % (self.address_string(), format % args))


def main() -> int:
    port_file, pid_file = sys.argv[1], sys.argv[2]
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    with open(pid_file, "w", encoding="utf-8") as fh:
        fh.write(str(os.getpid()))
    with open(port_file, "w", encoding="utf-8") as fh:
        fh.write(str(server.server_address[1]))
    try:
        server.serve_forever()
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
