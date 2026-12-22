"""A door before Siglake's reader for the tests: it puts the present test's workspace into the SQL that comes through.

A server is told one workspace when it starts, and the tests want an empty one each time; Siglake deletes no rows.
So the server is told a name that stands for whichever workspace is the present one. Each question is written down
with its time and what the reader said of it, which is how the SQL of a test is found again.
"""

import http.client
import json
import pathlib
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

STANDS_FOR = "mirrorpresent"


class Door:
    def __init__(self, reader: str, log: pathlib.Path) -> None:
        self.reader = urllib.parse.urlparse(reader)
        self.workspace = "none"
        self.test = ""
        log.parent.mkdir(parents=True, exist_ok=True)
        self.log = log.open("a", encoding="utf-8")
        self.lock = threading.Lock()
        door = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def pass_on(self) -> None:
                body = self.rfile.read(int(self.headers.get("content-length") or 0)).replace(STANDS_FOR.encode(), door.workspace.encode())
                began = time.monotonic()
                reader = http.client.HTTPConnection(door.reader.hostname, door.reader.port, timeout=330)
                kept = {k: v for k, v in self.headers.items() if k.lower() in ("content-type", "accept", "authorization")}
                reader.request(self.command, self.path, body, kept)
                reply = reader.getresponse()
                said = reply.read()
                reader.close()
                door.note(self.path, body, reply.status, said, time.monotonic() - began)
                self.send_response(reply.status)
                for name, value in reply.getheaders():
                    if name.lower() not in ("transfer-encoding", "content-length", "connection", "date"):
                        self.send_header(name, value)
                self.send_header("content-length", str(len(said)))
                self.end_headers()
                self.wfile.write(said)

            do_GET = do_POST = pass_on

            def log_message(self, *_) -> None:
                pass

        self.server = ThreadingHTTPServer(("0.0.0.0", 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def note(self, path: str, body: bytes, status: int, said: bytes, took: float) -> None:
        try:
            sql = json.loads(body)["query"] if body else ""
        except (ValueError, KeyError):
            sql = body.decode(errors="replace")
        line = {"test": self.test, "path": path, "sql": sql, "status": status, "bytes": len(said), "ms": round(took * 1000, 1)}
        if status != 200:
            line["said"] = said.decode(errors="replace")[:2000]
        with self.lock:
            self.log.write(json.dumps(line) + "\n")
            self.log.flush()

    def ask(self, sql: str) -> list[dict]:
        reader = http.client.HTTPConnection(self.reader.hostname, self.reader.port, timeout=60)
        reader.request("POST", "/api/v1/sql", json.dumps({"query": sql}), {"content-type": "application/json"})
        reply = json.loads(reader.getresponse().read())
        reader.close()
        return reply["rows"]
