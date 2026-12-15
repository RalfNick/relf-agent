"""Owned real loopback writer with an independent durable effect ledger."""

import json
import socket
import sqlite3
import threading
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


@contextmanager
def write_endpoint(
    root, *, lost_path="/lost", success_status=200, effect_header=None, delete_resource=None
):
    calls, started, release, ended = [], threading.Event(), threading.Event(), threading.Event()
    database = root / "business.sqlite"
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("CREATE TABLE effects (effect_key TEXT PRIMARY KEY, result TEXT NOT NULL)")
        if delete_resource is not None:
            db.execute("CREATE TABLE resources (path TEXT PRIMARY KEY)")
            db.execute("INSERT INTO resources VALUES (?)", (delete_resource,))

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def write(self):
            try:
                raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                deleting = self.command == "DELETE"
                values = {} if deleting else json.loads(raw)
                calls.append(
                    {
                        "method": self.command,
                        "path": self.path,
                        "headers": dict(self.headers),
                        "body": raw,
                    }
                )
                if effect_header:
                    key = self.headers[effect_header]
                else:
                    key = self.path if deleting else values["effect_key"]
                if effect_header and key.startswith('"'):
                    key = json.loads(key)
                with closing(sqlite3.connect(database)) as db, db:
                    db.execute("BEGIN IMMEDIATE")
                    found = db.execute(
                        "SELECT result FROM effects WHERE effect_key=?", (key,)
                    ).fetchone()
                    if found:
                        result = json.loads(found[0])
                    else:
                        if deleting:
                            resource = self.path.partition("?")[0]
                            deleted = db.execute("DELETE FROM resources WHERE path=?", (resource,))
                            assert deleted.rowcount == 1
                            result = None if success_status == 204 else {"deleted": resource}
                        else:
                            result = {"value": values["value"], "effect_key": key}
                        db.execute(
                            "INSERT INTO effects VALUES (?,?)",
                            (key, json.dumps(result)),
                        )
                started.set()
                if self.path == "/hang":
                    assert release.wait(5), "Owned HTTP fixture release exceeded original barrier"
                if self.path == lost_path and len(calls) == 1:
                    self.connection.shutdown(socket.SHUT_RDWR)
                    self.connection.close()
                    return
                status = 204 if self.path == "/empty" else success_status
                content = b"" if status == 204 else json.dumps(result).encode()
                self.send_response(status)
                if status != 204 or not deleting:
                    self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                try:
                    self.wfile.write(content)
                except (BrokenPipeError, ConnectionResetError):
                    pass
            finally:
                ended.set()

        do_POST = write
        do_PUT = write
        do_PATCH = write
        do_DELETE = write

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", calls, started, release, ended
    finally:
        release.set()
        server.shutdown()
        server.server_close()
        thread.join()


def effects(root):
    with closing(sqlite3.connect(root / "business.sqlite")) as db:
        return [
            (key, json.loads(value))
            for key, value in db.execute(
                "SELECT effect_key,result FROM effects ORDER BY effect_key"
            )
        ]
