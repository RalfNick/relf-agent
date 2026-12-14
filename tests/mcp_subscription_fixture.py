"""Real modern MCP subscription peers with observable shutdown."""

import json
import os
import sys
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

KEY = "io.modelcontextprotocol/subscriptionId"
URI = "memo://fixture/order"
VERSION = "2026-07-28"


def notify(method, identifier, **params):
    return {"jsonrpc": "2.0", "method": method, "params": {"_meta": {KEY: identifier}, **params}}


def reply(identifier, **fields):
    return {"jsonrpc": "2.0", "id": identifier, "result": {"resultType": "complete", **fields}}


def stream_messages(request, mode):
    identifier, filters = request["id"], request["params"]["notifications"]
    if mode == "silent":
        return
    if mode == "partial":
        filters = {key: value for key, value in filters.items() if key == "toolsListChanged"}
    if mode == "empty":
        filters = {}
    if mode == "extra":
        filters = {**filters, "promptsListChanged": True}
    ack = notify("notifications/subscriptions/acknowledged", identifier, notifications=filters)
    if mode == "before-ack":
        yield notify("notifications/tools/list_changed", identifier)
    yield ack
    if mode == "repeat-ack":
        yield ack
    if "toolsListChanged" in filters:
        yield notify("notifications/tools/list_changed", identifier + int(mode == "wrong-id"))
    if "promptsListChanged" in filters:
        yield notify("notifications/prompts/list_changed", identifier)
    if "resourcesListChanged" in filters:
        yield notify("notifications/resources/list_changed", identifier)
    for uri in filters.get("resourceSubscriptions", []):
        yield notify(
            "notifications/resources/updated",
            identifier,
            uri="memo:unrequested" if mode == "wrong-uri" else uri,
        )
    if mode not in {"hold", "abrupt", "flood"}:
        yield reply(identifier, _meta={KEY: identifier})
    if mode == "flood":
        for _ in range(256):
            yield notify("notifications/tools/list_changed", identifier)


def ordinary(request, root):
    method = request["method"]
    if method == "server/discover":
        return reply(
            request["id"],
            supportedVersions=[VERSION],
            capabilities={"tools": {}},
            ttlMs=0,
            cacheScope="private",
        )
    if method == "tools/list":
        return reply(
            request["id"],
            tools=[
                {
                    "name": "read",
                    "description": "New description"
                    if (root / "changed").exists()
                    else "Initial description",
                    "inputSchema": {"type": "object"},
                }
            ],
        )
    assert method == "tools/call"
    (root / "called").touch()
    return reply(request["id"], content=[{"type": "text", "text": "read"}])


def validated(message):
    meta = message["params"]["_meta"]
    assert meta["io.modelcontextprotocol/protocolVersion"] == VERSION
    assert meta["io.modelcontextprotocol/clientCapabilities"] == {}


@contextmanager
def http_peer(root, mode):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            validated(request)
            assert self.headers["Mcp-Method"] == request["method"]
            assert self.headers["MCP-Protocol-Version"] == VERSION
            assert "MCP-Session-Id" not in self.headers
            if request["method"] != "subscriptions/listen":
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(ordinary(request, root)).encode())
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            try:
                for message in stream_messages(request, mode):
                    data = ("data: " + json.dumps(message) + "\r\n\r\n").encode()
                    self.wfile.write(data[:5])
                    self.wfile.write(data[5:])
                    self.wfile.flush()
                if mode in {"hold", "flood", "silent"}:
                    self.connection.settimeout(4)
                    if self.connection.recv(1) == b"":
                        (root / "disconnected").touch()
            except (BrokenPipeError, ConnectionResetError):
                (root / "disconnected").touch()

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        task = threading.Thread(target=server.serve_forever)
        task.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/mcp"
        finally:
            server.shutdown()
            task.join()


def stdio(root, mode):
    with (root / "pids").open("a") as log:
        log.write(str(os.getpid()) + "\n")
    listening = None
    for raw in sys.stdin:
        request = json.loads(raw)
        if request["method"] == "notifications/cancelled":
            assert request["params"]["requestId"] == listening
            (root / "cancelled").write_text(str(listening))
            continue
        validated(request)
        if request["method"] == "subscriptions/listen":
            listening = request["id"]
            (root / "listen-id").write_text(str(listening))
            for message in stream_messages(request, mode):
                print(json.dumps(message), flush=True)
            if mode == "abrupt":
                return
        else:
            print(json.dumps(ordinary(request, root)), flush=True)


if __name__ == "__main__":
    stdio(Path(sys.argv[1]), sys.argv[2])
