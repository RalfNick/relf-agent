"""Loopback and child-process MCP peers implementing form continuation."""

import json
import os
import sqlite3
import sys
import threading
import time
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

VERSION = "2026-07-28"
STATE = "fixture-state:保留\n\t"
URI = "memo://fixture/order"


def response(request, root, mode):
    method, params = request["method"], request["params"]
    meta = params["_meta"]
    assert meta["io.modelcontextprotocol/protocolVersion"] == VERSION
    result = {"resultType": "complete"}
    if method == "server/discover":
        result.update(
            supportedVersions=[VERSION],
            capabilities={"tools": {}, "prompts": {}, "resources": {}},
            ttlMs=0,
            cacheScope="private",
        )
    elif method == "tools/list":
        props = {"value": {"type": "integer"}}
        if mode.startswith("write"):
            props["effect_key"] = {"type": "string"}
        result["tools"] = [
            {
                "name": "apply",
                "description": "Drifted" if (root / "drift").exists() else "Apply fixture",
                "inputSchema": {"type": "object", "properties": props, "required": list(props)},
            }
        ]
    else:
        assert method in {"tools/call", "resources/read", "prompts/get"}
        answers = params.get("inputResponses")
        with (root / "operations.jsonl").open("a") as logged:
            logged.write(
                json.dumps(
                    {"id": request["id"], "method": method, "params": params, "pid": os.getpid()}
                )
                + "\n"
            )
        if answers is not None:
            assert params["requestState"] in {STATE + "0", STATE + "1"}
            expected = "region" if params["requestState"] == STATE + "0" else "zone"
            expected_action = (
                "decline" if mode == "decline" else "cancel" if mode == "cancel-form" else "accept"
            )
            value = ["west"] if mode == "multiselect" else "west"
            assert answers == {
                expected: {
                    "action": expected_action,
                    **({"content": {expected: value}} if expected_action == "accept" else {}),
                }
            }, answers
        if (
            answers is None
            or (mode in {"twice", "write-twice"} and params.get("requestState") == STATE + "0")
            or mode == "loop"
        ):
            field = "region" if answers is None else "zone"
            props = {field: {"type": "string", "enum": ["west", "east"]}}
            result = {
                "resultType": "input_required",
                "requestState": STATE + ("0" if answers is None else "1"),
                "inputRequests": {
                    field: {
                        "method": "elicitation/create",
                        "params": {
                            "message": "Select a location",
                            "requestedSchema": {
                                "type": "object",
                                "properties": props,
                                "required": [field],
                            },
                        },
                    }
                },
            }
            if mode == "unknown-field":
                props["credential"] = {"type": "string"}
            if mode == "multiselect":
                props[field] = {
                    "type": "array",
                    "minItems": 1,
                    "items": {"anyOf": [{"const": "west", "title": "West"}]},
                }
            if mode == "date":
                props[field] = {"type": "string", "format": "date"}
            if mode == "unsupported-array":
                props[field] = {"type": "array", "items": {"type": "string"}}
            if mode == "unsupported-pattern":
                props[field]["pattern"] = "^a+$"
            if mode == "unsafe-schema":
                result["inputRequests"][field]["params"]["requestedSchema"]["$ref"] = (
                    "https://fixture.invalid/private"
                )
            if mode == "mixed":
                result["inputRequests"]["other"] = {
                    "method": "sampling/createMessage",
                    "params": {},
                }
            if mode == "url":
                result["inputRequests"][field]["params"]["mode"] = "url"
            if mode == "state-only":
                result.pop("inputRequests")
            if mode == "missing-state":
                result.pop("requestState")
        elif method == "tools/call":
            args = params["arguments"]
            if mode.startswith("write"):
                with closing(sqlite3.connect(root / "business.sqlite")) as db, db:
                    db.execute(
                        "CREATE TABLE IF NOT EXISTS effects (key TEXT PRIMARY KEY, value INTEGER)"
                    )
                    db.execute(
                        "INSERT OR IGNORE INTO effects VALUES (?,?)",
                        (args["effect_key"], args["value"]),
                    )
            result.update(
                content=[{"type": "text", "text": "applied"}],
                structuredContent={"value": args["value"]},
            )
        elif method == "resources/read":
            assert params["uri"] == URI
            result["contents"] = [{"uri": URI, "text": "receipt"}]
        else:
            assert params["name"] == "review"
            result["messages"] = [{"role": "user", "content": {"type": "text", "text": "receipt"}}]
    return {"jsonrpc": "2.0", "id": request["id"], "result": result}


@contextmanager
def peer(root, mode):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert self.headers["Mcp-Method"] == request["method"]
            assert self.headers["MCP-Protocol-Version"] == VERSION
            result = json.dumps(response(request, root, mode)).encode()
            if mode.endswith("continuation-lost") and "inputResponses" in request["params"]:
                self.close_connection = True
                return
            if mode == "write-continuation-blocked" and "inputResponses" in request["params"]:
                (root / "effect-committed").touch()
                deadline = time.monotonic() + 12
                while not (root / "release-effect").exists() and time.monotonic() < deadline:
                    time.sleep(0.02)
                self.close_connection = True
                return
            self.send_response(200)
            if mode in {"twice", "write-twice"}:
                self.send_header("Content-Type", "text/event-stream")
                result = b"data: " + result + b"\n\n"
            else:
                self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(result)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/mcp"
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    root, mode = Path(sys.argv[1]), sys.argv[2]
    child = os.getpid()
    for line in sys.stdin:
        request = json.loads(line)
        if request["method"] == "notifications/cancelled":
            continue
        assert os.getpid() == child
        print(json.dumps(response(request, root, mode)), flush=True)
