"""Offline protocol peer for a single real POSIX stdio process."""

import json
import os
import sqlite3
import sys
import time
import uuid
from contextlib import closing
from pathlib import Path

VERSION = "2026-07-28"
mode, directory = sys.argv[1:]
root = Path(directory)
root.mkdir(exist_ok=True)
(root / "pid").write_text(str(os.getpid()))
cursor = uuid.uuid4().hex
discovered = False
pending = None


def send(message):
    print(json.dumps(message), flush=True)


for line in sys.stdin:
    message = json.loads(line)
    with (root / "wire.jsonl").open("a") as log:
        log.write(json.dumps(message) + "\n")
    method, rpc_id = message.get("method"), message.get("id")
    params = message.get("params", {})
    if method == "notifications/cancelled":
        assert pending is not None and params["requestId"] == pending
        (root / "cancelled").write_text(str(pending))
        continue
    assert params["_meta"]["io.modelcontextprotocol/protocolVersion"] == VERSION
    assert params["_meta"]["io.modelcontextprotocol/clientCapabilities"] == {}
    result = {"resultType": "complete"}
    if method == "server/discover":
        discovered = True
        result.update(
            supportedVersions=["2025-11-25" if mode == "unsupported" else VERSION],
            capabilities={}
            if mode == "unadvertised"
            else {"tools": {}, "resources": {}, "prompts": {}},
            ttlMs=0,
            cacheScope="private",
        )
    elif method == "tools/list":
        assert discovered
        props = {"value": {"type": "integer"}}
        if mode.startswith("write"):
            props["effect_key"] = {"type": "string"}
        tool = {
            "name": "write" if mode.startswith("write") else "read",
            "description": "Different declaration" if mode == "drift" else "Fixture",
            "inputSchema": {"type": "object", "properties": props, "required": list(props)},
        }
        if mode == "external-schema":
            tool["inputSchema"]["$ref"] = "https://fixture.invalid/schema"
        if mode == "pagination":
            if params.get("cursor") is None:
                result["nextCursor"] = cursor
            else:
                assert params["cursor"] == cursor
                tool["name"] = "other"
        result["tools"] = [tool]
    elif method == "tools/call":
        assert discovered
        (root / "started").write_text(str(rpc_id))
        (root / "called").touch()
        args = params["arguments"]
        if mode == "wait":
            pending = rpc_id
            continue
        if mode == "standalone":
            send({"jsonrpc": "2.0", "id": "unsolicited", "method": "ping"})
        if mode.startswith("write"):
            with closing(sqlite3.connect(root / "business.sqlite")) as db, db:
                db.execute(
                    "CREATE TABLE IF NOT EXISTS effects (key TEXT PRIMARY KEY, value INTEGER)"
                )
                inserted = db.execute(
                    "INSERT OR IGNORE INTO effects VALUES (?, ?)",
                    (args["effect_key"], args["value"]),
                ).rowcount
            if mode == "write-lost" and inserted:
                break
        value = {"value": args["value"]}
        if mode == "environment":
            value.update(
                explicit=os.getenv("SERVER_VALUE") == "fixture-only",
                leaked="RELF_MCP_UNUSED" in os.environ,
            )
        if token := params["_meta"].get("progressToken"):
            send(
                {
                    "jsonrpc": "2.0",
                    "method": "notifications/progress",
                    "params": {"progressToken": token, "progress": 1, "total": 2},
                }
            )
            deadline = time.monotonic() + 3
            while not (root / "progress-seen").exists():
                assert time.monotonic() < deadline
                time.sleep(0.01)
        result.update(content=[{"type": "text", "text": "receipt"}], structuredContent=value)
        if mode == "input-required":
            result.update(resultType="input_required", requestState="fixture-unadopted")
    elif method == "resources/read":
        assert discovered
        result["contents"] = [{"uri": params["uri"], "text": "fixture-resource"}]
    elif method == "prompts/get":
        assert discovered
        result["messages"] = [
            {"role": "user", "content": {"type": "text", "text": "fixture-prompt"}}
        ]
    else:
        raise AssertionError(method)
    reply = {"jsonrpc": "2.0", "id": rpc_id, "result": result}
    if mode == "duplicate" and method == "tools/call":
        print(json.dumps(reply)[:-1] + ',"id":' + str(rpc_id) + "}", flush=True)
    else:
        send(reply)
