#!/usr/local/bin/python3
"""Scripted loopback Messages server for the real Claude CLI image fixture."""

import json
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MODEL = "claude-sonnet-4-6"
TOOL = "mcp__relf_snapshot__read"
TASKS = {"inspect offline snapshot", "wait for offline cancellation"}
FINAL_TEXT = "offline Claude snapshot verified"
_MODEL_REACHED = "RELF_OFFLINE_CLAUDE_REQUEST"


def response(request):
    assert request["model"] == MODEL, "model"
    tools = request.get("tools", [])
    assert [tool["name"] for tool in tools] == [TOOL], "tool-inventory"
    results = [
        block
        for message in request["messages"]
        if isinstance(message["content"], list)
        for block in message["content"]
        if block.get("type") == "tool_result"
    ]
    if not results:
        return "tool_use", {
            "type": "tool_use",
            "id": "toolu_relf_allowed",
            "name": TOOL,
            "input": {"path": "notes.txt"},
        }
    allowed = results[0]
    assert allowed["tool_use_id"] == "toolu_relf_allowed" and not allowed.get("is_error"), (
        "allowed-identity"
    )
    assert "visible fixture" in json.dumps(allowed["content"]), "allowed-result"
    if len(results) == 1:
        return "tool_use", {
            "type": "tool_use",
            "id": "toolu_relf_denied",
            "name": TOOL,
            "input": {"path": "../private.txt"},
        }
    assert len(results) == 2, "tool-result-count"
    denied = results[1]
    assert denied["tool_use_id"] == "toolu_relf_denied", "denied-identity"
    # The pinned CLI forwards the MCP denial text without its isError flag.
    # The Worker also has to report one denial before RELF accepts the result.
    assert "Snapshot file denied" in json.dumps(denied["content"]), "denied-result"
    return "end_turn", {"type": "text", "text": FINAL_TEXT}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send_json(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        try:
            length = int(self.headers.get("Content-Length", "0"))
            assert 0 < length <= 1048576, "request-length"
            request = json.loads(self.rfile.read(length))
            if path == "/v1/messages/count_tokens":
                self.send_json(200, {"input_tokens": 1})
                return
            assert path == "/v1/messages" and request.get("stream") is True, "stream"
            verdict, block = response(request)
        except (AssertionError, KeyError, TypeError, ValueError) as exc:
            reason = str(exc) if type(exc) is AssertionError else type(exc).__name__
            print("RELF_OFFLINE_CLAUDE_CONTRACT_MISMATCH", reason, file=sys.stderr, flush=True)
            self.send_json(
                400,
                {
                    "type": "error",
                    "error": {
                        "type": "invalid_request_error",
                        "message": "Offline Messages contract differs",
                    },
                },
            )
            return
        print(_MODEL_REACHED, file=sys.stderr, flush=True)
        if self.server.task == "wait for offline cancellation":
            self.server.settled.wait(180)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        message = {
            "id": "msg_relf_offline",
            "type": "message",
            "role": "assistant",
            "model": MODEL,
            "content": [],
            "stop_reason": None,
            "stop_sequence": None,
            "usage": {"input_tokens": 5, "output_tokens": 1},
        }
        if block["type"] == "tool_use":
            start = {**block, "input": {}}
            delta = {"type": "input_json_delta", "partial_json": json.dumps(block["input"])}
        else:
            start = {"type": "text", "text": ""}
            delta = {"type": "text_delta", "text": block["text"]}
        events = (
            ("message_start", {"message": message}),
            ("content_block_start", {"index": 0, "content_block": start}),
            ("content_block_delta", {"index": 0, "delta": delta}),
            ("content_block_stop", {"index": 0}),
            (
                "message_delta",
                {
                    "delta": {"stop_reason": verdict, "stop_sequence": None},
                    "usage": {"output_tokens": 5},
                },
            ),
            ("message_stop", {}),
        )
        for name, payload in events:
            data = json.dumps({"type": name, **payload}, separators=(",", ":"))
            self.wfile.write(f"event: {name}\ndata: {data}\n\n".encode())
            self.wfile.flush()


def main():
    python = "/usr/local/bin/python3"
    arguments = sys.argv[1:]
    if arguments[:3] != ["-I", "-m", "relf_agent.claude_readonly_worker"]:
        os.execv(python, [python, *arguments])
    task = json.loads(arguments[3])["task"]
    if task not in TASKS:
        return 1
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.task = task
        server.settled = threading.Event()
        coordinator = threading.Thread(target=server.serve_forever, daemon=True)
        coordinator.start()
        environment = {
            "PATH": "/usr/local/bin:/usr/bin:/bin",
            "HOME": "/tmp",
            "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{server.server_port}",
            "ANTHROPIC_API_KEY": "relf-offline-fixture",
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
            "ENABLE_TOOL_SEARCH": "false",
        }
        try:
            return subprocess.run([python, *arguments], env=environment, check=False).returncode
        finally:
            server.settled.set()
            server.shutdown()
            coordinator.join()


if __name__ == "__main__":
    sys.exit(main())
