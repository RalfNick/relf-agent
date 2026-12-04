"""Owned actual HTTP MCP peer; no external credentials or service."""

import base64
import json
import socket
import sqlite3
import ssl
import subprocess
import threading
import time
import uuid
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs

import httpx

from relf_agent import ToolDescriptor


def descriptor(write=False):
    properties = {"value": {"type": "integer"}}
    if write:
        properties["effect_key"] = {"type": "string"}
    return ToolDescriptor(
        "write" if write else "read",
        "MCP fixture",
        {
            "type": "object",
            "properties": properties,
            "required": list(properties),
            "additionalProperties": False,
        },
        {"type": "object"},
    )


def remote_tool(write=False):
    d = descriptor(write)
    return {
        "name": d.name,
        "description": d.description,
        "inputSchema": d.input_schema,
        "outputSchema": d.output_schema,
    }


def _header_catalog(tool):
    tool["inputSchema"]["properties"]["value"]["x-mcp-header"] = "Total"
    tool["inputSchema"]["properties"]["routing"] = {
        "type": "object",
        "properties": {
            "region": {"type": ["string", "null"], "x-mcp-header": "Region"},
            "simulate": {"type": "boolean", "x-mcp-header": "Simulate"},
            "absent": {"type": "string", "x-mcp-header": "Absent"},
        },
    }
    duplicate = remote_tool()
    duplicate["name"] = "duplicate"
    properties = duplicate["inputSchema"]["properties"]
    properties["value"]["x-mcp-header"] = "Region"
    properties["other"] = {"type": "string", "x-mcp-header": "region"}
    misplaced = remote_tool()
    misplaced["name"] = "misplaced"
    misplaced["inputSchema"]["properties"]["array"] = {
        "type": "array",
        "items": {"type": "string", "x-mcp-header": "Array"},
    }
    return [tool, duplicate, misplaced]


OAUTH_ENV = "RELF_TEST_LOOPBACK_MCP_SECRET"
OAUTH_SECRET = "fixture-oauth-s3cret"
OAUTH_TOKEN = "fixture-oauth-access"


def trust_loopback_tls(root, monkeypatch):
    key, certificate = root / "loopback.key", root / "loopback.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=127.0.0.1",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
            "-keyout",
            str(key),
            "-out",
            str(certificate),
            "-days",
            "1",
        ],
        check=True,
        capture_output=True,
        timeout=10,
    )
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(certificate, key)
    verify = ssl.create_default_context(cafile=str(certificate))
    original = httpx.Client

    def client(*args, **options):
        return original(*args, **options, verify=verify)

    monkeypatch.setattr(httpx, "Client", client)
    monkeypatch.setenv(OAUTH_ENV, OAUTH_SECRET)
    return tls


def oauth_declaration(resource):
    return {
        "token_url": resource.removesuffix("/mcp") + "/token",
        "client_id": "fixture-mcp-client",
        "client_secret_env": OAUTH_ENV,
        "scope": "tools.write",
    }


@contextmanager
def peer(mode="json", *, root=None, write=False, oauth_tls=None):
    modern = mode.startswith("modern-")
    mode = mode.removeprefix("modern-")
    calls, sessions, continued = [], {}, {}
    ready_at, session_counts, discoveries = {}, {}, {}
    protocol = mode if mode in {"2025-06-18", "2025-03-26"} else "2025-11-25"
    lock = threading.Lock()
    started, release = threading.Event(), threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def respond(self, status, data=b"", *, content="application/json", session=None):
            self.send_response(status)
            self.send_header("Content-Type", content)
            self.send_header("Content-Length", str(len(data)))
            if session is not None:
                self.send_header("MCP-Session-Id", session)
            if mode == "compressed":
                self.send_header("Content-Encoding", "gzip")
            self.end_headers()
            try:
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def _authorized(self):
            if oauth_tls is None or self.headers.get("Authorization") == f"Bearer {OAUTH_TOKEN}":
                return True
            self.respond(401, b"private-authentication-failed")
            return False

        def do_DELETE(self):
            if not self._authorized():
                return
            with lock:
                calls.append({"verb": "DELETE", "headers": dict(self.headers), "message": None})
                sessions.pop(self.headers.get("MCP-Session-Id"), None)
            self.respond(405 if mode == "delete-405" else 204)

        def do_GET(self):
            if not self._authorized():
                return
            with lock:
                calls.append({"verb": "GET", "headers": dict(self.headers), "message": None})
                session = self.headers.get("MCP-Session-Id")
                raw = continued.get(session)
            if raw is None or self.headers.get("Last-Event-ID") != "resume-43":
                self.respond(400)
                return
            assert self.headers.get("MCP-Protocol-Version") == protocol
            assert self.headers.get("Accept") == "text/event-stream"
            if mode == "resume-retry" and time.monotonic() < ready_at[session]:
                self.respond(409)
                return
            if mode == "resume-unavailable":
                self.respond(404, b"private-response-body")
                return
            if mode == "resume-json":
                self.respond(200, raw)
                return
            if mode == "resume-incorrect-rpc":
                response = json.loads(raw)
                response["id"] += 1
                raw = json.dumps(response).encode()
            identifier = "second-session" if mode == "resume-session-changed" else session
            prefix = b"id: resume-44\r\n"
            if mode != "resume-get-ended":
                prefix += b"data: " + raw
            self.respond(200, prefix + b"\r\n\r\n", content="text/event-stream", session=identifier)

        def do_POST(self):
            raw = self.rfile.read(int(self.headers["Content-Length"]))
            if oauth_tls is not None and self.path == "/token":
                basic = (
                    "Basic "
                    + base64.b64encode(f"fixture-mcp-client:{OAUTH_SECRET}".encode()).decode()
                )
                form = parse_qs(raw.decode())
                audience = f"https://127.0.0.1:{self.server.server_port}/mcp"
                if self.headers.get("Authorization") != basic or form != {
                    "grant_type": ["client_credentials"],
                    "resource": [audience],
                    "scope": ["tools.write"],
                }:
                    self.respond(401)
                    return
                with lock:
                    calls.append({"verb": "TOKEN", "headers": {}, "message": None})
                token = {"access_token": OAUTH_TOKEN, "token_type": "Bearer", "expires_in": 600}
                self.respond(200, json.dumps(token).encode())
                return
            if not self._authorized():
                return
            message = json.loads(raw)
            with lock:
                calls.append({"verb": "POST", "headers": dict(self.headers), "message": message})
            method = message.get("method")
            if modern:
                meta = message.get("params", {}).get("_meta", {})
                if (
                    method is None
                    or self.headers.get("MCP-Session-Id") is not None
                    or self.headers.get("MCP-Protocol-Version") != "2026-07-28"
                    or self.headers.get("Mcp-Method") != method
                    or meta.get("io.modelcontextprotocol/protocolVersion") != "2026-07-28"
                    or meta.get("io.modelcontextprotocol/clientCapabilities") != {}
                ):
                    self.respond(400, b"private-incompatible-request")
                    return
            if modern and mode == "version-rejected":
                error = {
                    "code": -32022,
                    "message": "private-peer-error",
                    "data": {"supported": ["2025-11-25"]},
                }
                self.respond(
                    400,
                    json.dumps({"jsonrpc": "2.0", "id": message["id"], "error": error}).encode(),
                )
                return
            if method == "initialize":
                session = uuid.uuid4().hex
                if mode == "bad-session":
                    session = "bad session"
                sessions[session] = False
                session_counts[session] = 0
                discoveries[session] = 0
                result = {
                    "protocolVersion": "2099-01-01" if mode == "version" else protocol,
                    "capabilities": {} if mode == "no-tools" else {"tools": {}},
                    "serverInfo": {"name": "owned-peer", "version": "1"},
                }
            else:
                session = self.headers.get("MCP-Session-Id")
                if not modern:
                    assert session in sessions, "Original session required"
                    assert self.headers.get("MCP-Protocol-Version") == protocol
                    if method == "notifications/initialized":
                        sessions[session] = True
                        self.respond(202)
                        return
                    assert sessions[session]
                    if method is None:
                        self.respond(202)
                        return
                if method == "tools/list":
                    discoveries[session] = discoveries.get(session, 0) + 1
                    tool = remote_tool(write)
                    if mode == "drift" or (mode == "persistent-drift" and discoveries[session] > 1):
                        tool["description"] = "changed"
                    if mode.startswith("external-"):
                        field = "inputSchema" if "input" in mode else "outputSchema"
                        key = "$dynamicRef" if "dynamic" in mode else "$ref"
                        tool[field] = {
                            "type": "object",
                            key: "http://metadata.invalid/private-schema",
                        }
                    elif mode == "local-ref":
                        for field in ("inputSchema", "outputSchema"):
                            tool[field] = {
                                "type": "object",
                                "$id": "https://schema.invalid/self",
                                "$defs": {"number": {"type": "integer"}},
                                "properties": {"value": {"$ref": "#/$defs/number"}},
                                "required": ["value"],
                            }
                    if mode in {"pagination", "unsolicited"} and not message["params"].get(
                        "cursor"
                    ):
                        result = {"tools": [], "nextCursor": "session-cursor"}
                    else:
                        result = {"tools": [tool]}
                    if mode == "headers":
                        result["tools"] = _header_catalog(tool)
                elif method == "tools/call":
                    started.set()
                    if mode == "hang":
                        release.wait(5)
                    if mode == "404":
                        self.respond(404, b"private-peer-error")
                        return
                    if mode == "header-mismatch":
                        error = {"code": -32020, "message": "private-peer-error"}
                        self.respond(
                            400,
                            json.dumps(
                                {"jsonrpc": "2.0", "id": message["id"], "error": error}
                            ).encode(),
                        )
                        return
                    output = message["params"]["arguments"]
                    if mode == "persistent-expiry" and output["value"] == 7:
                        self.respond(404, b"private-expired-session")
                        return
                    if mode == "persistent-state":
                        session_counts[session] += 1
                        output = {**output, "session_count": session_counts[session]}
                    if write:
                        assert root is not None
                        with (
                            closing(sqlite3.connect(root / "business.sqlite")) as connection,
                            connection,
                        ):
                            connection.execute(
                                "CREATE TABLE IF NOT EXISTS effects (key TEXT PRIMARY KEY, result TEXT NOT NULL)"
                            )
                            connection.execute("BEGIN IMMEDIATE")
                            row = connection.execute(
                                "SELECT result FROM effects WHERE key=?", (output["effect_key"],)
                            ).fetchone()
                            if row:
                                output = json.loads(row[0])
                            else:
                                connection.execute(
                                    "INSERT INTO effects VALUES (?,?)",
                                    (output["effect_key"], json.dumps(output)),
                                )
                        if (
                            mode == "write-lost"
                            and sum(
                                c["message"] is not None
                                and c["message"].get("method") == "tools/call"
                                for c in calls
                            )
                            == 1
                        ):
                            self.connection.shutdown(socket.SHUT_RDWR)
                            self.connection.close()
                            return
                    result = {
                        "content": [{"type": "text", "text": "confirmed"}],
                        "structuredContent": output,
                    }
                    if mode == "input-required":
                        result.update({"resultType": "input_required", "requestState": "private"})
                elif modern and method == "resources/read":
                    uri = message["params"]["uri"]
                    result = {"contents": [{"uri": uri, "text": "receipt"}]}
                elif modern and method == "prompts/get":
                    result = {
                        "messages": [
                            {"role": "user", "content": {"type": "text", "text": "receipt"}}
                        ]
                    }
                else:
                    raise AssertionError(method)
            if modern:
                result.setdefault("resultType", "complete")
            reply = {"jsonrpc": "2.0", "id": message["id"], "result": result}
            if mode == "wrong-id":
                reply["id"] = 99
            elif mode == "bool-id":
                reply["id"] = True
            elif mode == "both":
                reply["error"] = {"code": -1, "message": "private-peer-error"}
            elif mode == "error":
                reply = {
                    "jsonrpc": "2.0",
                    "id": message["id"],
                    "error": {"code": -1, "message": "private-peer-error"},
                }
            elif mode == "array":
                reply["result"] = []
            raw = json.dumps(reply, ensure_ascii=False).encode()
            if mode.startswith("resume-") and method == "tools/call":
                continued[session] = raw
                prefix = {
                    "resume-no-cursor": b": keepalive\n\n",
                    "resume-retry": b"id: resume-43\ndata:\n\nretry: 100\n\n",
                    "resume-long-retry": b"id: resume-43\ndata:\n\nretry: 9999999999999\n\n",
                    "resume-cancel-retry": b"id: resume-43\ndata:\n\nretry: 1000\n\n",
                    "resume-invalid-cursor": b"id: space in header\n\n",
                    "resume-incomplete-cursor": b"id: resume-43\n",
                    "resume-malformed-data": b"id: resume-43\n\ndata: invalid\n\n",
                    "resume-unlabelled-data": (
                        b"id: resume-43\n\n"
                        b'data: {"jsonrpc":"2.0","method":"notifications/progress"}\n\n'
                    ),
                }.get(mode, b"id: resume-43\r\ndata:\r\n\r\n")
                ready_at[session] = time.monotonic() + 0.1
                if mode == "resume-disconnect":
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Content-Length", str(len(prefix) + 20))
                    self.end_headers()
                    self.wfile.write(prefix)
                    self.wfile.flush()
                    self.connection.shutdown(socket.SHUT_RDWR)
                else:
                    self.respond(200, prefix, content="text/event-stream")
                return
            if mode == "invalid":
                raw = b"private-invalid-json"
            elif mode == "duplicate":
                raw = b'{"jsonrpc":"2.0","id":1,"id":1,"result":{}}'
            elif mode == "nan":
                raw = b'{"jsonrpc":"2.0","id":1,"result":{"invalid":NaN}}'
            elif mode == "surrogate":
                raw = b'{"jsonrpc":"2.0","id":1,"result":{"invalid":"\\ud800"}}'
            elif mode == "oversized":
                raw = b"x" * 65536
            content = "application/json"
            if (
                mode in {"sse", "ping", "elicitation", "sse-eof"}
                or mode == "unsolicited"
                and method == "tools/list"
            ):
                content = "text/event-stream"
                prefix = b": keepalive\r\n\r\ndata:\r\n\r\n"
                if method == "tools/call" and mode in {"ping", "elicitation"}:
                    request = {
                        "jsonrpc": "2.0",
                        "id": "server-1",
                        "method": "ping" if mode == "ping" else "elicitation/create",
                        "params": {},
                    }
                    prefix += (
                        b"event: message\r\ndata: " + json.dumps(request).encode() + b"\r\n\r\n"
                    )
                if mode == "unsolicited":
                    for index in range(100):
                        message_id = f"server-{message['id']}-{index}"
                        request = {"jsonrpc": "2.0", "id": message_id, "method": "ping"}
                        prefix += b"data: " + json.dumps(request).encode() + b"\r\n\r\n"
                raw = (
                    prefix
                    if mode == "sse-eof"
                    else prefix + b"event: message\r\ndata: " + raw + b"\r\n\r\n"
                )
            changed = "another-session" if mode == "rotate" and method != "initialize" else None
            self.respond(
                200,
                raw,
                content=content,
                session=session
                if method == "initialize" and mode != "persistent-no-id"
                else changed,
            )

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    if oauth_tls is not None:
        server.socket = oauth_tls.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        scheme = "https" if oauth_tls is not None else "http"
        yield f"{scheme}://127.0.0.1:{server.server_port}/mcp", calls, started, release
    finally:
        release.set()
        server.shutdown()
        server.server_close()
        thread.join()
