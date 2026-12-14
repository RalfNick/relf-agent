"""Bounded POSIX MCP stdio sessions with actual worker/process ownership."""

import asyncio
import copy
import json
import math
import os
import selectors
import signal
import subprocess
import threading
import time
from contextlib import contextmanager
from pathlib import Path

from .errors import DefinitionMismatch, ValidationError
from .mcp import mcp_descriptor
from .mcp_content import (
    CATALOGS,
    CONTENT_METHODS,
    discover_content,
    require_capability,
    validate_content_request,
)
from .mcp_elicitation import FORM_CAPABILITIES, FORM_METHODS, FormExchange, validate_form_binding
from .mcp_progress import MCPProgress
from .mcp_protocol import (
    PROTOCOL_VERSION,
    request_parameters,
    require_complete_result,
    require_local_schema_references,
)
from .mcp_subscriptions import LISTEN, ChangeSubscriptions, change_filters
from .tool_json import decode_output
from .tool_sources import ToolSourceError
from .tools import ThreadExecutionTracker, current_thread_group, current_thread_tracker
from .types import canonical, digest

VERSIONS = {"2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"}
LIMIT = 1048576


class _Interrupted(ToolSourceError):
    pass


class _Session:
    def __init__(self, process, deadline, stopped, *, modern=False):
        self.process, self.deadline, self.stopped = process, deadline, stopped
        self.buffer, self.counter = bytearray(), 0
        self.modern = modern
        os.set_blocking(process.stdin.fileno(), False)
        os.set_blocking(process.stdout.fileno(), False)

    def _check(self):
        if self.stopped.is_set() or time.monotonic() >= self.deadline:
            raise _Interrupted("MCP operation cancelled or timed out")

    def _write(self, message):
        data = (canonical(message) + "\n").encode()
        if len(data) > LIMIT:
            raise ToolSourceError("MCP request exceeds 1 MiB")
        with selectors.DefaultSelector() as selector:
            selector.register(self.process.stdin, selectors.EVENT_WRITE)
            while data:
                self._check()
                if selector.select(0.02):
                    try:
                        data = data[os.write(self.process.stdin.fileno(), data) :]
                    except BlockingIOError:
                        continue

    def _read(self):
        with selectors.DefaultSelector() as selector:
            selector.register(self.process.stdout, selectors.EVENT_READ)
            while True:
                self._check()
                end = self.buffer.find(b"\n")
                if end >= 0:
                    if end + 1 > LIMIT:
                        raise ToolSourceError("MCP message exceeds 1 MiB")
                    line = bytes(self.buffer[:end])
                    del self.buffer[: end + 1]
                    try:
                        message = (
                            decode_output(line) if self.modern else json.loads(line.decode("utf-8"))
                        )
                        if not self.modern:
                            canonical(message)
                    except (ValueError, RecursionError):
                        raise ToolSourceError("MCP peer returned invalid UTF-8 JSON") from None
                    if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
                        raise ToolSourceError("MCP peer returned an invalid JSON-RPC message")
                    return message
                if len(self.buffer) >= LIMIT:
                    raise ToolSourceError("MCP message exceeds 1 MiB")
                if selector.select(0.02):
                    try:
                        chunk = os.read(self.process.stdout.fileno(), 65536)
                    except BlockingIOError:
                        continue
                    if not chunk:
                        raise ToolSourceError("MCP peer closed before completing its response")
                    self.buffer.extend(chunk)

    def notify(self, method):
        self._write({"jsonrpc": "2.0", "method": method})

    def _send_request(self, method, params, *, progress=None, eliciting=False):
        self.counter += 1
        identifier = self.counter
        if progress is not None:
            params = progress.params(params)
        if self.modern:
            params = request_parameters(
                params,
                client_version="mcp-stdio-2",
                capabilities=FORM_CAPABILITIES if eliciting else None,
            )
        self._write({"jsonrpc": "2.0", "id": identifier, "method": method, "params": params})
        return identifier

    def request(self, method, params, *, progress=None, eliciting=False):
        identifier = self._send_request(method, params, progress=progress, eliciting=eliciting)
        try:
            return self._response(identifier, progress, eliciting=eliciting)
        except _Interrupted:
            if self.modern:
                self._cancel(identifier)
            raise

    def listen(self, subscription):
        identifier = self._send_request(LISTEN, {"notifications": subscription.filters})
        try:
            while subscription.receive_from_thread(self._read(), identifier):
                if subscription.acknowledged:
                    self.deadline = math.inf
        except _Interrupted:
            if not self.stopped.is_set():
                raise
        finally:
            if self.stopped.is_set() or time.monotonic() >= self.deadline:
                self._cancel(identifier)

    def _cancel(self, identifier):
        # One short pipe write, even if the request deadline has elapsed.
        # A blocked or closed pipe must never postpone process cleanup.
        payload = {
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": {"requestId": identifier},
        }
        try:
            os.write(self.process.stdin.fileno(), (canonical(payload) + "\n").encode("utf-8"))
        except OSError:
            pass

    def _response(self, identifier, progress, *, eliciting=False):
        for _ in range(101):
            message = self._read()
            if "method" in message:
                if not isinstance(message["method"], str):
                    raise ToolSourceError("MCP peer returned an invalid method")
                if "id" in message:
                    if self.modern:
                        raise ToolSourceError(
                            "MCP 2026-07-28 stdio rejects standalone server requests"
                        )
                    response = {"jsonrpc": "2.0", "id": message["id"]}
                    if message["method"] == "ping":
                        response["result"] = {}
                    else:
                        response["error"] = {
                            "code": -32601,
                            "message": "Unsupported server request",
                        }
                    self._write(response)
                elif progress is not None:
                    progress.receive(message)
                continue
            if type(message.get("id")) is not int or message["id"] != identifier:
                raise ToolSourceError("MCP response identity does not match the request")
            if ("error" in message) == ("result" in message):
                raise ToolSourceError("MCP response requires one result or error")
            if "error" in message:
                raise ToolSourceError("MCP peer reported a JSON-RPC error")
            if not isinstance(message["result"], dict):
                raise ToolSourceError("MCP response result must be an object")
            result = message["result"]
            if self.modern and not (eliciting and result.get("resultType") == "input_required"):
                require_complete_result(result)
            return result
        raise ToolSourceError("MCP peer exceeded the unsolicited message limit")

    def establish(self, method):
        if self.modern:
            found = self.request("server/discover", {})
            versions = found.get("supportedVersions")
            if (
                not isinstance(versions, list)
                or not all(isinstance(version, str) for version in versions)
                or PROTOCOL_VERSION not in versions
            ):
                raise ToolSourceError("MCP stdio peer does not support the pinned protocol")
            if method != LISTEN:
                require_capability(found.get("capabilities"), method)
            return
        initialized = self.request(
            "initialize",
            {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": {"name": "ralf-agent", "version": "0.1.0.dev11"},
            },
        )
        if (
            not isinstance(initialized.get("protocolVersion"), str)
            or initialized["protocolVersion"] not in VERSIONS
        ):
            raise ToolSourceError("MCP peer has an unsupported protocol")
        require_capability(initialized.get("capabilities"), method)
        self.notify("notifications/initialized")

    def discover(self, params):
        # Opaque cursors may belong to this initialized peer/session. Exhaust
        # discovery here rather than opening another peer for each page.
        tools, names, cursor, seen = [], set(), params.get("cursor"), set()
        for _ in range(32):
            page = self.request("tools/list", {} if cursor is None else {"cursor": cursor})
            if not isinstance(page.get("tools"), list):
                raise ToolSourceError("MCP discovery page is invalid")
            for item in page["tools"]:
                if self.modern and isinstance(item, dict):
                    require_local_schema_references(item.get("inputSchema"))
                    require_local_schema_references(item.get("outputSchema"))
                descriptor = mcp_descriptor(item)
                if descriptor.name in names or len(tools) == 256:
                    raise ToolSourceError("MCP discovery has excessive or duplicated tools")
                names.add(descriptor.name)
                tools.append(item)
            cursor = page.get("nextCursor")
            if cursor is None:
                return tools
            if not isinstance(cursor, str) or not cursor or cursor in seen:
                raise ToolSourceError("MCP discovery cursor is invalid")
            seen.add(cursor)
        raise ToolSourceError("MCP discovery exceeded 32 pages")

    def matching_tool(self, expected):
        descriptors = [mcp_descriptor(item) for item in self.discover({})]
        match = next((item for item in descriptors if item.name == expected["name"]), None)
        if match is None or digest(match.to_dict()) != digest(expected):
            raise DefinitionMismatch("MCP peer tool differs from the pinned descriptor")


class MCPStdioTransport:
    def __init__(
        self,
        command,
        *,
        version,
        cwd=None,
        env=None,
        timeout=30,
        report_progress=False,
        protocol_version=None,
    ):
        if os.name != "posix":
            raise ValidationError("Default MCP stdio transport requires POSIX")
        if (
            not isinstance(command, (tuple, list))
            or not command
            or any(not isinstance(value, str) or not value or "\x00" in value for value in command)
        ):
            raise ValidationError("MCP command must be an explicit non-empty argv")
        if not isinstance(version, str) or not version.strip():
            raise ValidationError("MCP transport requires an explicit behavior version")
        if protocol_version is not None and (
            type(protocol_version) is not str or protocol_version != PROTOCOL_VERSION
        ):
            raise ValidationError("MCP stdio protocol version is unsupported")
        if type(report_progress) is not bool:
            raise ValidationError("MCP stdio progress reporting requires a boolean")
        if (
            type(timeout) not in (int, float)
            or not math.isfinite(timeout)
            or not 0 < timeout <= 300
        ):
            raise ValidationError("MCP timeout must be finite and between 0 and 300 seconds")
        values = {"PATH": os.environ.get("PATH", "")} if env is None else dict(env)
        if any(
            not isinstance(k, str)
            or not k
            or "=" in k
            or "\x00" in k
            or not isinstance(v, str)
            or "\x00" in v
            for k, v in values.items()
        ):
            raise ValidationError("MCP environment must contain explicit string fields")
        self._command, self._version = tuple(command), version
        self._cwd, self._env, self._timeout = (
            str(Path(cwd or Path.cwd()).resolve()),
            values,
            timeout,
        )
        self._tracker = ThreadExecutionTracker()
        self._subscriptions = ChangeSubscriptions()
        self._lock, self._stops, self._closing = threading.Lock(), set(), False
        self._report_progress = report_progress
        self._protocol_version = protocol_version

    @property
    def identity(self):
        return {
            "kind": "mcp-stdio",
            "version": "1",
            "behavior_version": self._version,
            "command": list(self._command),
            "cwd": self._cwd,
            "environment_keys": sorted(self._env),
            "timeout": self._timeout,
            **({"report_progress": True} if self._report_progress else {}),
            **({"protocol_version": self._protocol_version} if self._protocol_version else {}),
        }

    async def request_with_elicitation(
        self, method, params, *, elicitation, context=None, expected_tool=None
    ):
        if type(method) is not str or method not in FORM_METHODS or elicitation is None:
            raise ValidationError("MCP forms require a host policy and an eligible call")
        validate_form_binding(self, elicitation)
        return await self._request_once(
            method, params, expected_tool=expected_tool, forms=FormExchange(elicitation, context)
        )

    async def request(self, method, params, *, expected_tool=None):
        return await self._request_once(method, params, expected_tool=expected_tool)

    async def _request_once(self, method, params, *, expected_tool=None, forms=None):
        if method in CONTENT_METHODS:
            validate_content_request(method, params, expected_tool)
        elif method not in {"tools/list", "tools/call"} or not isinstance(params, dict):
            raise ValidationError("MCP stdio supports tools/list and tools/call")
        canonical(params)
        canonical(expected_tool)
        if method == "tools/call" and (
            not isinstance(expected_tool, dict) or expected_tool.get("name") != params.get("name")
        ):
            raise ValidationError("MCP calls require their pinned descriptor")
        stopped = threading.Event()
        ambient = current_thread_tracker.get()
        tracker = ambient or self._tracker
        group = current_thread_group.get()
        with self._lock:
            if self._closing:
                raise ToolSourceError("MCP stdio transport is closing or closed")
            self._stops.add(stopped)
            token = self._tracker._register(group) if ambient is not None else None
        progress = MCPProgress.start(self._report_progress, method)
        try:
            return await tracker.run(
                self._execute,
                token,
                method,
                copy.deepcopy(params),
                copy.deepcopy(expected_tool),
                stopped,
                progress,
                group=group,
                **({"forms": forms} if forms is not None else {}),
            )
        except BaseException:
            stopped.set()
            if token is not None:
                self._tracker._withdraw_pending(token)
            raise
        finally:
            with self._lock:
                self._stops.discard(stopped)
            if progress is not None:
                await progress.close()

    def subscribe_changes(self, *, tools=False, prompts=False, resources=False, resource_uris=()):
        """Open a change stream on a dedicated modern stdio peer."""
        if self._protocol_version is None:
            raise ValidationError("MCP change subscriptions require protocol 2026-07-28")
        filters = change_filters(tools, prompts, resources, resource_uris)
        return self._subscriptions.open(
            self._listen_changes, filters, self._timeout, interruptible=False
        )

    async def _listen_changes(self, subscription):
        worker = asyncio.create_task(self._tracker.run(self._listen_in_process, subscription))
        try:
            await asyncio.shield(worker)
        except asyncio.CancelledError:
            subscription.stop()
            await asyncio.gather(worker, return_exceptions=True)
            raise

    def _listen_in_process(self, subscription):
        with self._session(subscription.stopped) as session:
            session.establish(LISTEN)
            session.listen(subscription)

    async def wait_for_calls(self):
        await self._tracker.drain()

    async def aclose(self):
        with self._lock:
            self._closing = True
            for stopped in self._stops:
                stopped.set()
        await self._subscriptions.aclose()
        await self.wait_for_calls()

    def _execute(self, token, method, params, expected, stopped, progress, *, forms=None):
        if token is not None and not self._tracker._begin(token):
            return None
        try:
            return self._request(method, params, expected, stopped, progress, forms=forms)
        finally:
            if token is not None:
                self._tracker._finish(token)

    def _request(self, method, params, expected, stopped, progress=None, *, forms=None):
        with self._session(stopped) as session:
            session.establish(method)
            if method == "tools/list":
                return {"tools": session.discover(params)}
            if method in CATALOGS:
                return discover_content(session.request, method)

            def send(arguments):
                if expected is not None:
                    session.matching_tool(expected)
                return session.request(
                    method, arguments, progress=progress, eliciting=forms is not None
                )

            return send(params) if forms is None else forms.complete(send, params, session._check)

    @contextmanager
    def _session(self, stopped):
        process = None
        try:
            if stopped.is_set():
                raise ToolSourceError("MCP request cancelled before start")
            process = subprocess.Popen(
                self._command,
                cwd=self._cwd,
                env=self._env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
                close_fds=True,
            )
            yield _Session(
                process,
                time.monotonic() + self._timeout,
                stopped,
                modern=self._protocol_version is not None,
            )
        except (OSError, ValueError):
            raise ToolSourceError("MCP stdio operation failed") from None
        finally:
            if process is not None:
                if self._protocol_version is not None:
                    process.stdin.close()
                    try:
                        process.wait(timeout=0.1)
                    except subprocess.TimeoutExpired:
                        pass
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    process.wait(timeout=0.1)
                except subprocess.TimeoutExpired:
                    pass
                # Descendants remain our responsibility even if their parent exits.
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait()
                process.stdin.close()
                process.stdout.close()
