"""One HTTP MCP session; wire evidence only, no business retry authority."""

import logging
import threading
import time
from dataclasses import dataclass

import httpx

from .errors import DefinitionMismatch, ValidationError
from .mcp import mcp_descriptor
from .mcp_content import CATALOGS, discover_content, require_capability
from .mcp_elicitation import FORM_CAPABILITIES
from .mcp_http_events import iter_sse_events
from .mcp_http_metadata import (
    InvalidHeaderAnnotation,
    header_annotations,
    method_headers,
    tool_parameter_headers,
)
from .mcp_protocol import (
    request_parameters,
    require_complete_result,
    require_local_schema_references,
)
from .tool_json import decode_output
from .tool_sources import ToolSourceError
from .types import canonical, digest

_LOG = logging.getLogger(__name__)
VERSIONS = frozenset({"2025-11-25", "2025-06-18", "2025-03-26"})
_TRANSPORT_ERRORS = (
    httpx.HTTPError,
    httpx.InvalidURL,
    OSError,
    ValueError,
    RecursionError,
    ValidationError,
)


def _event_cursor(value):
    # Only visible ASCII can be reflected into an outbound HTTP header.
    if value is not None and 1 <= len(value) <= 256 and all(33 <= ord(c) <= 126 for c in value):
        return value
    return None


@dataclass
class _ResumeCursor:
    event_id: str | None = None
    delay_seconds: float = 0


def _media_type(response):
    return response.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()


class Session:
    def __init__(
        self,
        client,
        url,
        headers,
        timeout,
        message_limit,
        operation_limit,
        stopped,
        *,
        resume_streams=False,
        oauth=None,
        protocol_version=None,
    ):
        self.client, self.url, self.headers = client, url, headers
        self.deadline, self.stopped = time.monotonic() + timeout, stopped
        self.message_limit, self.operation_limit = message_limit, operation_limit
        self.used, self.counter, self.unsolicited = 0, 0, 0
        self.identifier, self.protocol = None, protocol_version
        self.modern = protocol_version is not None
        self.resume_streams = resume_streams
        self.oauth, self._access_token = oauth, None

    def authorize(self):
        if self.oauth is not None:
            self._access_token = self.oauth.get(self.deadline, self.stopped)

    def check(self):
        if self.stopped.is_set() or time.monotonic() >= self.deadline:
            raise ToolSourceError("MCP HTTP operation stopped or timed out")

    def charge(self, size):
        self.used += size
        if self.used > self.operation_limit:
            raise ToolSourceError("MCP HTTP operation exceeds its byte limit")

    def wire_headers(self):
        result = {
            **self.headers,
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "Accept-Encoding": "identity",
        }
        if self._access_token is not None:
            result["Authorization"] = "Bearer " + self._access_token
        if self.protocol is not None:
            result["MCP-Protocol-Version"] = self.protocol
        if self.identifier is not None:
            result["MCP-Session-Id"] = self.identifier
        return result

    def chunks(self, response):
        for chunk in response.iter_raw():
            self.check()
            self.charge(len(chunk))
            yield chunk
        self.check()

    def messages(self, response):
        kind = _media_type(response)
        if kind == "text/event-stream":
            yield from iter_sse_events(self.chunks(response), limit=self.message_limit)
        elif kind == "application/json":
            output = bytearray()
            for chunk in self.chunks(response):
                if len(output) + len(chunk) > self.message_limit:
                    raise ToolSourceError("MCP HTTP message exceeds its byte limit")
                output.extend(chunk)
            yield bytes(output), None, None
        else:
            raise ToolSourceError("MCP HTTP response requires JSON or SSE")

    def notification(self, message):
        self.post(message, notification=True)

    def _validate_response(self, response, *, initialize=False):
        if response.status_code == 401 and self.oauth is not None:
            self.oauth.invalidate(self._access_token)
        if response.headers.get("Content-Encoding", "identity").lower() != "identity":
            raise ToolSourceError("MCP HTTP response requires identity encoding")
        session = response.headers.get("MCP-Session-Id")
        if initialize:
            if session is not None:
                if _event_cursor(session) is None:
                    raise ToolSourceError("MCP HTTP session identifier is invalid")
                self.identifier = session
        elif session is not None and session != self.identifier:
            raise ToolSourceError("MCP HTTP response changed the original session")

    def _server_message(self, result):
        self.unsolicited += 1
        if self.unsolicited > 100 or type(result["method"]) is not str:
            raise ToolSourceError("MCP HTTP unsolicited message is invalid or excessive")
        if "id" in result:
            if self.modern:
                raise ToolSourceError(
                    "MCP HTTP does not accept standalone server requests in 2026-07-28"
                )
            if type(result["id"]) not in (str, int):
                raise ToolSourceError("MCP HTTP server request identifier is invalid")
            reply = {"jsonrpc": "2.0", "id": result["id"]}
            if result["method"] == "ping":
                reply["result"] = {}
            else:
                reply["error"] = {"code": -32601, "message": "Unsupported server request"}
            self.notification(reply)

    def _read_result(
        self, response, rpc_id, cursor=None, *, resumed_from=None, progress=None, eliciting=False
    ):
        for raw, event_id, millis in self.messages(response):
            self.check()
            if raw is None:
                if cursor is not None:
                    if millis is not None:
                        cursor.delay_seconds = millis / 1000
                    else:
                        cursor.event_id = _event_cursor(event_id)
                continue
            if cursor is not None:
                # A message without accepted handling or its own event ID
                # cannot be acknowledged with an earlier cursor.
                cursor.event_id = None
            if resumed_from is not None and event_id == resumed_from:
                raise ToolSourceError("MCP HTTP resumed stream repeated its cursor event")
            result = decode_output(raw)
            if type(result) is not dict or result.get("jsonrpc") != "2.0":
                raise ToolSourceError("MCP HTTP returned an invalid JSON-RPC object")
            if "method" in result:
                self._server_message(result)
                if progress is not None:
                    progress.receive(result)
                if cursor is not None:
                    cursor.event_id = _event_cursor(event_id)
                continue
            if type(result.get("id")) is not int or result["id"] != rpc_id:
                raise ToolSourceError("MCP HTTP response identity differs from its request")
            if "result" not in result or "error" in result:
                raise ToolSourceError("MCP HTTP returned an unsuccessful RPC response")
            payload = result["result"]
            if type(payload) is not dict:
                raise ToolSourceError("MCP HTTP result requires an object")
            if self.modern and not (eliciting and payload.get("resultType") == "input_required"):
                require_complete_result(payload)
            return payload
        return None

    def _resume(self, rpc_id, cursor, progress=None):
        self.check()
        if cursor.delay_seconds >= self.deadline - time.monotonic():
            raise ToolSourceError("MCP HTTP continuation delay exceeds the operation deadline")
        self.stopped.wait(cursor.delay_seconds)
        self.check()
        headers = self.wire_headers()
        headers.update({"Accept": "text/event-stream", "Last-Event-ID": cursor.event_id})
        headers.pop("Content-Type")
        with self.client.stream(
            "GET", self.url, headers=headers, timeout=max(0, self.deadline - time.monotonic())
        ) as response:
            self.check()
            self._validate_response(response)
            if response.status_code != 200 or _media_type(response) != "text/event-stream":
                raise ToolSourceError("MCP HTTP continuation requires a successful SSE response")
            result = self._read_result(
                response, rpc_id, resumed_from=cursor.event_id, progress=progress
            )
            if result is None:
                raise ToolSourceError("MCP HTTP continuation ended without its response")
            return result

    def post(
        self, message, *, notification=False, progress=None, extra_headers=None, eliciting=False
    ):
        self.check()
        payload = canonical(message).encode("utf-8")
        if len(payload) > self.message_limit:
            raise ToolSourceError("MCP HTTP request exceeds its byte limit")
        self.charge(len(payload))
        headers = self.wire_headers()
        if extra_headers:
            size = sum(len(name) + len(value) + 4 for name, value in extra_headers.items())
            if size > self.message_limit:
                raise ToolSourceError("MCP HTTP request metadata exceeds its byte limit")
            self.charge(size)
            headers.update(extra_headers)
        cursor = _ResumeCursor()
        try:
            with self.client.stream("POST", self.url, content=payload, headers=headers) as response:
                self.check()
                self._validate_response(response, initialize=message.get("method") == "initialize")
                if notification:
                    if response.status_code != 202 or any(self.chunks(response)):
                        raise ToolSourceError("MCP HTTP notification requires empty acceptance")
                    return None
                if response.status_code != 200:
                    raise ToolSourceError("MCP HTTP request returned an unsuccessful status")
                resumable = (
                    self.resume_streams
                    and self.identifier is not None
                    and self.protocol is not None
                    and _media_type(response) == "text/event-stream"
                )
                result = self._read_result(
                    response,
                    message["id"],
                    cursor if resumable else None,
                    progress=progress,
                    eliciting=eliciting,
                )
                if result is not None:
                    return result
        except (httpx.ReadError, httpx.RemoteProtocolError):
            if cursor.event_id is None:
                raise
        if cursor.event_id is not None:
            return self._resume(message["id"], cursor, progress)
        raise ToolSourceError("MCP HTTP stream ended without its response")

    def request(self, method, params, *, progress=None, parameter_headers=None, eliciting=False):
        self.counter += 1
        if progress is not None:
            params = progress.params(params)
        headers = None
        if self.modern:
            params = request_parameters(
                params,
                client_version="mcp-http-2",
                capabilities=FORM_CAPABILITIES if eliciting else None,
            )
            headers = method_headers(method, params)
            if parameter_headers:
                headers.update(parameter_headers)
        return self.post(
            {"jsonrpc": "2.0", "id": self.counter, "method": method, "params": params},
            progress=progress,
            extra_headers=headers,
            eliciting=eliciting,
        )

    def initialize(self, method, *, require_session=False):
        result = self.request(
            "initialize",
            {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": {"name": "ralf-agent", "version": "mcp-http-1"},
            },
        )
        if (
            type(result.get("protocolVersion")) is not str
            or result["protocolVersion"] not in VERSIONS
        ):
            raise ToolSourceError("MCP HTTP peer has an unsupported protocol")
        self.protocol = result["protocolVersion"]
        self.capabilities = result.get("capabilities")
        require_capability(self.capabilities, method)
        if require_session and self.identifier is None:
            raise ToolSourceError("MCP HTTP persistent mode requires a session identifier")
        self.notification({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def discover(self):
        tools, names, seen, cursor = [], set(), set(), None
        for _ in range(32):
            page = self.request("tools/list", {} if cursor is None else {"cursor": cursor})
            if type(page.get("tools")) is not list:
                raise ToolSourceError("MCP HTTP discovery requires a tools page")
            for value in page["tools"]:
                if isinstance(value, dict):
                    require_local_schema_references(value.get("inputSchema"))
                    require_local_schema_references(value.get("outputSchema"))
                descriptor = mcp_descriptor(value)
                if descriptor.name in names or len(names) == 256:
                    raise ToolSourceError("MCP HTTP discovery duplicates or exceeds tools")
                names.add(descriptor.name)
                if self.modern:
                    try:
                        header_annotations(descriptor.input_schema)
                    except InvalidHeaderAnnotation:
                        _LOG.warning(
                            "Ignoring MCP tool %.128r with an invalid parameter header",
                            descriptor.name,
                        )
                        continue
                tools.append(value)
            cursor = page.get("nextCursor")
            if cursor is None:
                return tools
            if type(cursor) is not str or not cursor or cursor in seen:
                raise ToolSourceError("MCP HTTP discovery cursor is invalid")
            seen.add(cursor)
        raise ToolSourceError("MCP HTTP discovery exceeded its page limit")

    def call(self, params, expected, progress=None, *, eliciting=False):
        descriptors = [mcp_descriptor(item) for item in self.discover()]
        selected = next((d for d in descriptors if d.name == expected["name"]), None)
        if selected is None or digest(selected.to_dict()) != digest(expected):
            raise DefinitionMismatch("MCP HTTP tool differs from its pinned descriptor")
        headers = None
        if self.modern:
            headers = tool_parameter_headers(selected.input_schema, params["arguments"])
        return self.request(
            "tools/call", params, progress=progress, parameter_headers=headers, eliciting=eliciting
        )

    def perform(self, method, params, expected, progress=None, *, forms=None):
        if not self.modern:
            require_capability(self.capabilities, method)
        if method == "tools/list":
            return {"tools": self.discover()}
        if method in CATALOGS:
            return discover_content(self.request, method)

        def send(arguments):
            if method == "tools/call":
                return self.call(arguments, expected, progress, eliciting=forms is not None)
            return self.request(method, arguments, progress=progress, eliciting=forms is not None)

        if forms is None:
            return send(params)
        self.counter = forms.request_id_offset
        return forms.complete(send, params, self.check)

    def close(self):
        if self.identifier is not None and self.protocol is not None:
            try:
                with self.client.stream("DELETE", self.url, headers=self.wire_headers()):
                    pass
            except (httpx.HTTPError, httpx.InvalidURL, OSError, ValueError):
                # This is session cleanup, never a resend of a business operation.
                pass


def execute(
    url,
    headers,
    timeout,
    message_limit,
    operation_limit,
    method,
    params,
    expected,
    stopped,
    *,
    resume_streams=False,
    protocol_version=None,
    oauth=None,
    progress=None,
    forms=None,
):
    session = None
    try:
        with httpx.Client(timeout=timeout, follow_redirects=False, trust_env=False) as client:
            session = Session(
                client,
                url,
                headers,
                timeout,
                message_limit,
                operation_limit,
                stopped,
                resume_streams=resume_streams,
                protocol_version=protocol_version,
                oauth=oauth,
            )
            try:
                session.check()
                session.authorize()
                if protocol_version is None:
                    session.initialize(method)
                return session.perform(method, params, expected, progress, forms=forms)
            finally:
                session.close()
    except _TRANSPORT_ERRORS:
        raise ToolSourceError("MCP HTTP transport or protocol validation failed") from None


class PersistentSession:
    """Serialize actual wire work and own one negotiated HTTP session at a time."""

    def __init__(
        self, url, headers, timeout, message_limit, operation_limit, resume_streams, oauth=None
    ):
        self._url, self._headers, self._timeout = url, headers, timeout
        self._message_limit, self._operation_limit = message_limit, operation_limit
        self._resume_streams = resume_streams
        self._oauth = oauth
        self._serial = threading.Lock()
        self._session = None

    def _acquire(self, deadline, stopped):
        while not stopped.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            if self._serial.acquire(timeout=min(0.05, remaining)):
                return
        raise ToolSourceError("MCP HTTP session admission stopped or timed out")

    def execute(self, method, params, expected, stopped, *, progress=None):
        deadline = time.monotonic() + self._timeout
        self._acquire(deadline, stopped)
        try:
            if stopped.is_set() or time.monotonic() >= deadline:
                raise ToolSourceError("MCP HTTP session admission stopped or timed out")
            try:
                initialize = self._session is None or self._session.identifier is None
                if initialize:
                    self._retire()
                    client = httpx.Client(
                        timeout=self._timeout, follow_redirects=False, trust_env=False
                    )
                    self._session = Session(
                        client,
                        self._url,
                        self._headers,
                        self._timeout,
                        self._message_limit,
                        self._operation_limit,
                        stopped,
                        resume_streams=self._resume_streams,
                        oauth=self._oauth,
                    )
                session = self._session
                session.deadline, session.stopped = deadline, stopped
                session.used = session.unsolicited = 0
                session.authorize()
                if initialize:
                    session.initialize(method, require_session=True)
                return session.perform(method, params, expected, progress)
            except BaseException:
                self._retire()
                raise
        except _TRANSPORT_ERRORS:
            raise ToolSourceError("MCP HTTP transport or protocol validation failed") from None
        finally:
            self._serial.release()

    def _retire(self):
        if self._session is None:
            return
        session = self._session
        try:
            session.close()
        finally:
            session.identifier = session.protocol = None
            session.client.close()
            self._session = None

    def close(self):
        with self._serial:
            self._retire()
