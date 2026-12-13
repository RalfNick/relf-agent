"""Fixed HTTP MCP transport with original actual-thread ownership."""

import asyncio
import copy
import threading
import time
from dataclasses import asdict

import httpx

from . import mcp_http_session
from .errors import AuthorizationDenied, DefinitionMismatch, ValidationError
from .http_tools import _configuration
from .mcp_content import CONTENT_METHODS, validate_content_request
from .mcp_elicitation import FORM_METHODS, FormExchange, validate_form_binding
from .mcp_form_checkpoint import ExplicitFormRound, require_manual_policy
from .mcp_http_events import iter_async_sse_messages
from .mcp_http_metadata import method_headers, protocol_headers_conflict
from .mcp_oauth import MCPClientCredentials, MCPTokenCache, require_https
from .mcp_progress import MCPProgress
from .mcp_protocol import PROTOCOL_VERSION, request_parameters
from .mcp_subscriptions import LISTEN, ChangeSubscriptions, change_filters
from .tool_json import decode_output
from .tool_sources import ToolDescriptor, ToolSourceError
from .tools import ThreadExecutionTracker, current_thread_group, current_thread_tracker
from .types import InvocationContext, Scope, canonical, digest, trusted_scope


class MCPHTTPTransport:
    def __init__(
        self,
        url,
        *,
        version,
        headers=None,
        timeout=30,
        max_message_bytes=1048576,
        max_operation_bytes=8388608,
        resume_streams=False,
        persistent_session=False,
        report_progress=False,
        session_scope=None,
        oauth_client_credentials=None,
        protocol_version=None,
    ):
        values = _configuration(
            url, version, headers, timeout, max_message_bytes, max_message_bytes
        )
        if (
            type(max_operation_bytes) is not int
            or not max_message_bytes <= max_operation_bytes <= 67108864
        ):
            raise ValidationError(
                "MCP HTTP operation byte limit must cover messages and be at most64 MiB"
            )
        if set(values) & {"accept", "mcp-session-id", "mcp-protocol-version", "last-event-id"}:
            raise ValidationError("MCP HTTP headers conflict with negotiated protocol framing")
        if type(resume_streams) is not bool:
            raise ValidationError("MCP HTTP stream resumption requires a boolean")
        if type(persistent_session) is not bool:
            raise ValidationError("MCP HTTP persistent session requires a boolean")
        if type(report_progress) is not bool:
            raise ValidationError("MCP HTTP progress reporting requires a boolean")
        if protocol_version is not None:
            if type(protocol_version) is not str or protocol_version != PROTOCOL_VERSION:
                raise ValidationError("MCP HTTP protocol version is unsupported")
            if persistent_session or resume_streams:
                raise ValidationError("MCP 2026-07-28 HTTP is stateless and cannot resume streams")
            if protocol_headers_conflict(values):
                raise ValidationError("MCP HTTP headers conflict with request metadata")
        if oauth_client_credentials is not None:
            if type(oauth_client_credentials) is not MCPClientCredentials:
                raise ValidationError("MCP OAuth requires MCPClientCredentials")
            require_https(url)
            if "authorization" in values:
                raise ValidationError("MCP OAuth conflicts with a static Authorization header")
            if httpx.URL(url) == httpx.URL(oauth_client_credentials.token_url):
                raise ValidationError("MCP OAuth requires distinct resource and token endpoints")
        scoped = persistent_session or oauth_client_credentials is not None
        if session_scope is not None and (not scoped or not isinstance(session_scope, Scope)):
            raise ValidationError("MCP HTTP session scope requires a scoped transport and Scope")
        self._url, self._version, self._headers = url, version, values
        self._resume_streams = resume_streams
        self._protocol_version = protocol_version
        self._report_progress = report_progress
        self._timeout, self._message_limit, self._operation_limit = (
            timeout,
            max_message_bytes,
            max_operation_bytes,
        )
        self._session_scope = trusted_scope(session_scope) if scoped else None
        self._oauth_credentials = oauth_client_credentials
        self._oauth = (
            MCPTokenCache(oauth_client_credentials, url)
            if oauth_client_credentials is not None
            else None
        )
        self._persistent = (
            mcp_http_session.PersistentSession(
                url,
                values,
                timeout,
                max_message_bytes,
                max_operation_bytes,
                resume_streams,
                self._oauth,
            )
            if persistent_session
            else None
        )
        self._tracker = ThreadExecutionTracker()
        self._subscriptions = ChangeSubscriptions()
        self._lock, self._stops, self._closing = threading.Lock(), set(), False
        self._identity = canonical(self.identity)

    @property
    def identity(self):
        return {
            "kind": "mcp-http",
            "version": "1",
            "behavior_version": self._version,
            "url": self._url,
            "header_names": sorted(self._headers),
            "header_fingerprint": digest(self._headers),
            "timeout": self._timeout,
            "max_message_bytes": self._message_limit,
            "max_operation_bytes": self._operation_limit,
            **({"protocol_version": self._protocol_version} if self._protocol_version else {}),
            **({"resume_streams": True} if self._resume_streams else {}),
            **({"persistent_session": True} if self._persistent is not None else {}),
            **({"report_progress": True} if self._report_progress else {}),
            **(
                {"oauth_client_credentials": self._oauth_credentials.identity}
                if self._oauth_credentials is not None
                else {}
            ),
            **(
                {
                    "session_scope_digest": digest(asdict(self._session_scope)),
                }
                if self._session_scope is not None
                else {}
            ),
        }

    def _check_tool_scope(self, context):
        if (
            self._session_scope is not None
            and getattr(context, "scope", None) != self._session_scope
        ):
            raise AuthorizationDenied("MCP HTTP transport belongs to another Scope")

    def _check(self):
        if canonical(self.identity) != self._identity:
            raise DefinitionMismatch("Original MCP HTTP configuration changed")
        if self._closing:
            raise ToolSourceError("MCP HTTP transport is closing or closed")

    def _execute(self, token, method, params, expected, stopped, *, progress=None, forms=None):
        if token is not None and not self._tracker._begin(token):
            return None
        try:
            if self._persistent is not None:
                return self._persistent.execute(
                    method, params, expected, stopped, progress=progress
                )
            return mcp_http_session.execute(
                self._url,
                self._headers,
                self._timeout,
                self._message_limit,
                self._operation_limit,
                method,
                params,
                expected,
                stopped,
                resume_streams=self._resume_streams,
                protocol_version=self._protocol_version,
                oauth=self._oauth,
                progress=progress,
                forms=forms,
            )
        finally:
            if token is not None:
                self._tracker._finish(token)

    async def request_with_elicitation(
        self, method, params, *, elicitation, context=None, expected_tool=None
    ):
        if type(method) is not str or method not in FORM_METHODS or elicitation is None:
            raise ValidationError("MCP forms require a host policy and an eligible call")
        validate_form_binding(self, elicitation)
        self._check_tool_scope(context)
        return await self._request_once(
            method, params, expected_tool=expected_tool, forms=FormExchange(elicitation, context)
        )

    def _form_call_binding(self, method, params, forms, context, expected_tool):
        require_manual_policy(forms)
        if self._protocol_version != PROTOCOL_VERSION:
            raise ValidationError("Explicit MCP form rounds require stateless HTTP 2026-07-28")
        if type(context) is not InvocationContext or type(context.scope) is not Scope:
            raise ValidationError("Explicit MCP form rounds require an original invocation")
        self._check_tool_scope(context)
        if type(method) is not str or method not in FORM_METHODS:
            raise ValidationError("Explicit MCP forms require an eligible call")
        return digest(
            {
                "method": method,
                "params": params,
                "tool": expected_tool,
                "transport": self.identity,
                "policy": forms.identity,
                "scope": asdict(context.scope),
                "run_id": context.run_id,
                "action_id": context.action_id,
                "effect_key": context.effect_key,
            }
        )

    async def begin_form_request(self, method, params, *, forms, context, expected_tool=None):
        """Send the original request once, returning its result or a pending checkpoint."""
        binding = self._form_call_binding(method, params, forms, context, expected_tool)
        return await self._request_once(
            method, params, expected_tool=expected_tool, forms=ExplicitFormRound(forms, binding)
        )

    async def continue_form_request(
        self, method, params, *, forms, context, checkpoint, answers, expected_tool=None
    ):
        """Send one host-admitted continuation without restarting the original request."""
        if checkpoint is None:
            raise ValidationError("MCP continuation requires its original checkpoint")
        binding = self._form_call_binding(method, params, forms, context, expected_tool)
        return await self._request_once(
            method,
            params,
            expected_tool=expected_tool,
            forms=ExplicitFormRound(forms, binding, checkpoint, answers),
        )

    async def request(self, method, params, *, expected_tool=None):
        return await self._request_once(method, params, expected_tool=expected_tool)

    async def _request_once(self, method, params, *, expected_tool=None, forms=None):
        if method in CONTENT_METHODS:
            validate_content_request(method, params, expected_tool)
        elif method not in {"tools/list", "tools/call"} or type(params) is not dict:
            raise ValidationError("MCP HTTP supports tools/list and pinned tools/call")
        if method == "tools/list" and params:
            raise ValidationError("MCP HTTP discovery starts with empty parameters")
        if method == "tools/call":
            if (
                set(params) != {"name", "arguments"}
                or type(expected_tool) is not dict
                or params["name"] != expected_tool.get("name")
                or type(params["arguments"]) is not dict
            ):
                raise ValidationError("MCP HTTP call requires pinned tool and JSON arguments")
            try:
                ToolDescriptor(**expected_tool)
            except TypeError:
                raise ValidationError("MCP HTTP pinned descriptor is incomplete") from None
        try:
            canonical(params).encode("utf-8")
            canonical(expected_tool).encode("utf-8")
        except (ValueError, RecursionError):
            raise ValidationError("MCP HTTP requests require finite UTF-8 JSON") from None
        stopped = threading.Event()
        ambient = current_thread_tracker.get()
        tracker = ambient or self._tracker
        with self._lock:
            self._check()
            self._stops.add(stopped)
            token = (
                self._tracker._register(current_thread_group.get()) if ambient is not None else None
            )
        progress = MCPProgress.start(self._report_progress, method)
        try:
            result = await tracker.run(
                self._execute,
                token,
                method,
                copy.deepcopy(params),
                copy.deepcopy(expected_tool),
                stopped,
                group=current_thread_group.get(),
                **({"progress": progress} if progress is not None else {}),
                **({"forms": forms} if forms is not None else {}),
            )
            self._check()
            return copy.deepcopy(result)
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
        """Open a modern MCP change stream with an acknowledged scope."""
        if self._protocol_version is None:
            raise ValidationError("MCP change subscriptions require protocol 2026-07-28")
        with self._lock:
            self._check()
        filters = change_filters(tools, prompts, resources, resource_uris)
        return self._subscriptions.open(
            self._listen_changes, filters, self._timeout, interruptible=True
        )

    async def _subscription_token(self, subscription):
        acquisition = asyncio.create_task(
            self._tracker.run(
                self._oauth.get, time.monotonic() + self._timeout, subscription.stopped
            )
        )
        try:
            return await asyncio.shield(acquisition)
        except asyncio.CancelledError:
            subscription.stopped.set()
            await asyncio.gather(acquisition, return_exceptions=True)
            raise

    async def _listen_changes(self, subscription):
        identifier = 1
        params = request_parameters(
            {"notifications": subscription.filters}, client_version="mcp-http-2"
        )
        message = {"jsonrpc": "2.0", "id": identifier, "method": LISTEN, "params": params}
        payload = canonical(message).encode("utf-8")
        if len(payload) > self._message_limit:
            raise ToolSourceError("MCP subscription request exceeds its byte limit")
        headers = {
            **self._headers,
            **method_headers(LISTEN, params),
            "MCP-Protocol-Version": PROTOCOL_VERSION,
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "Accept-Encoding": "identity",
        }
        token = None
        if self._oauth is not None:
            token = await self._subscription_token(subscription)
            headers["Authorization"] = "Bearer " + token
        timeout = httpx.Timeout(self._timeout, read=None)
        try:
            async with httpx.AsyncClient(
                timeout=timeout, follow_redirects=False, trust_env=False
            ) as client:
                async with client.stream(
                    "POST", self._url, headers=headers, content=payload
                ) as response:
                    if response.status_code == 401 and self._oauth is not None:
                        self._oauth.invalidate(token)
                    if (
                        response.status_code != 200
                        or mcp_http_session._media_type(response) != "text/event-stream"
                        or response.headers.get("Content-Encoding", "identity").lower()
                        != "identity"
                        or "MCP-Session-Id" in response.headers
                    ):
                        raise ToolSourceError(
                            "MCP HTTP subscription requires a modern SSE response"
                        )
                    async for raw in iter_async_sse_messages(
                        response.aiter_raw(), limit=self._message_limit
                    ):
                        if not await subscription.receive(decode_output(raw), identifier):
                            return
        except (httpx.HTTPError, OSError, ValueError, RecursionError):
            raise ToolSourceError("MCP HTTP subscription transport failed") from None
        raise ToolSourceError("MCP subscription ended without completion")

    async def wait_for_calls(self):
        await self._tracker.drain()

    async def aclose(self):
        with self._lock:
            self._closing = True
            for stopped in self._stops:
                stopped.set()
        await self._subscriptions.aclose()
        await self.wait_for_calls()
        if self._persistent is not None:
            await self._tracker.run(self._persistent.close)
        if self._oauth is not None:
            self._oauth.clear()
