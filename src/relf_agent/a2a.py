"""A2A 0.3.0 JSON-RPC over the native execution authority.

Supported: discovery, message/send, tasks/get, tasks/cancel with text/data parts
and opt-in inline image input and Task streaming.
Optional RELF extensions provide observation and original Run controls. Hosts
supply authentication, scoped engines, durable inbox, specification and wakeup.

The advertised ``urn:ralf:a2a:message-receipts:v1`` extension supports read-only
recovery by original messageId through TaskQueryParams.metadata.ralfMessageId.
Not-found is absence of a durable receipt, not proof a submission had no effect.
"""

import asyncio
import copy
import inspect
import json
import math
from dataclasses import asdict
from functools import partial
from typing import Protocol, runtime_checkable
from urllib.parse import urlsplit, urlunsplit

import httpx

from .a2a_failure_trace import METHOD as FAILURE_TRACE_METHOD
from .a2a_interaction import METHOD as INTERACTION_METHOD
from .a2a_node_checkpoints import METHOD as NODE_CHECKPOINT_METHOD
from .a2a_parent_completion import METHOD as PARENT_COMPLETION_METHOD
from .a2a_plan_controls import PATCH_METHOD as PATCH_PLAN_METHOD
from .a2a_plan_controls import READ_METHOD as PLAN_REVISION_METHOD
from .a2a_push import PUSH_METHODS, A2APushNotifications
from .a2a_receipts import METHOD as NATIVE_RECEIPT_METHOD
from .a2a_receipts import URI as NATIVE_RECEIPT_EXTENSION
from .a2a_receipts import enabled_extensions
from .a2a_tree_events import DEFAULT_PAGE_SIZE
from .a2a_tree_events import METHOD as TREE_EVENTS_METHOD
from .a2a_workflow_progress import METHOD as WORKFLOW_PROGRESS_METHOD
from .agent_run import _validate_authority_locator
from .errors import (
    AuthorizationDenied,
    IdempotencyConflict,
    NotFound,
    RalfError,
    SessionBindingMismatch,
    SessionBusy,
    ValidationError,
)
from .handoff import _completed, call_inbox, validate_envelope_lookup, validate_inbox
from .messaging import MessageEnvelope, _integer, _json, _text
from .ports import is_async_callable, is_sync_callable
from .service_audit import ServiceAudit
from .task_controls import TaskControlBridge
from .tool_sources import ToolDescriptor, ToolSourceError
from .types import Scope, canonical, digest, submission_request

PROTOCOL_VERSION = "0.3.0"
RECEIPT_EXTENSION = "urn:ralf:a2a:message-receipts:v1"
USER_INPUT_EXTENSION = "urn:ralf:a2a:user-input:v1"
_TASK_STATES = {
    "submitted",
    "working",
    "input-required",
    "completed",
    "canceled",
    "failed",
    "rejected",
    "auth-required",
    "unknown",
}
_NATIVE_STATES = {
    "queued": "submitted",
    "running": "working",
    "cancelling": "working",
    "waiting_approval": "input-required",
    "waiting_reconciliation": "input-required",
    "waiting_input": "input-required",
    "succeeded": "completed",
    "failed": "failed",
    "cancelled": "canceled",
    "outcome_unknown": "unknown",
}


class A2AError(RalfError):
    code = "a2a_error"


class A2ARemoteError(A2AError):
    code = "a2a_remote_error"

    def __init__(self, rpc_code):
        self.rpc_code = rpc_code
        super().__init__(f"A2A remote request failed ({rpc_code})")


class _RPCError(Exception):
    def __init__(self, code, message):
        self.code, self.message = code, message


def _url(value):
    if not isinstance(value, str) or not value.strip():
        raise ValidationError("A2A URL requires nonempty text")
    try:
        parsed = urlsplit(value)
        if (
            parsed.scheme not in {"http", "https"}
            or not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("invalid endpoint")
        _ = parsed.port
    except ValueError as exc:
        raise ValidationError(
            "A2A URL requires HTTP(S) without credentials, query or fragment"
        ) from exc
    return value.rstrip("/")


def _timeout(value):
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        raise ValidationError("A2A timeout must be finite and positive")
    return value


def _loads(raw):
    value = json.loads(raw)
    _json(value)
    return value


def _response_limit_error(request_id):
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "error": {"code": -32603, "message": "Response exceeds configured limit"},
    }


def _part(part):
    if not isinstance(part, dict):
        raise ValidationError("A2A parts require objects")
    if (
        part.get("kind") == "text"
        and set(part) <= {"kind", "text", "metadata"}
        and isinstance(part.get("text"), str)
    ):
        _json(part)
    elif (
        part.get("kind") == "data"
        and set(part) <= {"kind", "data", "metadata"}
        and isinstance(part.get("data"), dict)
    ):
        _json(part)
    else:
        raise ValidationError("A2A polling subset supports text/data parts")
    if "metadata" in part and not isinstance(part["metadata"], dict):
        raise ValidationError("A2A part metadata requires an object")


def _artifact(artifact):
    if (
        not isinstance(artifact, dict)
        or not isinstance(artifact.get("parts"), list)
        or not artifact["parts"]
    ):
        raise ValueError("invalid artifact")
    _text(artifact.get("artifactId"), "Artifact identity")
    for part in artifact["parts"]:
        _part(part)


def _task(value):
    try:
        if not isinstance(value, dict) or value.get("kind") != "task":
            raise ValueError("invalid task")
        _text(value.get("id"), "Task identity")
        _text(value.get("contextId"), "Context identity")
        if (
            not isinstance(value.get("status"), dict)
            or value["status"].get("state") not in _TASK_STATES
        ):
            raise ValueError("invalid task state")
        for artifact in value.get("artifacts", []):
            _artifact(artifact)
        _json(value)
        return value
    except Exception as exc:
        raise A2AError("A2A returned an invalid Task") from exc


def _agent_card(card, url):
    try:
        if (
            not isinstance(card, dict)
            or card.get("protocolVersion") != PROTOCOL_VERSION
            or card.get("preferredTransport", "JSONRPC") != "JSONRPC"
            or card.get("url") != url
        ):
            raise ValueError("unsupported card")
        if not isinstance(card.get("capabilities"), dict) or not isinstance(
            card.get("skills"), list
        ):
            raise ValueError("invalid card")
        for capability in ("streaming", "pushNotifications", "stateTransitionHistory"):
            if (
                capability in card["capabilities"]
                and type(card["capabilities"][capability]) is not bool
            ):
                raise ValueError("invalid capability")
        for skill in card["skills"]:
            if not isinstance(skill, dict):
                raise ValueError("invalid skill")
            for key in ("id", "name", "description"):
                _text(skill.get(key), key)
            if not isinstance(skill.get("tags"), list) or any(
                not isinstance(tag, str) for tag in skill["tags"]
            ):
                raise ValueError("invalid skill tags")
        for key in ("name", "description", "version"):
            _text(card.get(key), key)
        return json.loads(_json(card))
    except Exception as exc:
        raise A2AError("A2A Agent Card is invalid or unsupported") from exc


@runtime_checkable
class A2AClientPort(Protocol):
    """Replaceable native async client for this fixed JSON-RPC polling subset.

    identity is stable non-secret JSON containing kind, protocolVersion and url
    matching the configured endpoint. A native 1.0 tool client pins its
    receiptExtension URI in the identity. Methods return completed finite
    Agent Card/Task objects. get_by_message implements
    the advertised receipt extension; absence of receipt is not non-execution.
    A2AToolSource borrows this client unless owns_client is explicitly true.
    """

    url: str
    identity: dict

    async def discover(self) -> dict: ...
    async def send_message(self, message_id: str, input) -> dict: ...
    async def get_task(self, task_id: str) -> dict: ...
    async def get_by_message(self, message_id: str) -> dict: ...
    async def cancel_task(self, task_id: str, *, command_id: str) -> dict: ...
    async def aclose(self) -> None: ...


def validate_a2a_client(client):
    """Validate structural method modes and stable fixed-protocol identity."""
    url = _url(getattr(client, "url", None))
    identity = getattr(client, "identity", None)
    if (
        not isinstance(identity, dict)
        or identity.get("protocolVersion") not in (PROTOCOL_VERSION, "1.0")
        or identity.get("url") != url
    ):
        raise ValidationError("A2AClientPort requires a fixed protocol and endpoint identity")
    if identity["protocolVersion"] == "1.0" and (
        identity.get("receiptExtension") != NATIVE_RECEIPT_EXTENSION
    ):
        raise ValidationError("Managed A2A 1.0 requires the fixed native receipt extension")
    _text(identity.get("kind"), "A2A client identity kind")
    _json(identity)
    for method in (
        "discover",
        "send_message",
        "get_task",
        "get_by_message",
        "cancel_task",
        "aclose",
    ):
        if not is_async_callable(getattr(client, method, None)):
            raise ValidationError(f"A2AClientPort.{method} must be native async")
    return client


class A2AApplication:
    """Borrow a trusted native engine per authenticated Scope, not a task DB.

    ``authenticate(headers)`` is a native async host callback returning Scope.
    ``engine_for_scope(scope)`` is synchronous and must return an engine bound
    to exactly that Scope. ``wakeup(scope, run_id)`` is optional native async host
    scheduling; submission acceptance and drive remain distinct responsibilities.
    All resources are borrowed; host ASGI lifespan owns coordinator shutdown.
    """

    def __init__(
        self,
        *,
        engine_for_scope,
        spec,
        inbox,
        authenticate,
        url,
        name="Ralf Agent",
        description="Durable native Run polling",
        version="1",
        budget=32,
        wakeup=None,
        timeout=10,
        max_request_bytes=262144,
        max_response_bytes=262144,
        enable_user_input=False,
        enable_run_events=False,
        enable_run_event_stream=False,
        enable_task_streaming=False,
        enable_v1_jsonrpc=False,
        rest_url=None,
        enable_task_listing=False,
        task_push=None,
        enable_task_contexts=False,
        enable_native_input_replies=False,
        enable_native_receipts=False,
        enable_run_controls=False,
        enable_parent_completion=False,
        enable_failure_trace=False,
        enable_workflow_progress=False,
        enable_node_checkpoints=False,
        enable_plan_revision=False,
        enable_plan_patches=False,
        run_tree_authority_locator=None,
        enable_image_input=False,
        recovery_wakeup=None,
        audit=None,
    ):  # noqa: ASYNC109
        if not is_sync_callable(engine_for_scope) or not is_async_callable(authenticate):
            raise ValidationError("A2A requires trusted engine and async authentication callbacks")
        validate_inbox(inbox)
        if wakeup is not None and not is_async_callable(wakeup):
            raise ValidationError("A2A requires durable inbox and optional async wakeup")
        if type(enable_user_input) is not bool:
            raise ValidationError("A2A user input extension selection must be boolean")
        if type(enable_run_events) is not bool:
            raise ValidationError("A2A event extension selection must be boolean")
        if type(enable_run_event_stream) is not bool:
            raise ValidationError("A2A event stream selection must be boolean")
        if type(enable_task_streaming) is not bool:
            raise ValidationError("A2A Task streaming selection must be boolean")
        if type(enable_v1_jsonrpc) is not bool:
            raise ValidationError("A2A 1.0 JSON-RPC selection must be boolean")
        native_transport = enable_v1_jsonrpc or rest_url is not None
        if task_push is not None and (
            not native_transport or not isinstance(task_push, A2APushNotifications)
        ):
            raise ValidationError("Push notifications require an explicit A2A 1.0 dispatcher")
        self._task_push = task_push
        if type(enable_task_listing) is not bool or (enable_task_listing and not native_transport):
            raise ValidationError("Task listing requires an explicit A2A 1.0 transport")
        if type(enable_task_contexts) is not bool or (
            enable_task_contexts and not native_transport
        ):
            raise ValidationError("Task contexts require an explicit A2A 1.0 transport")
        if type(enable_native_input_replies) is not bool or (
            enable_native_input_replies and not (native_transport and enable_user_input)
        ):
            raise ValidationError("Native Task replies require A2A 1.0 and user input controls")
        if type(enable_native_receipts) is not bool or (
            enable_native_receipts and not enable_v1_jsonrpc
        ):
            raise ValidationError("Native receipts require A2A 1.0")
        if enable_native_input_replies or enable_native_receipts:
            validate_envelope_lookup(inbox)
        if type(enable_run_controls) is not bool:
            raise ValidationError("A2A Run control selection must be boolean")
        if type(enable_parent_completion) is not bool:
            raise ValidationError("A2A parent completion selection must be boolean")
        if type(enable_failure_trace) is not bool:
            raise ValidationError("A2A failure trace selection must be boolean")
        if type(enable_workflow_progress) is not bool:
            raise ValidationError("A2A Workflow progress selection must be boolean")
        if type(enable_node_checkpoints) is not bool:
            raise ValidationError("A2A node checkpoint selection must be boolean")
        if type(enable_plan_revision) is not bool or type(enable_plan_patches) is not bool:
            raise ValidationError("A2A plan extension selections must be boolean")
        if run_tree_authority_locator is not None:
            _validate_authority_locator(run_tree_authority_locator)
        if type(enable_image_input) is not bool:
            raise ValidationError("A2A image input selection must be boolean")
        if recovery_wakeup is not None and not is_async_callable(recovery_wakeup):
            raise ValidationError("Recovery wakeup must be a native async host callback")
        for value in (name, description, version):
            _text(value, "Agent Card text")
        _integer(budget, "A2A budget", 0, 1000000)
        _integer(max_request_bytes, "Request byte limit", 1024, 262144)
        _integer(max_response_bytes, "Response byte limit", 1024, 262144)
        if audit is not None and type(audit) is not ServiceAudit:
            raise ValidationError("Service audit requires ServiceAudit")
        self._audit = audit
        self._engine_for_scope = engine_for_scope
        self._authenticate = authenticate
        from .agent_harness import AgentHarness

        self._spec = AgentHarness(spec).definition
        definition = submission_request(self._spec, None)["definition"]
        definition_kind = definition["kind"]
        self._composite = definition_kind not in {
            "agent",
            "sequence",
            "bound_agent",
        }
        if enable_image_input:
            from .vision import validate_image_definition

            validate_image_definition(definition)
        self._inbox = inbox
        self._url = _url(url)
        self._rest_url, self._rest_path = None, None
        if rest_url is not None:
            from .a2a_rest import configure

            self._rest_url = configure(rest_url, self._url)
            self._rest_path = urlsplit(self._rest_url).path
        self._budget = budget
        self._wakeup = wakeup
        self._timeout = _timeout(timeout)
        self._max_request = max_request_bytes
        self._max_response = max_response_bytes
        self._user_input_enabled = enable_user_input
        self._run_events_enabled = enable_run_events
        self._event_stream_path = None
        self._task_streaming_enabled = enable_task_streaming
        self._v1_jsonrpc_enabled = enable_v1_jsonrpc
        self._task_listing_enabled = enable_task_listing
        self._task_contexts_enabled = enable_task_contexts
        self._native_input_replies_enabled = enable_native_input_replies
        self._native_receipts_enabled = enable_native_receipts
        self._run_controls_enabled = enable_run_controls
        self._interaction_enabled = enable_user_input and enable_run_controls
        self._parent_completion_enabled = enable_parent_completion
        self._failure_trace_enabled = enable_failure_trace
        self._workflow_progress_enabled = enable_workflow_progress
        self._node_checkpoints_enabled = enable_node_checkpoints
        self._plan_revision_enabled = enable_plan_revision
        self._plan_patches_enabled = enable_plan_patches
        self._run_tree_authority_locator = run_tree_authority_locator
        self._image_input_enabled = enable_image_input
        self._recovery_wakeup = recovery_wakeup
        self._card = {
            "protocolVersion": PROTOCOL_VERSION,
            "name": name,
            "description": description,
            "url": self._url,
            "preferredTransport": "JSONRPC",
            "version": version,
            "capabilities": {
                "streaming": enable_task_streaming,
                "pushNotifications": False,
                "stateTransitionHistory": False,
                "extensions": [
                    {
                        "uri": RECEIPT_EXTENSION,
                        "description": "Read-only lookup by metadata.ralfMessageId",
                        "required": False,
                    }
                ],
            },
            "defaultInputModes": ["text/plain", "application/json"],
            "defaultOutputModes": ["application/json"],
            "skills": [
                {
                    "id": "run",
                    "name": name,
                    "description": description,
                    "tags": ["native-run", "polling"],
                }
            ],
            "securitySchemes": {"hostBearer": {"type": "http", "scheme": "bearer"}},
            "security": [{"hostBearer": []}],
            "supportsAuthenticatedExtendedCard": False,
        }
        if enable_user_input:
            self._card["capabilities"]["extensions"].append(
                {
                    "uri": USER_INPUT_EXTENSION,
                    "description": "Explicit original pending input reply via metadata.ralfInput",
                    "required": False,
                }
            )
        if enable_run_events:
            from .a2a_events import EXTENSION

            self._card["capabilities"]["extensions"].append(
                {
                    "uri": EXTENSION,
                    "description": "Read-only tasks/events cursor pages",
                    "required": False,
                }
            )
        if enable_run_event_stream:
            from .a2a_event_stream import EXTENSION as STREAM_EXTENSION

            self._event_stream_path = urlsplit(self._url).path.rstrip("/") + "/events"
            self._card["capabilities"]["extensions"].append(
                {
                    "uri": STREAM_EXTENSION,
                    "description": "Read-only HTTP Server-Sent Events for an original Run",
                    "required": False,
                    "params": {"path": self._event_stream_path},
                }
            )
        if enable_run_controls:
            from .a2a_controls import EXTENSION, TARGET_EXTENSION

            self._card["capabilities"]["extensions"].extend(
                [
                    {
                        "uri": EXTENSION,
                        "description": "Original Run controls; resume needs host recovery wakeup",
                        "required": False,
                    },
                    {
                        "uri": TARGET_EXTENSION,
                        "description": "Read-only original approval and reconciliation owners",
                        "required": False,
                    },
                ]
            )
        if self._interaction_enabled:
            from .a2a_interaction import EXTENSION

            self._card["capabilities"]["extensions"].append(
                {
                    "uri": EXTENSION,
                    "description": "Original input, approval and reconciliation targets",
                    "required": False,
                }
            )
        if enable_parent_completion:
            from .a2a_parent_completion import EXTENSION

            self._card["capabilities"]["extensions"].append(
                {
                    "uri": EXTENSION,
                    "description": "Read-only parent completion revisions and verdicts",
                    "required": False,
                }
            )
        if enable_failure_trace:
            from .a2a_failure_trace import EXTENSION

            self._card["capabilities"]["extensions"].append(
                {
                    "uri": EXTENSION,
                    "description": "Read-only original Task failure paths",
                    "required": False,
                }
            )
        if enable_workflow_progress:
            from .a2a_workflow_progress import EXTENSION

            self._card["capabilities"]["extensions"].append(
                {
                    "uri": EXTENSION,
                    "description": "Read-only original Workflow node progress",
                    "required": False,
                }
            )
        if enable_node_checkpoints:
            from .a2a_node_checkpoints import EXTENSION

            self._card["capabilities"]["extensions"].append(
                {
                    "uri": EXTENSION,
                    "description": "Read-only retained Workflow node adoption checkpoints",
                    "required": False,
                }
            )
        if enable_plan_revision or enable_plan_patches:
            from .a2a_plan_controls import EXTENSION

            self._card["capabilities"]["extensions"].append(
                {
                    "uri": EXTENSION,
                    "description": "Original DAG revisions and pending-node patches",
                    "required": False,
                    "params": {"read": enable_plan_revision, "patch": enable_plan_patches},
                }
            )
        if self._run_tree_authority_locator is not None:
            from .a2a_tree_events import EXTENSION

            self._card["capabilities"]["extensions"].append(
                {
                    "uri": EXTENSION,
                    "description": "Read-only tasks/treeEvents pages of original Run events",
                    "required": False,
                }
            )
        if enable_image_input:
            from .a2a_vision import card_extension

            extension = card_extension(self._max_request)
            self._card["defaultInputModes"].extend(extension["params"]["mimeTypes"])
            self._card["capabilities"]["extensions"].append(extension)

    def agent_card(self):
        return copy.deepcopy(self._card)

    def _engine(self, scope):
        engine = self._engine_for_scope(scope)
        if getattr(engine, "scope", None) != scope:
            raise AuthorizationDenied("Trusted engine Scope mismatch")
        controls = TaskControlBridge(engine, scope)
        if self._user_input_enabled:
            controls.require_input_discovery(composite=self._composite)
        return controls

    async def _task_snapshot(self, engine, snapshot):
        task = self._snapshot(snapshot)
        if self._user_input_enabled:
            inputs = await engine.pending_inputs(snapshot.run_id)
            engine.verify()
            pending = [item for item in snapshot.pending if item.get("kind") != "input"]
            pending.extend(
                {**question, "ownerTaskId": question["owner"]["run_id"]} for question in inputs
            )
            if pending:
                task["metadata"]["ralf"]["pending"] = pending
            else:
                task["metadata"]["ralf"].pop("pending", None)
        return _task(task)

    async def _native_task(self, controls, task, history_length, *, response_overhead):
        if self._task_contexts_enabled:
            from .a2a_context import decorate

            task = await decorate(
                controls, task, 0 if self._native_input_replies_enabled else history_length
            )
        if self._native_input_replies_enabled and history_length:
            from .a2a_v1 import task as wire_task

            presentation = wire_task(task, include_question=True)
            base_size = len(canonical(presentation).encode("utf-8"))
            remaining = self._max_response - base_size - response_overhead - len(',"history":')
            if remaining >= 2:
                history = await controls.task_messages(
                    task["id"], task["contextId"], limit=history_length, max_bytes=remaining
                )
                if history:
                    task["history"] = history
        return task

    @staticmethod
    def _snapshot(snapshot):
        try:
            state = _NATIVE_STATES[snapshot.state]
        except (KeyError, AttributeError) as exc:
            raise A2AError("Native Run returned an unsupported state") from exc
        task = {
            "kind": "task",
            "id": snapshot.run_id,
            "contextId": snapshot.run_id,
            "status": {"state": state},
            "metadata": {
                "ralf": {
                    "state": snapshot.state,
                    "stateRevision": snapshot.state_revision,
                    "consistency": snapshot.consistency,
                }
            },
        }
        if snapshot.pending:
            task["metadata"]["ralf"]["pending"] = list(snapshot.pending)
        if snapshot.error:
            # Only the engine's typed code crosses the boundary.
            task["metadata"]["ralf"]["error"] = {"code": snapshot.error.get("code", "run_failed")}
        if state == "completed":
            task["artifacts"] = [
                {
                    "artifactId": snapshot.run_id + ":result",
                    "parts": [{"kind": "data", "data": {"result": snapshot.result}}],
                }
            ]
        return _task(task)

    def _message(self, params, *, streaming=False, contextual=False, native_reply=False):
        if set(params) - {"message", "configuration", "metadata"} or not isinstance(
            params.get("message"), dict
        ):
            raise ValidationError("Invalid message/send parameters")
        message = params["message"]
        if (
            set(message) - {"kind", "role", "messageId", "parts", "metadata", "contextId", "taskId"}
            or message.get("kind") != "message"
            or message.get("role") != "user"
        ):
            raise ValidationError("Invalid A2A user Message")
        replies = (
            self._user_input_enabled
            and type(message.get("metadata")) is dict
            and "ralfInput" in message["metadata"]
        )
        continuation = "taskId" in message or "contextId" in message and not contextual
        if continuation and not (replies or native_reply and "taskId" in message):
            raise _RPCError(-32004, "Task continuation is unsupported")
        _text(message.get("messageId"), "Message identity")
        if not isinstance(message.get("parts"), list) or not 1 <= len(message["parts"]) <= 64:
            raise ValidationError("A2A Message requires bounded parts")
        vision = None
        if self._image_input_enabled and any(
            type(part) is dict and part.get("kind") == "file" for part in message["parts"]
        ):
            from .a2a_vision import parse_input

            vision = parse_input(params, message)
        else:
            for part in message["parts"]:
                _part(part)
        for owner in (message, params):
            if "metadata" in owner and not isinstance(owner["metadata"], dict):
                raise ValidationError("Message metadata requires an object")
        config = params.get("configuration", {})
        if not isinstance(config, dict) or set(config) - {
            "blocking",
            "acceptedOutputModes",
            "historyLength",
            "pushNotificationConfig",
        }:
            raise ValidationError("Invalid A2A send configuration")
        if "pushNotificationConfig" in config:
            raise _RPCError(-32003, "Push notifications are unsupported")
        if "blocking" in config and type(config["blocking"]) is not bool:
            raise ValidationError("Blocking must be a boolean")
        if config.get("blocking") and not streaming:
            raise _RPCError(-32004, "Only polling submissions are supported")
        if "historyLength" in config and config["historyLength"] != 0:
            raise _RPCError(-32004, "Task history is unsupported")
        if "acceptedOutputModes" in config and config["acceptedOutputModes"] != [
            "application/json"
        ]:
            raise _RPCError(-32005, "Requested output modes are unsupported")
        _json(params)
        if replies and "taskId" in message:
            if not contextual:
                self._input_message(message)
        elif type(message.get("metadata")) is dict and "ralfInput" in message["metadata"]:
            raise ValidationError("User input reply requires its original Task identity")
        return message, vision

    @staticmethod
    def _input_message(message, *, context_id=None):
        from .user_input import input_reply_payload

        _text(message.get("taskId"), "Original input Task identity")
        if "contextId" in message and message["contextId"] != (context_id or message["taskId"]):
            raise ValidationError("User input context differs from its original Task")
        target = message["metadata"]["ralfInput"]
        parts = message["parts"]
        if (
            type(target) is not dict
            or set(target) - {"pendingId", "targetDigest", "expectedStateRevision"}
            or {"pendingId", "targetDigest"} - set(target)
            or len(parts) != 1
            or set(parts[0]) != {"kind", "data"}
            or parts[0]["kind"] != "data"
            or type(parts[0]["data"]) is not dict
            or set(parts[0]["data"]) != {"value"}
        ):
            raise ValidationError("User input reply requires exact target metadata and JSON value")
        return input_reply_payload(
            message["taskId"],
            target["pendingId"],
            target["targetDigest"],
            parts[0]["data"]["value"],
            expected_state_revision=target.get("expectedStateRevision"),
        )

    async def _input_reply(self, scope, engine, params, message, *, contextual=False):
        context_id = None
        if contextual and "contextId" in message:
            from .a2a_context import observe_turn

            _text(message["taskId"], "Original input Task identity")
            original = await observe_turn(engine, message["taskId"])
            if original is not None:
                context_id = original[2].get("contextId", message["taskId"])
        payload = self._input_message(message, context_id=context_id)
        envelope = MessageEnvelope(message["messageId"], "a2a:user-input", params)
        previous = await call_inbox(self._inbox, "accept", scope, envelope)
        if previous is None:
            receipt = await engine.send_input(
                payload["run_id"],
                payload["pending_id"],
                payload["digest"],
                payload["value"],
                command_id=message["messageId"],
                expected_state_revision=payload.get("expected_state_revision"),
            )
            previous = {"run_id": payload["run_id"], "receipt": asdict(receipt)}
            await call_inbox(self._inbox, "complete", scope, envelope, previous)
        if self._wakeup is not None and previous["receipt"]["apply_state"] == "applied":
            engine.verify()
            if (
                await _completed(await self._wakeup(scope, previous["run_id"]), "A2A wakeup")
                is not None
            ):
                raise ValidationError("A2A wakeup must finish to None")
        task = await self._task_snapshot(engine, await engine.status(previous["run_id"]))
        task["metadata"]["ralf"]["inputReceipt"] = previous["receipt"]
        return _task(task)

    async def _wake_applied_control(self, scope, engine, task_id, receipt):
        if (
            self._wakeup is not None
            and receipt["apply_state"] == "applied"
            and not receipt["outcome"].get("rejected")
        ):
            engine.verify()
            completed = await _completed(await self._wakeup(scope, task_id), "A2A wakeup")
            if completed is not None:
                raise ValidationError("A2A wakeup must finish to None")
            engine.verify()

    async def _rpc(self, scope, method, params, request_id, *, controls=None, native=False):
        if not isinstance(params, dict):
            raise ValidationError("RPC parameters require an object")
        engine = self._engine(scope) if controls is None else controls
        if native and method in PUSH_METHODS:
            if self._task_push is None:
                raise _RPCError(-32003, "Push notifications are unsupported")
            return await self._task_push.request(
                engine, method, params, locator=self._run_tree_authority_locator
            )
        if native and method == NATIVE_RECEIPT_METHOD:
            from .a2a_receipts import lookup

            run_id = await lookup(self, engine, scope, params)
            return await self._task_snapshot(engine, await engine.status(run_id))
        if native and method == "tasks/list":
            from .a2a_task_list import list_page

            if not self._task_listing_enabled:
                raise _RPCError(-32004, "Task listing is unsupported")
            return await list_page(self, engine, params, request_id)
        if method == PLAN_REVISION_METHOD and self._plan_revision_enabled:
            from .a2a_plan_controls import read_revision

            return await read_revision(engine, params)
        if method == PATCH_PLAN_METHOD and self._plan_patches_enabled:
            from .a2a_plan_controls import apply_patch

            result = await apply_patch(engine, params)
            await self._wake_applied_control(scope, engine, params["id"], result["receipt"])
            return result
        if method == NODE_CHECKPOINT_METHOD and self._node_checkpoints_enabled:
            from .a2a_node_checkpoints import read_checkpoint

            return await read_checkpoint(engine, params)
        if method == WORKFLOW_PROGRESS_METHOD and self._workflow_progress_enabled:
            from .a2a_workflow_progress import progress_request

            task_id = progress_request(params)["id"]
            value = await engine.workflow_progress(task_id)
            return {"taskId": task_id, "progress": None if value is None else value.to_dict()}
        if method == FAILURE_TRACE_METHOD and self._failure_trace_enabled:
            from .a2a_failure_trace import task_failure_trace

            return await task_failure_trace(engine, params)
        if method == PARENT_COMPLETION_METHOD and self._parent_completion_enabled:
            from .a2a_parent_completion import inspection_request

            task_id = inspection_request(params)["id"]
            value = await engine.parent_completion(task_id)
            return {"taskId": task_id, "inspection": None if value is None else value.to_dict()}
        if method == INTERACTION_METHOD and self._interaction_enabled:
            from .a2a_interaction import interaction

            return await interaction(engine, params, composite=self._composite)
        if method == "tasks/pendingControls" and self._run_controls_enabled:
            from .a2a_controls import control_targets

            return await control_targets(engine, params, composite=self._composite)
        if (
            method in {"tasks/approve", "tasks/reconcile", "tasks/resume"}
            and self._run_controls_enabled
        ):
            from .a2a_controls import apply_control, control_request

            control_request(method, params)
            if method == "tasks/resume":
                if self._recovery_wakeup is None:
                    raise _RPCError(-32004, "Host recovery wakeup is not configured")
                await engine.status(params["id"])
                engine.verify()
                completed = await _completed(
                    await self._recovery_wakeup(scope, params["id"]), "A2A recovery wakeup"
                )
                if completed is not None:
                    raise ValidationError("Recovery wakeup must finish to None")
                engine.verify()
                task = await self._task_snapshot(engine, await engine.status(params["id"]))
                task["metadata"]["ralf"]["recoveryHint"] = {"accepted": True, "durable": False}
                return _task(task)
            result = await apply_control(engine, method, params)
            await self._wake_applied_control(scope, engine, params["id"], result["receipt"])
            return result
        if method == TREE_EVENTS_METHOD and self._run_tree_authority_locator is not None:
            from .a2a_tree_events import tree_page

            return await tree_page(
                engine,
                params,
                locator=self._run_tree_authority_locator,
                max_bytes=self._max_response,
                request_id=request_id,
            )
        if method == "tasks/events" and self._run_events_enabled:
            from .a2a_events import event_page

            return await event_page(
                engine, params, max_bytes=self._max_response, request_id=request_id
            )
        streaming_submission = method == "message/stream" and self._task_streaming_enabled
        if method == "message/send" or streaming_submission:
            contextual = native and self._task_contexts_enabled
            if self._user_input_enabled:
                engine.require_user_input_controls()
            push_payload = None
            configuration = params.get("configuration")
            if native and self._task_push is not None and isinstance(configuration, dict):
                if "pushNotificationConfig" in configuration:
                    push_payload = configuration["pushNotificationConfig"]
                    if type(push_payload) is not dict:
                        raise ValidationError("Push notification configuration must be an object")
                    params = {
                        **params,
                        "configuration": {
                            k: v for k, v in configuration.items() if k != "pushNotificationConfig"
                        },
                    }
            message, vision = self._message(
                params,
                streaming=streaming_submission,
                contextual=contextual,
                native_reply=native and self._native_input_replies_enabled,
            )
            push = None
            admission = params
            if push_payload is not None:
                if (
                    "taskId" in message
                    or push_payload.get("taskId", "") != ""
                    or push_payload.get("tenant", "") != ""
                ):
                    raise ValidationError("Inline push configuration requires a new Task")
                push = self._task_push.prepare(
                    scope,
                    {k: v for k, v in push_payload.items() if k not in {"taskId", "tenant"}},
                    default_id="push-" + digest(message["messageId"])[:32],
                )
                self._task_push.require_event_source(
                    engine, locator=self._run_tree_authority_locator
                )
                admission = {**params, "_relfPush": push.identity}
            if "taskId" in message:
                if (
                    native
                    and self._native_input_replies_enabled
                    and "ralfInput" not in message.get("metadata", {})
                ):
                    from .a2a_native_input import reply

                    return await reply(self, engine, scope, params, message, contextual=contextual)
                return await self._input_reply(
                    scope, engine, params, message, contextual=contextual
                )
            ref = None
            if contextual and "contextId" in message:
                from .a2a_context import context_ref

                ref = await context_ref(engine, message["contextId"])
            if vision is None:
                envelope = MessageEnvelope(message["messageId"], "a2a:submissions", admission)
                task_input = {"a2a": params}
                previous = await call_inbox(self._inbox, "accept", scope, envelope)
            else:
                from .a2a_receipts import accept_image

                envelope, previous = await accept_image(
                    self, engine, scope, message["messageId"], admission, vision
                )
                task_input = vision
            if previous is None:
                if contextual and vision is None:
                    from .a2a_context import admit

                    try:
                        previous = await admit(self, engine, message, task_input, ref)
                    except SessionBusy:
                        previous = {"rejection": "busy"}
                    except SessionBindingMismatch:
                        previous = {"rejection": "binding"}
                else:
                    handle = await engine.submit(
                        self._spec,
                        task_input,
                        command_id=message["messageId"],
                        budget=self._budget,
                    )
                    previous = {"run_id": handle.run_id}
                await call_inbox(self._inbox, "complete", scope, envelope, previous)
            if "rejection" in previous:
                from .a2a_context import replay_rejection

                replay_rejection(previous)
            if push is not None:
                engine.verify()
                await self._task_push.register(
                    scope,
                    previous["run_id"],
                    push,
                    controls=engine,
                    locator=self._run_tree_authority_locator,
                )
            if self._wakeup is not None:
                engine.verify()
                completed = await _completed(
                    await self._wakeup(scope, previous["run_id"]), "A2A wakeup"
                )
                if completed is not None:
                    raise ValidationError("A2A wakeup must finish to None")
            return await self._task_snapshot(engine, await engine.status(previous["run_id"]))
        if method not in {"tasks/get", "tasks/cancel"}:
            raise _RPCError(-32601, "Method not found")
        allowed = (
            {"id", "metadata", "historyLength"} if method == "tasks/get" else {"id", "metadata"}
        )
        if set(params) - allowed:
            raise ValidationError("Invalid Task parameters")
        _text(params.get("id"), "Task identity")
        if params.get("historyLength", 0) != 0:
            raise _RPCError(-32004, "Task history is unsupported")
        metadata = params.get("metadata", {})
        if not isinstance(metadata, dict):
            raise ValidationError("Task metadata requires an object")
        task_id = params["id"]
        if "ralfMessageId" in metadata:
            if method != "tasks/get":
                raise ValidationError("Message receipt lookup is read-only")
            _text(metadata["ralfMessageId"], "Message identity")
            receipt = await call_inbox(self._inbox, "result", scope, metadata["ralfMessageId"])
            if receipt is None or "run_id" not in receipt:
                raise NotFound("No durable message receipt")
            task_id = receipt["run_id"]
        snapshot = await engine.status(task_id)
        if method == "tasks/cancel":
            if native and snapshot.state == "cancelled":
                return await self._task_snapshot(engine, snapshot)
            if snapshot.state in {"succeeded", "failed", "cancelled"}:
                raise _RPCError(-32002, "Task cannot be canceled")
            command = metadata.get("ralfCommandId")
            if command is None:
                identity = {"task": task_id} if native else {"id": request_id, "task": task_id}
                command = "a2a-cancel:" + digest(identity)
            _text(command, "Cancellation command identity")
            receipt = await engine.cancel(task_id, command_id=command)
            if receipt.apply_state == "rejected" or receipt.outcome.get("rejected"):
                raise _RPCError(-32002, "Task cannot be canceled")
            snapshot = await engine.status(task_id)
        return await self._task_snapshot(engine, snapshot)

    async def _reply(self, send, status, value):
        encoded = canonical(value).encode("utf-8")
        if len(encoded) > self._max_response:
            status = 200
            encoded = canonical(_response_limit_error(value.get("id"))).encode("utf-8")
            if len(encoded) > self._max_response:
                encoded = canonical(_response_limit_error(None)).encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"cache-control", b"no-store"),
                ],
            }
        )
        await send({"type": "http.response.body", "body": encoded})

    async def __call__(self, scope, receive, send):
        if scope["type"] == "lifespan":
            while True:
                event = await receive()
                if event["type"] == "lifespan.startup":
                    await send({"type": "lifespan.startup.complete"})
                elif event["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        if scope["type"] != "http":
            return
        headers = {
            key.decode("latin1").lower(): value.decode("latin1")
            for key, value in scope.get("headers", [])
        }
        version = headers.get("a2a-version", "")
        if scope["method"] == "GET" and scope["path"] == "/.well-known/agent-card.json":
            card = self.agent_card()
            if (self._v1_jsonrpc_enabled or self._rest_url is not None) and version:
                from . import a2a_v1

                try:
                    native = a2a_v1.select_version(version)
                except _RPCError:
                    # Discovery describes available versions for an unsupported client.
                    native = True
                if native:
                    card = a2a_v1.agent_card(
                        card,
                        native_receipts=self._native_receipts_enabled,
                        managed_context=self._task_contexts_enabled,
                        jsonrpc_v1=self._v1_jsonrpc_enabled,
                        rest_url=self._rest_url,
                        push_notifications=self._task_push is not None,
                    )
            await self._reply(send, 200, card)
            return
        if scope["method"] == "GET" and scope["path"] == self._event_stream_path:
            from .a2a_event_stream import serve_event_stream

            await serve_event_stream(self, scope, receive, send)
            return
        endpoint_path = urlsplit(self._url).path or "/"
        rest_operation = None
        if self._rest_path is not None:
            from . import a2a_rest

            rest_operation = a2a_rest.route(self._rest_path, scope["path"], scope["method"])
        if rest_operation is None and (scope["method"] != "POST" or scope["path"] != endpoint_path):
            await self._reply(send, 404, {"error": "not_found"})
            return
        request_id = None
        trusted, method, task_id, message_id = None, None, None, None
        command_id = None
        stream_reply = False
        outcome = "internal_error"
        try:
            async with asyncio.timeout(self._timeout) as request_timeout:
                trusted = await self._authenticate(headers)
                if not isinstance(trusted, Scope):
                    raise AuthorizationDenied("Authentication did not bind Scope")
                body = bytearray()
                while True:
                    event = await receive()
                    if event["type"] == "http.disconnect":
                        outcome = "disconnected"
                        return
                    if event["type"] != "http.request":
                        raise ValidationError("Invalid HTTP request event")
                    body.extend(event.get("body", b""))
                    if len(body) > self._max_request:
                        raise _RPCError(-32600, "Request exceeds configured limit")
                    if not event.get("more_body", False):
                        break
                if rest_operation is not None:
                    method, params = a2a_rest.request(
                        rest_operation,
                        scope["method"],
                        scope.get("query_string", b""),
                        body,
                        headers,
                        self._max_request,
                    )
                else:
                    request_id, method, params = self._rpc_request(body)
                if self._audit is not None and isinstance(params, dict):
                    task_id = params.get("id") if type(params.get("id")) is str else None
                    command_id = params.get("commandId")
                    metadata = params.get("metadata", {})
                    if command_id is None and isinstance(metadata, dict):
                        command_id = metadata.get("ralfCommandId")
                    if type(command_id) is not str:
                        command_id = None
                    message = params.get("message", {})
                    if isinstance(message, dict):
                        message_id = message.get("messageId")
                        if type(message_id) is not str:
                            message_id = None
                native, blocking, project, history_length = False, False, None, 0
                if self._v1_jsonrpc_enabled or rest_operation is not None:
                    from . import a2a_v1

                    native = rest_operation is not None or a2a_v1.select_version(version)
                    if native:
                        if method == NATIVE_RECEIPT_METHOD:
                            extensions = enabled_extensions(headers.get("a2a-extensions", ""))
                            if not self._native_receipts_enabled:
                                raise _RPCError(-32601, "Method not found")
                            if NATIVE_RECEIPT_EXTENSION not in extensions:
                                raise _RPCError(-32008, "Select the native receipt extension")
                            if (
                                self._audit is not None
                                and isinstance(params, dict)
                                and type(params.get("messageId")) is str
                            ):
                                message_id = params["messageId"]
                        stream_reply = method in a2a_v1.STREAM_METHODS
                        if stream_reply and not self._task_streaming_enabled:
                            raise _RPCError(-32004, "Task streaming is unsupported")
                        method, params, blocking = a2a_v1.request(
                            method, params, push_enabled=self._task_push is not None
                        )
                        project = partial(
                            a2a_v1.stream_result,
                            include_question=self._native_input_replies_enabled,
                        )
                        if self._task_contexts_enabled or self._native_input_replies_enabled:
                            from .a2a_context import history_request

                            params, history_length = history_request(method, params)
                if not native:
                    stream_reply = self._task_streaming_enabled and method in {
                        "message/stream",
                        "tasks/resubscribe",
                    }
                if stream_reply:
                    from .a2a_task_stream import prepare_cycle, serve_cycle

                    framing = {"frame": a2a_rest.sse_frame} if rest_operation is not None else {}
                    engine, task, first_frame = await prepare_cycle(
                        self,
                        trusted,
                        method,
                        params,
                        request_id,
                        project=project,
                        history_length=history_length,
                        **framing,
                    )
                    task_id = task["id"]
                    expires_at = request_timeout.when()
                    if asyncio.get_running_loop().time() >= expires_at:
                        raise TimeoutError
                    request_timeout.reschedule(None)
                    outcome = await serve_cycle(
                        self,
                        engine,
                        task,
                        first_frame,
                        request_id,
                        expires_at,
                        receive,
                        send,
                        project=project,
                        stop_on_interruption=rest_operation is not None,
                        **framing,
                    )
                    return
                if native:
                    from .a2a_task_stream import observe_completion

                    engine = self._engine(trusted)
                    result = await self._rpc(
                        trusted, method, params, request_id, controls=engine, native=True
                    )
                    if method in PUSH_METHODS:
                        task_id = params["taskId"]
                    elif method != "tasks/list":
                        task_id = result["id"]
                        if blocking:
                            result = await observe_completion(self, engine, result, receive)
                            if result is None:
                                outcome = "disconnected"
                                return
                        if history_length:
                            empty = {"task": None} if method == "message/send" else None
                            envelope = (
                                {"jsonrpc": "2.0", "id": request_id, "result": empty}
                                if rest_operation is None
                                else empty
                            )
                            response_overhead = len(canonical(envelope).encode("utf-8")) - len(
                                "null"
                            )
                        else:
                            response_overhead = 0
                        result = await self._native_task(
                            engine, result, history_length, response_overhead=response_overhead
                        )
                        result = a2a_v1.task(
                            result, include_question=self._native_input_replies_enabled
                        )
                        if method == "message/send":
                            result = {"task": result}
                        elif method == NATIVE_RECEIPT_METHOD:
                            result = {"messageId": params["messageId"], "task": result}
                else:
                    result = await self._rpc(trusted, method, params, request_id)
                if self._audit is not None and isinstance(result, dict):
                    resolved_task = result.get("id", result.get("taskId"))
                    if type(resolved_task) is str:
                        task_id = resolved_task
                    receipt = result.get("receipt")
                    if isinstance(receipt, dict) and type(receipt.get("command_id")) is str:
                        command_id = receipt["command_id"]
                response = {"jsonrpc": "2.0", "id": request_id, "result": result}
                outcome = "rpc_ok"
        except AuthorizationDenied:
            outcome = "unauthorized"
            if rest_operation is not None:
                await a2a_rest.reply(send, {}, self._max_response, outcome=outcome)
            else:
                await self._reply(send, 401, {"error": "unauthorized"})
            return
        except _RPCError as exc:
            outcome = "invalid_request" if exc.code in {-32700, -32600, -32602} else "rpc_error"
            response = {
                "jsonrpc": "2.0",
                "id": request_id,
                "error": {"code": exc.code, "message": exc.message},
            }
        except NotFound:
            outcome = "not_found"
            response = {
                "jsonrpc": "2.0",
                "id": request_id,
                "error": {"code": -32001, "message": "Task not found"},
            }
        except (ValidationError, IdempotencyConflict):
            outcome = "invalid_request"
            response = {
                "jsonrpc": "2.0",
                "id": request_id,
                "error": {
                    "code": -32602,
                    "message": "Invalid parameters or message identity conflict",
                },
            }
        except asyncio.CancelledError:
            outcome = "cancelled"
            raise
        except Exception as exc:
            if isinstance(exc, TimeoutError):
                outcome = "timeout"
            response = {
                "jsonrpc": "2.0",
                "id": request_id,
                "error": {"code": -32603, "message": "Internal error"},
            }
        finally:
            if self._audit is not None:
                self._audit.record(
                    scope=trusted,
                    method=method,
                    outcome=outcome,
                    request_id=request_id,
                    task_id=task_id,
                    message_id=message_id,
                    command_id=command_id,
                )
        if rest_operation is not None:
            await a2a_rest.reply(send, response, self._max_response, outcome=outcome)
        elif stream_reply:
            from .a2a_task_stream import reply_error

            await reply_error(send, response, self._max_response)
        else:
            await self._reply(send, 200, response)

    def _rpc_request(self, body):
        try:
            request = _loads(body)
        except Exception as exc:
            raise _RPCError(-32700, "Parse error") from exc
        if (
            not isinstance(request, dict)
            or set(request) - {"jsonrpc", "id", "method", "params"}
            or request.get("jsonrpc") != "2.0"
            or type(request.get("id")) not in (str, int)
            or not isinstance(request.get("method"), str)
        ):
            raise _RPCError(-32600, "Invalid request")
        if (
            len(canonical(_response_limit_error(request["id"])).encode("utf-8"))
            > self._max_response
        ):
            raise _RPCError(-32600, "Request identity exceeds response limit")
        return request["id"], request["method"], request.get("params", {})


class A2AClient:
    def __init__(
        self,
        url,
        *,
        client=None,
        owns_client=False,
        protocol_version=PROTOCOL_VERSION,
        transport="jsonrpc",
        native_receipts=False,
        headers=None,
        timeout=10,
        max_response_bytes=262144,
    ):  # noqa: ASYNC109
        if type(protocol_version) is not str or protocol_version not in {
            "0.3",
            PROTOCOL_VERSION,
            "1.0",
        }:
            raise ValidationError("A2A protocol version must be 0.3 or 1.0")
        self._native_protocol = protocol_version == "1.0"
        if type(transport) is not str or transport not in ("jsonrpc", "rest"):
            raise ValidationError("A2A transport must be jsonrpc or rest")
        self._rest = transport == "rest"
        if self._rest and (not self._native_protocol or native_receipts):
            raise ValidationError("A2A REST requires version 1.0 and standard Task operations")
        if type(native_receipts) is not bool or native_receipts and not self._native_protocol:
            raise ValidationError("Native receipts require A2A 1.0")
        self._native_receipts = native_receipts
        self._url = _url(url)
        if self._rest and any(ord(char) <= 32 or ord(char) == 127 for char in self._url):
            raise ValidationError("A2A REST URL must not contain spaces or control characters")
        self._timeout = _timeout(timeout)
        _integer(max_response_bytes, "Response byte limit", 1024, 262144)
        if type(owns_client) is not bool:
            raise ValidationError("HTTP client ownership must be a boolean")
        if client is None:
            client, owns_client = (
                httpx.AsyncClient(timeout=self._timeout, follow_redirects=False),
                True,
            )
        if not is_async_callable(getattr(client, "send", None)) or not is_sync_callable(
            getattr(client, "build_request", None)
        ):
            raise ValidationError("A2A requires a native async HTTP client")
        if owns_client and not is_async_callable(getattr(client, "aclose", None)):
            raise ValidationError("Owned HTTP client requires async aclose")
        if headers is not None and (
            not isinstance(headers, dict)
            or any(not isinstance(k, str) or not isinstance(v, str) for k, v in headers.items())
        ):
            raise ValidationError("HTTP headers require a host-owned text mapping")
        self._client, self._owns_client = client, owns_client
        self._headers = dict(headers or {})
        self._max_response = max_response_bytes
        self._next_id = 0
        self._closed = False
        self._close_lock = asyncio.Lock()
        self._closing = False
        self._event_streams = set()

    @property
    def url(self):
        return self._url

    @property
    def identity(self):
        return {
            "kind": "a2a-client",
            "protocolVersion": "1.0" if self._native_protocol else PROTOCOL_VERSION,
            "url": self.url,
            **({"protocolBinding": "HTTP+JSON"} if self._rest else {}),
            **({"receiptExtension": NATIVE_RECEIPT_EXTENSION} if self._native_receipts else {}),
        }

    def _version_headers(self, native, *, native_receipt=False):
        if not self._native_protocol:
            return self._headers
        headers = httpx.Headers(self._headers)
        headers["A2A-Version"] = "1.0" if native else "0.3"
        if native_receipt:
            extensions = enabled_extensions(headers.get("A2A-Extensions", ""))
            if NATIVE_RECEIPT_EXTENSION not in extensions:
                extensions.append(NATIVE_RECEIPT_EXTENSION)
            headers["A2A-Extensions"] = ", ".join(extensions)
        return headers

    def _wire_request(self, method, params):
        if method == NATIVE_RECEIPT_METHOD and not self._native_receipts:
            raise ValidationError("Native receipt lookup requires its selected extension")
        if self._native_protocol:
            from .a2a_v1_client import wire_request

            return wire_request(method, params)
        if method == "tasks/list":
            raise ValidationError("Task listing requires A2A 1.0")
        return method, params, False

    async def _request(self, method, url, payload=None, *, native=False, native_receipt=False):
        if self._closed:
            raise A2AError("A2A client is closed")
        response = None
        try:
            async with asyncio.timeout(self._timeout):
                if self._rest:
                    from .a2a_rest_client import build_request, read_json

                    request = build_request(self, method, url, payload)
                else:
                    request = self._client.build_request(
                        method,
                        url,
                        json=payload,
                        headers=self._version_headers(native, native_receipt=native_receipt),
                        timeout=self._timeout,
                    )
                response = await self._client.send(request, stream=True, follow_redirects=False)
                if self._rest:
                    if method == "DELETE" and response.status_code == 204:
                        return {}
                    return await read_json(response, self._max_response)
                if response.status_code != 200:
                    raise A2AError("A2A HTTP request failed")
                content = bytearray()
                async for chunk in response.aiter_bytes():
                    content.extend(chunk)
                    if len(content) > self._max_response:
                        raise A2AError("A2A response exceeds its byte limit")
                return _loads(content)
        except A2AError:
            raise
        except Exception as exc:
            raise A2AError(
                "A2A transport or response failed; submission outcome may be unknown"
            ) from exc
        finally:
            if response is not None:
                try:
                    async with asyncio.timeout(self._timeout):
                        await response.aclose()
                except Exception:
                    pass

    async def discover(self):
        parsed = urlsplit(self.url)
        url = urlunsplit((parsed.scheme, parsed.netloc, "/.well-known/agent-card.json", "", ""))
        card = await self._request("GET", url, native=self._native_protocol)
        if self._native_protocol:
            from .a2a_v1_client import agent_card

            return agent_card(card, self.url, binding="HTTP+JSON" if self._rest else "JSONRPC")
        return _agent_card(card, self.url)

    async def rpc(self, method, params):
        if (
            method
            not in {
                "message/send",
                "tasks/get",
                "tasks/list",
                "tasks/cancel",
                "tasks/events",
                "tasks/approve",
                "tasks/reconcile",
                "tasks/resume",
                "tasks/pendingControls",
                PARENT_COMPLETION_METHOD,
                FAILURE_TRACE_METHOD,
                WORKFLOW_PROGRESS_METHOD,
                NODE_CHECKPOINT_METHOD,
                PLAN_REVISION_METHOD,
                PATCH_PLAN_METHOD,
                TREE_EVENTS_METHOD,
                INTERACTION_METHOD,
                NATIVE_RECEIPT_METHOD,
            }
            | PUSH_METHODS
        ):
            raise ValidationError("Unsupported A2A polling method")
        if method in PUSH_METHODS and not self._native_protocol:
            raise ValidationError("Push notifications require A2A 1.0")
        if method == PLAN_REVISION_METHOD:
            from .a2a_plan_controls import revision_request

            revision_request(params)
        elif method == PATCH_PLAN_METHOD:
            from .a2a_plan_controls import patch_request

            patch_request(params)
        elif method == NODE_CHECKPOINT_METHOD:
            from .a2a_node_checkpoints import checkpoint_request

            checkpoint_request(params)
        _json(params)
        wire_method, wire, native = self._wire_request(method, params)
        if self._rest:
            from .a2a_rest_client import wire_request
            from .a2a_v1_client import response

            if not native:
                raise ValidationError("Operation has no A2A REST route")
            verb, url, payload = wire_request(self.url, wire_method, wire)
            return response(method, await self._request(verb, url, payload, native=True), params)
        self._next_id += 1
        request_id = self._next_id
        value = await self._request(
            "POST",
            self.url,
            {"jsonrpc": "2.0", "id": request_id, "method": wire_method, "params": wire},
            native=native,
            native_receipt=method == NATIVE_RECEIPT_METHOD,
        )
        if (
            not isinstance(value, dict)
            or value.get("jsonrpc") != "2.0"
            or type(value.get("id")) is not int
            or value["id"] != request_id
            or set(value) not in ({"jsonrpc", "id", "result"}, {"jsonrpc", "id", "error"})
        ):
            raise A2AError("A2A returned an invalid RPC response")
        if "error" in value:
            error = value["error"]
            if (
                not isinstance(error, dict)
                or type(error.get("code")) is not int
                or not isinstance(error.get("message"), str)
            ):
                raise A2AError("A2A returned an invalid RPC error")
            raise A2ARemoteError(error["code"])
        if native:
            from .a2a_v1_client import response

            return response(method, value["result"], params)
        if method in {"tasks/approve", "tasks/reconcile"}:
            from .a2a_controls import validate_control_response

            try:
                return validate_control_response(value["result"], method, params)
            except Exception as exc:
                raise A2AError("A2A returned an invalid Run control receipt") from exc
        if method == "tasks/events":
            from .a2a_events import validate_event_page

            try:
                return validate_event_page(value["result"], params)
            except Exception as exc:
                raise A2AError("A2A returned an invalid event page") from exc
        if method == TREE_EVENTS_METHOD:
            from .a2a_tree_events import decode_page

            try:
                return decode_page(value["result"], params)
            except Exception as exc:
                raise A2AError("A2A returned an invalid Run tree event page") from exc
        if method == INTERACTION_METHOD:
            from .a2a_interaction import validate_interaction

            try:
                return validate_interaction(value["result"], params)
            except ValidationError as exc:
                raise A2AError("A2A returned invalid Run interaction") from exc
        if method == "tasks/pendingControls":
            from .a2a_controls import validate_control_targets

            try:
                return validate_control_targets(value["result"], params)
            except ValidationError as exc:
                raise A2AError("A2A returned invalid Run control targets") from exc
        if method == PARENT_COMPLETION_METHOD:
            from .a2a_parent_completion import inspection_response

            try:
                return inspection_response(value["result"], params)
            except ValidationError as exc:
                raise A2AError("A2A returned invalid parent completion metadata") from exc
        if method == FAILURE_TRACE_METHOD:
            from .a2a_failure_trace import trace_response

            try:
                return trace_response(value["result"], params)
            except ValidationError as exc:
                raise A2AError("A2A returned an invalid failure trace") from exc
        if method == NODE_CHECKPOINT_METHOD:
            from .a2a_node_checkpoints import checkpoint_response

            try:
                return checkpoint_response(value["result"], params)
            except ValidationError as exc:
                raise A2AError("A2A returned an invalid Workflow node checkpoint") from exc
        if method == WORKFLOW_PROGRESS_METHOD:
            from .a2a_workflow_progress import progress_response

            try:
                return progress_response(value["result"], params)
            except ValidationError as exc:
                raise A2AError("A2A returned invalid Workflow progress") from exc
        if method == PLAN_REVISION_METHOD:
            from .a2a_plan_controls import validate_revision_response

            try:
                return validate_revision_response(value["result"], params)
            except (KeyError, ValidationError) as exc:
                raise A2AError("A2A returned an invalid DAG plan revision") from exc
        if method == PATCH_PLAN_METHOD:
            from .a2a_plan_controls import validate_patch_response

            try:
                return validate_patch_response(value["result"], params)
            except (KeyError, ValidationError) as exc:
                raise A2AError("A2A returned an invalid DAG patch receipt") from exc
        return _task(value["result"])

    async def get_events(self, task_id, *, cursor=None, limit=100):
        from .a2a_events import event_request

        return await self.rpc("tasks/events", event_request(task_id, cursor, limit))

    async def get_tree_events(self, task_id, *, scope, after=None, limit=DEFAULT_PAGE_SIZE):
        """Read one page of typed updates from the original scoped Run tree."""
        from .a2a_tree_events import tree_request

        request = tree_request(task_id, after, limit)
        if not isinstance(scope, Scope):
            raise ValidationError("Remote Run tree observation requires a Scope")
        expected = (scope.workspace, scope.principal)
        if after is not None and (after.root.workspace, after.root.principal) != expected:
            raise AuthorizationDenied("Run tree checkpoint belongs to another Scope")
        page = await self.rpc(TREE_EVENTS_METHOD, request)
        if (page.cursor.root.workspace, page.cursor.root.principal) != expected:
            raise AuthorizationDenied("Run tree response belongs to another Scope")
        return page

    def stream_tree_updates(
        self,
        task_id,
        *,
        scope,
        after=None,
        page_size=DEFAULT_PAGE_SIZE,
        follow=True,
        poll_interval=0.1,
        stop_on_control=False,
    ):
        """Follow committed tree pages with an optional pause at actionable controls."""
        from .a2a_tree_events import RemoteRunTreeSubscription

        return RemoteRunTreeSubscription(
            self,
            task_id,
            scope=scope,
            after=after,
            page_size=page_size,
            follow=follow,
            poll_interval=poll_interval,
            stop_on_control=stop_on_control,
        )

    def subscribe_events(self, task_id, *, scope, after=0):
        """Read committed Run envelopes from one resumable HTTP connection."""
        from .a2a_stream_client import RemoteEventSubscription

        if self._rest:
            raise ValidationError("RELF Run event subscriptions require the JSON-RPC endpoint")
        return RemoteEventSubscription(self, task_id, scope=scope, after=after)

    def stream_updates(self, task_id, *, scope, after=0):
        """Project remote facts and incremental updates to AgentStreamEvent."""
        from .stream_updates import AgentStreamSubscription

        return AgentStreamSubscription(self.subscribe_events(task_id, scope=scope, after=after))

    async def get_interaction(self, task_id, *, scope):
        """Read the root's original actionable input and effect control targets."""
        from .a2a_interaction import interaction_request

        if not isinstance(scope, Scope):
            raise ValidationError("Remote Run interaction requires a Scope")
        view = await self.rpc(INTERACTION_METHOD, interaction_request({"id": task_id}))
        if view["scope"] != asdict(scope):
            raise AuthorizationDenied("Run interaction response belongs to another Scope")
        return view

    async def wait_for_control(self, task_id, *, scope, wait_timeout=None, poll_interval=0.1):  # noqa: ASYNC109
        """Poll for original controls or terminal state without waking or cancelling the Run."""
        from .a2a_interaction import wait_for_interaction

        return await wait_for_interaction(
            self, task_id, scope=scope, wait_timeout=wait_timeout, poll_interval=poll_interval
        )

    async def get_pending_controls(self, task_id):
        """Observe original approval and reconciliation identities for a Task."""
        from .a2a_controls import TARGET_METHOD, control_request

        return await self.rpc(TARGET_METHOD, control_request(TARGET_METHOD, {"id": task_id}))

    async def get_parent_completion(self, task_id):
        """Read original parent verification metadata from an opted-in host."""
        from .a2a_parent_completion import inspection_request

        return await self.rpc(PARENT_COMPLETION_METHOD, inspection_request({"id": task_id}))

    async def get_failure_trace(self, task_id):
        """Read original failure paths from a host with this extension enabled."""
        from .a2a_failure_trace import trace_request

        return await self.rpc(FAILURE_TRACE_METHOD, trace_request({"id": task_id}))

    async def get_workflow_progress(self, task_id):
        """Read typed node progress from an opted-in host."""
        from .a2a_workflow_progress import progress_request

        return await self.rpc(WORKFLOW_PROGRESS_METHOD, progress_request({"id": task_id}))

    async def get_node_checkpoint(self, task_id, node_id, *, plan_revision=None):
        """Read the original retained adoption through an opted-in host."""
        params = {"id": task_id, "nodeId": node_id}
        if plan_revision is not None:
            params["planRevision"] = plan_revision
        return await self.rpc(NODE_CHECKPOINT_METHOD, params)

    async def get_plan_revision(self, task_id, *, revision=None):
        """Read a retained topology from the original scoped DAG."""
        params = {"id": task_id, **({"revision": revision} if revision is not None else {})}
        return await self.rpc(PLAN_REVISION_METHOD, params)

    async def patch_plan(self, task_id, proposal, *, expected_plan_revision, command_id):
        """Submit a typed patch against the original DAG revision."""
        from .dag_planning import DAGProposal

        if not isinstance(proposal, DAGProposal):
            raise ValidationError("DAG patch requires a DAGProposal")
        params = {
            "id": task_id,
            "proposal": proposal.to_dict(),
            "expectedPlanRevision": expected_plan_revision,
            "commandId": command_id,
        }
        return await self.rpc(PATCH_PLAN_METHOD, params)

    async def approve_task(self, task_id, action_id, target_digest, *, command_id, approved=True):
        from .a2a_controls import control_request

        params = {
            "id": task_id,
            "actionId": action_id,
            "targetDigest": target_digest,
            "commandId": command_id,
            "approved": approved,
        }
        return await self.rpc("tasks/approve", control_request("tasks/approve", params))

    async def reconcile_task(self, task_id, action_id, result, *, command_id):
        from .a2a_controls import control_request

        params = {"id": task_id, "actionId": action_id, "result": result, "commandId": command_id}
        return await self.rpc("tasks/reconcile", control_request("tasks/reconcile", params))

    async def resume_task(self, task_id):
        _text(task_id, "Task identity")
        task = await self.rpc("tasks/resume", {"id": task_id})
        if task["id"] != task_id or task.get("metadata", {}).get("ralf", {}).get(
            "recoveryHint"
        ) != {"accepted": True, "durable": False}:
            raise A2AError("A2A returned an invalid recovery hint")
        return task

    @staticmethod
    def _message_params(message_id, input):
        from .vision import VisionInput

        _text(message_id, "Message identity")
        if type(input) is VisionInput:
            from .a2a_vision import input_parts

            parts = input_parts(input)
        else:
            _json(input)
            parts = [{"kind": "data", "data": {"input": input}}]
        return {
            "message": {
                "kind": "message",
                "role": "user",
                "messageId": message_id,
                "parts": parts,
            },
            "configuration": {"blocking": False},
        }

    def _submission_params(
        self,
        message_id,
        input,
        *,
        task_id,
        context_id,
        history_length,
        return_immediately,
        push_notification=None,
    ):
        if type(return_immediately) is not bool:
            raise ValidationError("Return immediately must be boolean")
        if not self._native_protocol and (
            task_id is not None
            or context_id is not None
            or history_length is not None
            or not return_immediately
        ):
            raise ValidationError("Task and Context message options require A2A 1.0")
        params = self._message_params(message_id, input)
        message = params["message"]
        if task_id is not None:
            _text(task_id, "Original Task identity")
            if type(input) not in {str, dict}:
                raise ValidationError("Native Task replies require text or a JSON object")
            part = (
                {"kind": "text", "text": input}
                if type(input) is str
                else {"kind": "data", "data": input}
            )
            message.update(taskId=task_id, parts=[part])
        if context_id is not None:
            _text(context_id, "Context identity")
            message["contextId"] = context_id
        config = params["configuration"]
        config["blocking"] = not return_immediately
        if push_notification is not None:
            if (
                not self._native_protocol
                or task_id is not None
                or type(push_notification) is not dict
            ):
                raise ValidationError("Inline push configuration requires a new A2A 1.0 Task")
            config["taskPushNotificationConfig"] = push_notification
        if history_length is not None:
            _integer(history_length, "Task history length", 0, 2**31 - 1)
            config["historyLength"] = history_length
        return params

    async def send_message(
        self,
        message_id,
        input,
        *,
        task_id=None,
        context_id=None,
        history_length=None,
        return_immediately=True,
        push_notification=None,
    ):
        """Submit, continue a Context, or answer an interrupted native Task."""
        params = self._submission_params(
            message_id,
            input,
            task_id=task_id,
            context_id=context_id,
            history_length=history_length,
            return_immediately=return_immediately,
            push_notification=push_notification,
        )
        return await self.rpc("message/send", params)

    def stream_message(
        self,
        message_id,
        input,
        *,
        task_id=None,
        context_id=None,
        history_length=None,
        push_notification=None,
    ):
        """Submit with the original Message identity and observe a Task stream."""
        from .a2a_task_stream_client import RemoteTaskSubscription

        params = self._submission_params(
            message_id,
            input,
            task_id=task_id,
            context_id=context_id,
            history_length=history_length,
            return_immediately=True,
            push_notification=push_notification,
        )
        return RemoteTaskSubscription(self, "message/stream", params, task_id=task_id)

    def resubscribe_task(self, task_id):
        """Observe an accepted Task from its current state."""
        from .a2a_task_stream_client import RemoteTaskSubscription

        _text(task_id, "Task identity")
        return RemoteTaskSubscription(self, "tasks/resubscribe", {"id": task_id}, task_id=task_id)

    async def get_task(self, task_id, *, history_length=None):
        _text(task_id, "Task identity")
        params = {"id": task_id}
        if history_length is not None:
            if not self._native_protocol:
                raise ValidationError("Task history requires A2A 1.0")
            _integer(history_length, "Task history length", 0, 2**31 - 1)
            params["historyLength"] = history_length
        task = await self.rpc("tasks/get", params)
        if task["id"] != task_id:
            raise A2AError("A2A returned a different Task identity")
        return task

    async def create_task_push_notification(self, task_id, *, url, config_id=None, token=None):
        """Register a host-approved A2A 1.0 callback for an existing Task."""
        params = {"taskId": task_id, "url": url}
        for key, value in (("id", config_id), ("token", token)):
            if value is not None:
                params[key] = value
        return await self.rpc("CreateTaskPushNotificationConfig", params)

    async def get_task_push_notification(self, task_id, config_id):
        return await self.rpc("GetTaskPushNotificationConfig", {"taskId": task_id, "id": config_id})

    async def list_task_push_notifications(self, task_id, *, page_size=50, page_token=""):
        return await self.rpc(
            "ListTaskPushNotificationConfigs",
            {"taskId": task_id, "pageSize": page_size, "pageToken": page_token},
        )

    async def delete_task_push_notification(self, task_id, config_id):
        await self.rpc("DeleteTaskPushNotificationConfig", {"taskId": task_id, "id": config_id})

    async def list_tasks(
        self,
        *,
        context_id=None,
        status=None,
        page_size=50,
        page_token=None,
        history_length=None,
        include_artifacts=False,
        status_timestamp_after=None,
    ):
        """Read one native Task page using the peer's continuation token."""
        _integer(page_size, "Task page size", 1, 100)
        if type(include_artifacts) is not bool:
            raise ValidationError("Task artifact selection must be boolean")
        params = {"pageSize": page_size, "includeArtifacts": include_artifacts}
        for key, value in (
            ("contextId", context_id),
            ("pageToken", page_token),
            ("statusTimestampAfter", status_timestamp_after),
        ):
            if value is not None:
                if type(value) is not str:
                    raise ValidationError(f"Task query {key} must be text")
                params[key] = value
        if status is not None:
            if type(status) is not str or status not in _TASK_STATES - {"unknown"}:
                raise ValidationError("Unsupported Task state filter")
            params["status"] = "TASK_STATE_" + status.replace("-", "_").upper()
        if history_length is not None:
            _integer(history_length, "Task history length", 0, 2**31 - 1)
            params["historyLength"] = history_length
        return await self.rpc("tasks/list", params)

    async def send_input(
        self,
        task_id,
        pending_id,
        target_digest,
        value,
        *,
        command_id,
        expected_state_revision=None,
    ):
        from .user_input import input_reply_payload

        _text(command_id, "Input command identity")
        payload = input_reply_payload(
            task_id,
            pending_id,
            target_digest,
            value,
            expected_state_revision=expected_state_revision,
        )
        target = {"pendingId": pending_id, "targetDigest": target_digest}
        if "expected_state_revision" in payload:
            target["expectedStateRevision"] = payload["expected_state_revision"]
        return await self.rpc(
            "message/send",
            {
                "message": {
                    "kind": "message",
                    "role": "user",
                    "messageId": command_id,
                    "taskId": task_id,
                    "metadata": {"ralfInput": target},
                    "parts": [{"kind": "data", "data": {"value": payload["value"]}}],
                },
                "configuration": {"blocking": False},
            },
        )

    async def get_by_message(self, message_id):
        _text(message_id, "Message identity")
        if self._native_receipts:
            return await self.rpc(NATIVE_RECEIPT_METHOD, {"messageId": message_id})
        return await self.rpc(
            "tasks/get", {"id": message_id, "metadata": {"ralfMessageId": message_id}}
        )

    async def cancel_task(self, task_id, *, command_id):
        _text(task_id, "Task identity")
        _text(command_id, "Command identity")
        task = await self.rpc(
            "tasks/cancel", {"id": task_id, "metadata": {"ralfCommandId": command_id}}
        )
        if task["id"] != task_id:
            raise A2AError("A2A returned a different Task identity")
        return task

    async def aclose(self):
        async with self._close_lock:
            if self._closed:
                return
            if self._event_streams:
                raise A2AError("Close active subscriptions before closing the A2A client")
            self._closing = True
            try:
                if self._owns_client:
                    try:
                        async with asyncio.timeout(self._timeout):
                            await self._client.aclose()
                    except Exception as exc:
                        raise A2AError("A2A HTTP close failed") from exc
                self._closed = True
            finally:
                self._closing = False


class A2AToolSource:
    """Remote-agent tool discovered once and controlled by host ToolPolicy.

    Register ``message_id`` as policy.effect_key_argument to bind submission to
    the managed effect identity. ``reconcile`` performs read-only receipt lookup;
    it never resubmits. Completion proves remote Task completion, not local
    business exactly-once effects.
    """

    _contextual = False

    def __init__(
        self,
        client,
        *,
        name="remote_agent",
        description="Invoke the remote agent",
        poll_timeout=10,
        poll_interval=0.05,
        owns_client=False,
    ):
        validate_a2a_client(client)
        if type(owns_client) is not bool:
            raise ValidationError("A2A client ownership must be a boolean")
        _text(name, "Remote tool name")
        _text(description, "Remote tool description")
        self.client = client
        self._name, self._description = name, description
        self._poll_timeout = _timeout(poll_timeout)
        self._poll_interval = _timeout(poll_interval)
        self._owns_client = owns_client
        self._closed = False
        self._close_lock = asyncio.Lock()
        self._card_digest = None
        self._discovered_client = None
        properties = {"input": {}, "message_id": {"type": "string"}}
        if self._contextual:
            properties["context_id"] = {
                "type": "string",
                "minLength": 1,
                "maxLength": 512,
                "description": "Context returned by this peer. Omit to begin a conversation.",
            }
        self._descriptor = ToolDescriptor(
            name,
            description,
            {
                "type": "object",
                "properties": properties,
                "required": ["input", "message_id"],
                "additionalProperties": False,
            },
        )

    @property
    def identity(self):
        client = validate_a2a_client(self.client)
        identity = json.loads(_json(client.identity))
        return {
            "kind": "a2a",
            "protocolVersion": identity["protocolVersion"],
            "url": identity["url"],
            "tool": self._name,
            "client": identity,
            **({"managedContexts": True} if self._contextual else {}),
        }

    async def _client_call(self, method, *args, **kwargs):
        if self._closed:
            raise A2AError("A2A tool source is closed")
        client = validate_a2a_client(self.client)
        identity = _json(client.identity)
        if self._discovered_client is not None and self._discovered_client != identity:
            raise ToolSourceError("Remote A2A client changed after discovery")
        async with asyncio.timeout(self._poll_timeout):
            result = await _completed(
                await getattr(client, method)(*args, **kwargs), f"A2AClientPort.{method}"
            )
        if self.client is not client or _json(client.identity) != identity:
            raise ToolSourceError("Remote A2A client changed during the call")
        if method == "discover":
            if json.loads(identity)["protocolVersion"] == "1.0":
                from .a2a_receipts import advertised
                from .a2a_v1_client import agent_card

                card = agent_card(result, client.url)
                if not advertised(card):
                    raise ToolSourceError("Remote Agent Card lacks the native receipt extension")
                if self._contextual:
                    from .a2a_context import managed_context_advertised

                    if not managed_context_advertised(card):
                        raise ToolSourceError("Remote Agent Card lacks managed Context support")
                return card
            return _agent_card(result, client.url)
        task = _task(result)
        if method in {"get_task", "cancel_task"} and task["id"] != args[0]:
            raise A2AError("A2A returned a different Task identity")
        return task

    async def list_tools(self):
        card = await self._client_call("discover")
        current = digest(card)
        if self._card_digest is not None and self._card_digest != current:
            raise ToolSourceError("Remote Agent Card changed")
        self._card_digest = current
        self._discovered_client = _json(self.client.identity)
        return (self._descriptor,)

    def _result(self, task):
        if task["status"]["state"] != "completed":
            return None
        try:
            artifact = task["artifacts"][0]
            part = artifact["parts"][0]
            if part.get("kind") != "data" or set(part["data"]) != {"result"}:
                raise ValueError("invalid result")
            return {
                "task_id": task["id"],
                "state": "completed",
                "result": part["data"]["result"],
                **({"context_id": task["contextId"]} if self._contextual else {}),
            }
        except Exception as exc:
            raise ToolSourceError("Remote completed Task has no supported result") from exc

    async def call_tool(self, descriptor, arguments, context):
        if descriptor.to_dict() != self._descriptor.to_dict() or self._card_digest is None:
            raise ToolSourceError("Remote tool was not discovered or selected")
        if arguments.get("message_id") != context.effect_key:
            raise ValidationError("A2A message identity must match the managed effect key")
        options = {}
        expected_context = None
        if self._contextual and "context_id" in arguments:
            expected_context = arguments["context_id"]
            _text(expected_context, "Context identity")
            options["context_id"] = expected_context
        try:
            async with asyncio.timeout(self._poll_timeout):
                task = await self._client_call(
                    "send_message", arguments["message_id"], arguments["input"], **options
                )
                while True:
                    if self._contextual:
                        expected_context = expected_context or task["contextId"]
                        if task["contextId"] != expected_context:
                            raise ToolSourceError("Remote Task belongs to another Context")
                    result = self._result(task)
                    if result is not None:
                        return result
                    if task["status"]["state"] not in {"submitted", "working"}:
                        raise ToolSourceError(
                            "Remote Task requires host attention; effect remains unknown"
                        )
                    await asyncio.sleep(self._poll_interval)
                    task = await self._client_call("get_task", task["id"])
        except ToolSourceError:
            raise
        except Exception as exc:
            raise ToolSourceError(
                "Remote A2A effect outcome is unknown; query its original message identity"
            ) from exc

    async def reconcile(self, arguments, context):
        try:
            task = await self._client_call("get_by_message", context.effect_key)
            return self._result(task)
        except A2ARemoteError as exc:
            if exc.rpc_code == -32001:
                return None
            raise ToolSourceError("Remote A2A reconciliation failed") from exc
        except A2AError as exc:
            raise ToolSourceError("Remote A2A reconciliation failed") from exc

    async def aclose(self):
        """Close only explicitly owned clients; failed cleanup remains retriable."""
        async with self._close_lock:
            if self._closed:
                return
            if self._owns_client:
                try:
                    validate_a2a_client(self.client)
                    async with asyncio.timeout(self._poll_timeout):
                        result = await _completed(
                            await self.client.aclose(), "A2AClientPort.aclose"
                        )
                    if result is not None:
                        raise ValidationError(
                            "A2AClientPort.aclose must return None after completion"
                        )
                except Exception as exc:
                    raise A2AError("A2A tool source client close failed") from exc
            self._closed = True


class A2AContextToolSource(A2AToolSource):
    """Delegate native Tasks in an explicitly selected peer Context."""

    _contextual = True

    def __init__(self, client, **options):
        super().__init__(client, **options)
        if client.identity["protocolVersion"] != "1.0":
            raise ValidationError("Managed Context delegation requires A2A 1.0")
        try:
            inspect.signature(client.send_message).bind("message", {}, context_id="context")
        except (TypeError, ValueError) as exc:
            raise ValidationError(
                "Context delegation requires a context_id submission option"
            ) from exc

    async def reconcile(self, arguments, context):
        expected = arguments.get("context_id")
        if "context_id" in arguments:
            _text(expected, "Context identity")
        result = await super().reconcile(arguments, context)
        if result is not None and expected is not None and result["context_id"] != expected:
            raise ToolSourceError("Remote receipt belongs to another Context")
        return result
