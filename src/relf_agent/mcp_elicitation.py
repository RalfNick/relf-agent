"""Explicit, bounded MCP form handling during an original transport attempt."""

import asyncio
import copy
from concurrent.futures import Future, wait
from dataclasses import dataclass, field
from threading import Event

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from .errors import ValidationError
from .mcp_protocol import PROTOCOL_VERSION, require_complete_result
from .ports import is_async_callable
from .tool_sources import ToolSourceError, _identity
from .types import canonical

FORM_METHODS = frozenset({"tools/call", "resources/read", "prompts/get"})
FORM_CAPABILITIES = {"elicitation": {"form": {}}}


def _text(value, maximum, *, multiline=False):
    return (
        type(value) is str
        and bool(value.strip())
        and len(value) <= maximum
        and all(char.isprintable() or (multiline and char in "\n\t") for char in value)
    )


@dataclass(frozen=True, init=False)
class MCPFormPolicy:
    """Versioned admission for forms handled explicitly by the host."""

    version: str
    allowed_fields: frozenset[str]
    max_rounds: int

    def __init__(self, *, version, allowed_fields, max_rounds=4):
        if not _text(version, 128):
            raise ValidationError("MCP forms require an explicit behavior version")
        if (
            not isinstance(allowed_fields, (tuple, list))
            or not 1 <= len(allowed_fields) <= 64
            or not all(_text(name, 128) for name in allowed_fields)
            or len(set(allowed_fields)) != len(allowed_fields)
        ):
            raise ValidationError("MCP forms require explicit, unique allowed field names")
        if type(max_rounds) is not int or not 1 <= max_rounds <= 10:
            raise ValidationError("MCP forms require a round limit from 1 to 10")
        object.__setattr__(self, "version", version)
        object.__setattr__(self, "allowed_fields", frozenset(allowed_fields))
        object.__setattr__(self, "max_rounds", max_rounds)

    @property
    def identity(self):
        return {
            "kind": "mcp-form-policy",
            "version": self.version,
            "allowed_fields": sorted(self.allowed_fields),
            "max_rounds": self.max_rounds,
        }


@dataclass(frozen=True, init=False)
class MCPFormElicitation(MCPFormPolicy):
    """Trusted host callback and allowed fields for a modern MCP form exchange."""

    respond: object = field(repr=False)

    def __init__(self, respond, *, version, allowed_fields, max_rounds=4):
        if not is_async_callable(respond):
            raise ValidationError("MCP forms require an async host callback")
        super().__init__(version=version, allowed_fields=allowed_fields, max_rounds=max_rounds)
        object.__setattr__(self, "respond", respond)

    @property
    def identity(self):
        return {**super().identity, "kind": "mcp-form-elicitation"}


def validate_form_binding(transport, elicitation):
    if elicitation is not None and (
        type(elicitation) is not MCPFormElicitation
        or _identity(transport).get("protocol_version") != PROTOCOL_VERSION
        or not is_async_callable(getattr(transport, "request_with_elicitation", None))
    ):
        raise ValidationError("MCP forms require a host policy and a 2026-07-28 transport")


def validate_form_tool_policy(policy):
    if policy.effect != "read_only" and (
        policy.effect != "idempotent_write"
        or not policy.effect_key_argument
        or not policy.requires_approval
        or policy.approval_exemption is not None
    ):
        raise ValidationError(
            "MCP forms require read-only tools or approved, keyed idempotent writes"
        )


# The form protocol deliberately admits a flat subset of JSON Schema.
# Enforce its shape before giving any schema to the host renderer.
_FIELD_METADATA = {"type", "title", "description", "default"}
_FIELD_KEYWORDS = {
    "string": {"minLength", "maxLength", "format", "enum", "oneOf"},
    "integer": {"minimum", "maximum"},
    "number": {"minimum", "maximum"},
    "boolean": set(),
    "array": {"minItems", "maxItems", "items", "uniqueItems"},
}
_FORMATS = ("email", "uri", "date", "date-time")


def _enum_options(options):
    return (
        type(options) is list
        and bool(options)
        and all(
            type(option) is dict
            and option.keys() == {"const", "title"}
            and type(option["const"]) is str
            and type(option["title"]) is str
            for option in options
        )
    )


def _strings(items):
    return type(items) is list and bool(items) and all(type(item) is str for item in items)


def _field_shape(field):
    if type(field) is not dict or type(field.get("type")) is not str:
        return False
    kind = field["type"]
    if kind not in _FIELD_KEYWORDS or field.keys() - _FIELD_METADATA - _FIELD_KEYWORDS[kind]:
        return False
    if kind == "string":
        return (
            ("format" not in field or field["format"] in _FORMATS)
            and ("enum" not in field or _strings(field["enum"]))
            and ("oneOf" not in field or _enum_options(field["oneOf"]))
        )
    if kind == "array":
        items = field.get("items")
        return type(items) is dict and (
            (
                items.keys() == {"type", "enum"}
                and items["type"] == "string"
                and _strings(items["enum"])
            )
            or (items.keys() == {"anyOf"} and _enum_options(items["anyOf"]))
        )
    return True


def _validator(schema):
    return Draft202012Validator(schema, format_checker=Draft202012Validator.FORMAT_CHECKER)


def _validate_schema(schema, allowed_fields):
    properties = schema.get("properties") if type(schema) is dict else None
    if (
        type(properties) is not dict
        or schema.get("type") != "object"
        or schema.keys()
        - {"type", "title", "description", "properties", "required", "additionalProperties"}
        or ("additionalProperties" in schema and type(schema["additionalProperties"]) is not bool)
        or not properties
        or not properties.keys() <= allowed_fields
        or not all(_field_shape(field) for field in properties.values())
    ):
        raise ToolSourceError("MCP form requested unapproved fields or an unsupported schema")
    try:
        if len(canonical(schema).encode("utf-8")) > 65536:
            raise ToolSourceError("MCP form schema exceeds its byte limit")
        Draft202012Validator.check_schema(schema)
    except (SchemaError, ValueError, RecursionError):
        raise ToolSourceError("MCP form requested an invalid schema") from None
    if not set(schema.get("required", ())) <= properties.keys():
        raise ToolSourceError("MCP form required an undeclared field")
    if any(
        "default" in field and not _validator(field).is_valid(field["default"])
        for field in properties.values()
    ):
        raise ToolSourceError("MCP form default does not satisfy its schema")


def _forms(result, policy):
    requests = result.get("inputRequests")
    if type(requests) is not dict or not 1 <= len(requests) <= 16:
        raise ToolSourceError("MCP continuation requires one to 16 explicit forms")
    state = result.get("requestState")
    if "requestState" in result and (type(state) is not str or len(state.encode("utf-8")) > 65536):
        raise ToolSourceError("MCP form continuation state is invalid or too large")
    forms = []
    for key, request in requests.items():
        if (
            not _text(key, 128)
            or type(request) is not dict
            or request.get("method") != "elicitation/create"
        ):
            raise ToolSourceError("MCP continuation contains an unsupported input request")
        params = request.get("params")
        if (
            type(params) is not dict
            or params.keys() - {"mode", "message", "requestedSchema", "_meta"}
            or params.get("mode", "form") != "form"
            or not _text(params.get("message"), 4096, multiline=True)
        ):
            raise ToolSourceError("MCP continuation requires an allowed form request")
        schema = params.get("requestedSchema")
        _validate_schema(schema, policy.allowed_fields)
        forms.append({"key": key, "message": params["message"], "schema": schema})
    return forms, state


def _primitive(value):
    return type(value) in {str, bool, int, float} or (
        type(value) is list and all(type(item) is str for item in value)
    )


def _response(answer, schema):
    if type(answer) is not dict or answer.keys() - {"action", "content"}:
        raise ToolSourceError("MCP host form reply requires an explicit action")
    action = answer.get("action")
    if action == "decline" or action == "cancel":
        if "content" in answer:
            raise ToolSourceError("Declined or cancelled MCP forms cannot contain values")
        return {"action": action}
    content = answer.get("content")
    if (
        action != "accept"
        or type(content) is not dict
        or not content.keys() <= schema["properties"].keys()
        or not all(_primitive(value) for value in content.values())
    ):
        raise ToolSourceError("MCP host form reply does not satisfy its schema")
    try:
        encoded = canonical(content).encode("utf-8")
        if len(encoded) <= 65536 and _validator(schema).is_valid(content):
            return copy.deepcopy(answer)
    except (ValueError, TypeError, RecursionError, OverflowError):
        pass
    raise ToolSourceError("MCP host form reply does not satisfy its schema")


class FormExchange:
    """One form exchange backed by the original caller's event loop."""

    request_id_offset = 0

    def __init__(self, policy, context):
        self._policy, self._context = policy, context
        self._loop = asyncio.get_running_loop()

    async def _respond(self, forms, stopping):
        answers = {}
        for form in forms:
            if stopping.is_set():
                raise asyncio.CancelledError
            try:
                answer = await self._policy.respond(copy.deepcopy(form), self._context)
            except Exception:
                raise ToolSourceError("MCP host form callback failed") from None
            if stopping.is_set():
                raise asyncio.CancelledError
            answers[form["key"]] = _response(answer, form["schema"])
            if len(canonical(answers).encode("utf-8")) > 65536:
                raise ToolSourceError("MCP form replies exceed their aggregate byte limit")
        return answers

    def _await_host(self, forms, check):
        result = Future()
        stopping = Event()
        task = None

        def finish(completed):
            if completed.cancelled():
                result.set_exception(ToolSourceError("MCP host form callback was cancelled"))
            elif (error := completed.exception()) is not None:
                result.set_exception(error)
            else:
                result.set_result(completed.result())

        def start():
            nonlocal task
            task = asyncio.create_task(self._respond(forms, stopping))
            task.add_done_callback(finish)
            if stopping.is_set():
                task.cancel()

        def cancel():
            if task is not None and not task.done() and not task.cancelling():
                task.cancel()

        check()
        self._loop.call_soon_threadsafe(start)
        try:
            while True:
                check()
                done, _ = wait((result,), timeout=0.02)
                if done:
                    return result.result()
        except BaseException:
            stopping.set()
            self._loop.call_soon_threadsafe(cancel)
            # Keep the attempt owned until its host callback actually exits.
            result.exception()
            raise

    def complete(self, send, original, check):
        params = original
        for round_number in range(self._policy.max_rounds + 1):
            check()
            result = send(params)
            if result.get("resultType") != "input_required":
                require_complete_result(result)
                return result
            if round_number == self._policy.max_rounds:
                raise ToolSourceError("MCP form continuation exceeded its round limit")
            forms, state = _forms(result, self._policy)
            answers = self._await_host(forms, check)
            params = {**original, "inputResponses": answers}
            if state is not None:
                params["requestState"] = state
