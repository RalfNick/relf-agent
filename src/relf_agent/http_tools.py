"""Fixed JSON HTTP tools through the original ToolSource execution contract."""

import copy
import re
import threading
import unicodedata
from urllib.parse import quote, quote_plus, urlencode, urlsplit

import httpx

from . import http_tool_transport
from .errors import DefinitionMismatch, ValidationError
from .http_tool_path import resolve_path_template, validate_path_template
from .schema_validation import is_valid
from .tool_sources import ToolDescriptor, ToolSourceError
from .tools import ThreadExecutionTracker, current_thread_group, current_thread_tracker
from .types import canonical, digest

_HEADER_NAME = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")
_FIXED_FRAMING_HEADERS = {
    "host",
    "content-length",
    "transfer-encoding",
    "content-type",
    "accept-encoding",
}
_RESERVED_EFFECT_HEADERS = _FIXED_FRAMING_HEADERS | {
    "authorization",
    "proxy-authorization",
    "cookie",
    "connection",
    "expect",
    "upgrade",
    "te",
    "trailer",
    "keep-alive",
    "content-encoding",
    "content-range",
    "range",
    "accept",
}
_HTTP_EFFECT_KEY = re.compile(r"[A-Za-z0-9:._-]{1,256}")
_QUERY_SCALARS = ("string", "integer", "number", "boolean")


def _configuration(url, version, headers, timeout, input_limit, output_limit):
    if (
        type(url) is not str
        or not url
        or any(char.isspace() or ord(char) < 32 or ord(char) == 127 for char in url)
    ):
        raise ValidationError("HTTP tool URL requires fixed HTTP(S) text")
    try:
        parsed = urlsplit(url)
        if (
            parsed.scheme not in {"http", "https"}
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("Invalid endpoint")
        _ = parsed.port
        httpx.URL(url)
    except (ValueError, httpx.InvalidURL):
        raise ValidationError("HTTP tool URL requires a valid fixed HTTP(S) endpoint") from None
    if type(version) is not str or not version.strip():
        raise ValidationError("HTTP source requires an explicit behavior version")
    if type(timeout) not in (int, float) or not 0 < timeout <= 300:
        raise ValidationError("HTTP timeout must be finite seconds in (0,300]")
    for value in (input_limit, output_limit):
        if type(value) is not int or not 1 <= value <= 16777216:
            raise ValidationError("HTTP byte limits require integers in [1,16777216]")
    if headers is not None and type(headers) is not dict:
        raise ValidationError("HTTP headers require an explicit dictionary")
    result = {}
    for key, value in (headers or {}).items():
        if (
            type(key) is not str
            or not _HEADER_NAME.fullmatch(key)
            or type(value) is not str
            or any(ord(char) < 32 or ord(char) >= 127 for char in value)
            or key.lower() in result
            or key.lower() in _FIXED_FRAMING_HEADERS
        ):
            raise ValidationError("HTTP header names or values conflict with fixed JSON framing")
        result[key.lower()] = value
    return result


def _query_name(value):
    if (
        type(value) is not str
        or not value
        or any(char.isspace() or unicodedata.category(char) == "Cc" for char in value)
    ):
        raise ValidationError(
            "HTTP query names require non-empty text without whitespace or controls"
        )
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise ValidationError("HTTP query names require valid UTF-8") from None
    return value


def _deep_object_name(value):
    name = _query_name(value)
    if "[" in name or "]" in name:
        raise ValidationError("HTTP deepObject names cannot contain brackets")
    return name


def validate_deep_object_schema(schema):
    if (
        type(schema) is not dict
        or schema.get("type") != "object"
        or schema.get("additionalProperties") is not False
        or "patternProperties" in schema
        or type(schema.get("properties")) is not dict
        or not schema["properties"]
    ):
        raise ValidationError("HTTP deepObject requires a closed object with declared fields")
    for field, definition in schema["properties"].items():
        _deep_object_name(field)
        if type(definition) is not dict or definition.get("type") not in _QUERY_SCALARS:
            raise ValidationError("HTTP deepObject fields require scalar types")


def _query_configuration(method, parameters, schema):
    if type(method) is not str or method not in {"POST", "GET", "PUT", "PATCH", "DELETE"}:
        raise ValidationError("HTTP tool method must be POST, GET, PUT, PATCH or DELETE")
    if parameters is None:
        return None
    if type(parameters) is not dict:
        raise ValidationError("HTTP query parameters require an explicit dictionary")
    if method != "GET" and not parameters:
        raise ValidationError("HTTP write query mappings require at least one argument")
    result, ordinary, objects = {}, set(), set()
    for key, value in parameters.items():
        _query_name(key)
        if type(value) is dict:
            if set(value) != {"name", "style"} or value["style"] != "deepObject":
                raise ValidationError("HTTP query objects require a name and deepObject style")
            name = _deep_object_name(value["name"])
            if name in objects:
                raise ValidationError("HTTP deepObject query targets must be unique")
            validate_deep_object_schema(schema.get("properties", {}).get(key))
            objects.add(name)
            result[key] = {"name": name, "style": "deepObject"}
        else:
            name = _query_name(value)
            if name in ordinary:
                raise ValidationError("HTTP query parameter targets must be unique")
            ordinary.add(name)
            result[key] = name
    if objects & {name.partition("[")[0] for name in ordinary}:
        raise ValidationError("HTTP deepObject target overlaps another query argument")
    return result


def _path_configuration(url, parameters, query_parameters):
    if parameters is None:
        return None
    if type(parameters) is not dict or any(delimiter in url for delimiter in ("?", "#")):
        raise ValidationError("HTTP path mapping requires a template without query or fragment")
    result = {_query_name(key): _query_name(value) for key, value in parameters.items()}
    if query_parameters is not None and result.keys() & query_parameters.keys():
        raise ValidationError("HTTP path and query arguments must have distinct names")
    validate_path_template(url, result)
    return result


def _success_configuration(statuses, allow_empty_204):
    if statuses is None:
        return None
    if (
        type(statuses) not in (tuple, list)
        or not 1 <= len(statuses) <= 100
        or any(type(status) is not int or not 200 <= status <= 299 for status in statuses)
        or len(set(statuses)) != len(statuses)
        or (204 in statuses and not allow_empty_204)
    ):
        raise ValidationError(
            "HTTP success statuses require distinct 2xx codes and explicit empty approval"
        )
    return tuple(sorted(statuses))


def _effect_header_configuration(descriptor, method, headers, path_parameters, binding):
    if binding is None:
        return None
    if type(binding) is not dict or binding.keys() != {"name", "argument", "format"}:
        raise ValidationError("HTTP effect header requires name, argument and format")
    name, argument, wire_format = binding["name"], binding["argument"], binding["format"]
    if type(name) is not str or not _HEADER_NAME.fullmatch(name):
        raise ValidationError("HTTP effect header requires a valid header name")
    name = name.lower()
    if name in headers or name in _RESERVED_EFFECT_HEADERS or name.startswith(("proxy-", "sec-")):
        raise ValidationError("HTTP effect header conflicts with a fixed or reserved header")
    if (
        method == "GET"
        or type(argument) is not str
        or argument in (path_parameters or {})
        or wire_format not in ("raw", "structured")
    ):
        raise ValidationError(
            "HTTP effect header requires a distinct write argument and wire format"
        )
    schema = descriptor.input_schema.get("properties", {}).get(argument)
    if type(schema) is not dict or schema.get("type") != "string":
        raise ValidationError("HTTP effect header requires a declared string argument")
    return {"name": name, "argument": argument, "format": wire_format}


def _query(arguments, parameters, max_bytes):
    encoded, size = [], 0
    for key in sorted(arguments):
        _query_name(key)
        if parameters is not None and key not in parameters:
            raise ValidationError("HTTP argument has no fixed query parameter mapping")
        name = key if parameters is None else parameters[key]
        value = arguments[key]
        if type(name) is dict:
            if type(value) is not dict or not value:
                raise ValidationError("HTTP deepObject value requires a non-empty object")
            prefix = name["name"]
            pairs = ((f"{prefix}[{field}]", item) for field, item in sorted(value.items()))
            encode = quote
        else:
            values = value if type(value) is list else [value]
            if not values:
                raise ValidationError("HTTP query values require scalars or non-empty scalar lists")
            pairs = ((name, item) for item in values)
            encode = quote_plus
        for label, item in pairs:
            if type(item) not in (str, int, float, bool):
                raise ValidationError(
                    "HTTP query values require strings, finite numbers or booleans"
                )
            try:
                part = urlencode(
                    [(label, item if type(item) is str else canonical(item))],
                    encoding="utf-8",
                    errors="strict",
                    quote_via=encode,
                )
            except UnicodeEncodeError:
                raise ValidationError("HTTP query values require valid UTF-8") from None
            size += len(part) + bool(encoded)
            if size > max_bytes:
                raise ValidationError("HTTP query exceeds its byte limit")
            encoded.append(part)
    return "&".join(encoded)


class HTTPToolSource:
    def __init__(
        self,
        descriptor,
        url,
        *,
        version,
        headers=None,
        timeout=30,
        max_input_bytes=1048576,
        max_output_bytes=1048576,
        method="POST",
        query_parameters=None,
        path_parameters=None,
        allow_empty_204=False,
        success_statuses=None,
        effect_key_header=None,
    ):
        if not isinstance(descriptor, ToolDescriptor):
            raise ValidationError("HTTP source requires one explicit ToolDescriptor")
        if type(allow_empty_204) is not bool:
            raise ValidationError("HTTP allow_empty_204 must be a boolean")
        self._headers = _configuration(
            url, version, headers, timeout, max_input_bytes, max_output_bytes
        )
        self._query_parameters = _query_configuration(
            method, query_parameters, descriptor.input_schema
        )
        if (method in {"GET", "DELETE"} or self._query_parameters is not None) and any(
            delimiter in url for delimiter in ("?", "#")
        ):
            kind = method if method in {"GET", "DELETE"} else "write"
            raise ValidationError(
                f"HTTP {kind} endpoint cannot contain query or fragment delimiters"
            )
        if (
            method != "GET"
            and self._query_parameters is not None
            and not self._query_parameters.keys()
            <= descriptor.input_schema.get("properties", {}).keys()
        ):
            raise ValidationError("HTTP write query arguments must name declared properties")
        self._path_parameters = _path_configuration(url, path_parameters, self._query_parameters)
        self._success_statuses = _success_configuration(success_statuses, allow_empty_204)
        self._effect_key_header = _effect_header_configuration(
            descriptor, method, self._headers, self._path_parameters, effect_key_header
        )
        if self._effect_key_header is not None and self._effect_key_header["argument"] in (
            self._query_parameters or {}
        ):
            raise ValidationError("HTTP query and effect header arguments must have distinct names")
        if method == "DELETE":
            if self._success_statuses is None or set(self._success_statuses) - {200, 204}:
                raise ValidationError(
                    "HTTP DELETE requires explicit success statuses of 200 or 204"
                )
            mapped = (self._path_parameters or {}).keys() | (self._query_parameters or {}).keys()
            if self._effect_key_header is not None:
                mapped.add(self._effect_key_header["argument"])
            if descriptor.input_schema.get("properties", {}).keys() != mapped:
                raise ValidationError(
                    "HTTP DELETE arguments require path, query or effect header mappings"
                )
        self._method = method
        self._allow_empty_204 = allow_empty_204
        self._descriptor = ToolDescriptor(**descriptor.to_dict())
        self._url, self._version = url, version
        self._timeout, self._input_limit, self._output_limit = (
            timeout,
            max_input_bytes,
            max_output_bytes,
        )
        self._lock, self._stops, self._closing = threading.Lock(), set(), False
        self._tracker = ThreadExecutionTracker()
        self._identity = canonical(self.identity)

    @property
    def identity(self):
        result = {
            "kind": "http-json-tool-source",
            "version": "1",
            "behavior_version": self._version,
            "url": self._url,
            "method": self._method,
            "header_names": sorted(self._headers),
            "header_fingerprint": digest(self._headers),
            "timeout": self._timeout,
            "max_input_bytes": self._input_limit,
            "max_output_bytes": self._output_limit,
            "tool": self._descriptor.to_dict(),
        }
        if self._method == "GET" or self._query_parameters is not None:
            result["query_parameters"] = copy.deepcopy(self._query_parameters)
        if self._path_parameters is not None:
            result["path_parameters"] = copy.deepcopy(self._path_parameters)
        if self._allow_empty_204:
            result["allow_empty_204"] = self._allow_empty_204
        if self._success_statuses is not None:
            result["success_statuses"] = list(self._success_statuses)
        if self._effect_key_header is not None:
            result["effect_key_header"] = dict(self._effect_key_header)
        return result

    def validate_tool_policy(self, descriptor, policy):
        if self._method == "DELETE":
            if policy.effect == "read_only":
                raise ValidationError("HTTP DELETE requires an explicit write effect")
            if policy.effect == "idempotent_write" and self._effect_key_header is None:
                raise ValidationError("HTTP idempotent DELETE requires an effect header")
        if (
            self._method != "GET"
            and policy.effect == "idempotent_write"
            and policy.effect_key_argument in (self._query_parameters or {})
        ):
            raise ValidationError("HTTP idempotent effect key cannot bind to a query argument")
        if self._effect_key_header is not None and (
            policy.effect != "idempotent_write"
            or policy.effect_key_argument != self._effect_key_header["argument"]
        ):
            raise ValidationError(
                "HTTP effect header requires the same reserved idempotent policy key"
            )

    def _check(self):
        if canonical(self.identity) != self._identity:
            raise DefinitionMismatch("Original HTTP tool configuration changed")
        if self._closing:
            raise ToolSourceError("HTTP tool source is closing or closed")

    async def list_tools(self):
        with self._lock:
            self._check()
            return (ToolDescriptor(**self._descriptor.to_dict()),)

    def _execute(self, token, url, headers, payload, query, stopped):
        if token is not None and not self._tracker._begin(token):
            return None
        try:
            options = {} if self._method == "POST" else {"method": self._method}
            if query is not None:
                options["query"] = query
            if self._allow_empty_204:
                options["allow_empty_204"] = True
            if self._success_statuses is not None:
                options["success_statuses"] = self._success_statuses
            result = http_tool_transport.execute(
                url,
                headers,
                payload,
                self._timeout,
                self._output_limit,
                stopped,
                **options,
            )
            if self._descriptor.output_schema is not None and not is_valid(
                result, self._descriptor.output_schema
            ):
                raise ToolSourceError("HTTP output differs from the pinned Schema")
            return result
        finally:
            if token is not None:
                self._tracker._finish(token)

    async def call_tool(self, descriptor, arguments, context):
        if (
            not isinstance(descriptor, ToolDescriptor)
            or descriptor.to_dict() != self._descriptor.to_dict()
        ):
            raise DefinitionMismatch("HTTP invocation differs from its pinned descriptor")
        if not isinstance(arguments, dict) or not is_valid(
            arguments, self._descriptor.input_schema
        ):
            raise ValidationError("HTTP arguments differ from the pinned Schema")
        try:
            values = copy.deepcopy(arguments)
            payload = canonical(values).encode("utf-8")
        except (ValueError, RecursionError):
            raise ValidationError("HTTP input requires finite UTF-8 JSON") from None
        if len(payload) > self._input_limit:
            raise ValidationError("HTTP input exceeds its byte limit")
        url = self._url
        headers = self._headers
        if self._path_parameters is not None:
            url = resolve_path_template(url, self._path_parameters, values)
        if self._effect_key_header is not None:
            binding = self._effect_key_header
            key = values.pop(binding["argument"], None)
            if (
                type(key) is not str
                or key != context.effect_key
                or not _HTTP_EFFECT_KEY.fullmatch(key)
            ):
                raise ValidationError("HTTP effect header requires the original Action key")
            wire_value = canonical(key) if binding["format"] == "structured" else key
            headers = {**headers, binding["name"]: wire_value}
        query = None
        if self._method == "GET":
            query = _query(values, self._query_parameters, self._input_limit)
            payload = None
        else:
            if self._query_parameters is not None:
                fields = {key: values.pop(key) for key in self._query_parameters if key in values}
                query = _query(fields, self._query_parameters, self._input_limit)
            if self._method == "DELETE":
                if values:
                    raise ValidationError("HTTP DELETE cannot send unmapped arguments")
                payload = None
            elif (
                self._path_parameters is not None
                or self._effect_key_header is not None
                or query is not None
            ):
                payload = canonical(values).encode("utf-8")
            if query and payload is not None and len(payload) + 1 + len(query) > self._input_limit:
                raise ValidationError("HTTP query and JSON body exceed their byte limit")
        stopped = threading.Event()
        ambient = current_thread_tracker.get()
        tracker = ambient or self._tracker
        with self._lock:
            self._check()
            self._stops.add(stopped)
            token = (
                self._tracker._register(current_thread_group.get()) if ambient is not None else None
            )
        try:
            result = await tracker.run(
                self._execute,
                token,
                url,
                headers,
                payload,
                query,
                stopped,
                group=current_thread_group.get(),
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

    async def wait_for_calls(self):
        await self._tracker.drain()

    async def aclose(self):
        with self._lock:
            self._closing = True
            for stopped in self._stops:
                stopped.set()
        await self.wait_for_calls()
