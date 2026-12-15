"""Bound HTTP tool routes with single-segment caller values."""

import re
from urllib.parse import urlsplit, urlunsplit

from .errors import ValidationError
from .types import canonical

_SLOT = re.compile(r"\{([A-Za-z0-9_.-]+)\}")
_LITERAL = re.compile(r"[A-Za-z0-9._~:-]+")
_SEGMENT = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9._~-]{0,127}")


def split_path(path):
    if not path.startswith("/"):
        raise ValidationError("HTTP route requires an absolute path")
    segments = path[1:].split("/")
    result = []
    for index, segment in enumerate(segments):
        slot = _SLOT.fullmatch(segment)
        if slot:
            result.append((segment, slot[1]))
            continue
        if segment or index < len(segments) - 1:
            if segment in {".", ".."} or not _LITERAL.fullmatch(segment):
                raise ValidationError("HTTP route contains an unsupported literal segment")
        result.append((segment, None))
    return result


def path_segment(value):
    if type(value) not in (str, int, float, bool):
        raise ValidationError("HTTP path binding requires a scalar value")
    segment = value if type(value) is str else canonical(value)
    if not _SEGMENT.fullmatch(segment):
        raise ValidationError("HTTP path binding requires a single safe segment")
    return segment


def path_input_schema(schema):
    kind = schema["type"]
    if kind == "string":
        guard = {
            "maxLength": 128,
            "pattern": r"^[A-Za-z0-9_-]",
            "not": {"pattern": r"[^A-Za-z0-9._~-]"},
        }
    elif kind == "integer":
        guard = {"minimum": 1 - 10**127, "maximum": 10**128 - 1}
    else:
        raise ValidationError("Exposed OpenAPI path inputs require string or integer schemas")
    return {**schema, "allOf": [*schema.get("allOf", []), guard]}


def validate_path_template(url, parameters):
    parsed = urlsplit(url)
    if "{" in parsed.netloc or "}" in parsed.netloc:
        raise ValidationError("HTTP path templates require a fixed origin")
    slots = {slot for _, slot in split_path(parsed.path) if slot is not None}
    if not slots or len(parameters) != len(slots) or set(parameters.values()) != slots:
        raise ValidationError("HTTP path parameter mapping must cover the original slots")


def resolve_path_template(url, parameters, arguments):
    parsed = urlsplit(url)
    slots = {}
    for argument, slot in parameters.items():
        if argument not in arguments:
            raise ValidationError("HTTP call is missing a declared path argument")
        value = arguments.pop(argument)
        if type(value) is float and value.is_integer():
            value = int(value)
        slots[slot] = path_segment(value)
    path = "/" + "/".join(
        literal if slot is None else slots[slot] for literal, slot in split_path(parsed.path)
    )
    return urlunsplit((parsed.scheme, parsed.netloc, path, "", ""))
