"""Pure graph state projection over original, completed node results."""

import copy
import json
from dataclasses import dataclass, field

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from .errors import ValidationError
from .schema_validation import is_valid
from .types import canonical

STATE_SOURCE = "$state"
_REDUCERS = {"replace", "append", "sum", "merge", "merge_by_id"}
_MAX_STATE_BYTES = 1_048_576
_OVERWRITE = "$overwrite"


def _bounded_json(value, label):
    try:
        text = canonical(value)
        size = len(text.encode("utf-8"))
    except (RecursionError, UnicodeEncodeError) as exc:
        raise ValidationError(f"{label} must be finite UTF-8 JSON data") from exc
    if size > _MAX_STATE_BYTES:
        raise ValidationError(f"{label} exceeds 1 MiB")
    return text


def state_overwrite(value):
    """Encode an explicit replacement for a GraphState field that permits it."""
    return {_OVERWRITE: json.loads(_bounded_json(value, "Graph state overwrite"))}


@dataclass(frozen=True, init=False)
class ConditionalReducer:
    """Select a field value from its current value, incoming update, or a literal.

    Predicates and result references read `ValueRef(path=("current", ...))`
    or `ValueRef(path=("incoming", ...))`. The false branch keeps the current
    value by default. The serialized rule is part of the original definition.
    """

    _rule_json: str = field(repr=False)

    def __init__(self, *, when, then, otherwise=None):
        from .workflow import (
            BranchGroup,
            Literal,
            ValueRef,
            _BranchLeaf,
            _condition_values,
            _encode_condition,
            encode_binding,
        )

        if otherwise is None:
            otherwise = ValueRef(path=("current",))
        if not isinstance(when, _BranchLeaf | BranchGroup) or not all(
            isinstance(branch, ValueRef | Literal) for branch in (then, otherwise)
        ):
            raise ValidationError("Conditional reducer requires a condition and two values")
        references = (*_condition_values(when), then, otherwise)
        if any(
            ref.source != "input" or not ref.path or ref.path[0] not in ("current", "incoming")
            for ref in references
            if isinstance(ref, ValueRef)
        ):
            raise ValidationError("Conditional reducer can read only current and incoming values")
        wire = _bounded_json(
            {
                "kind": "conditional",
                "version": 1,
                "when": _encode_condition(when),
                "then": encode_binding(then),
                "otherwise": encode_binding(otherwise),
            },
            "Conditional reducer",
        )
        object.__setattr__(self, "_rule_json", wire)

    def to_dict(self):
        return json.loads(self._rule_json)

    @classmethod
    def from_dict(cls, value):
        from .workflow import _decode_condition, decode_binding

        if (
            type(value) is not dict
            or set(value) != {"kind", "version", "when", "then", "otherwise"}
            or value["kind"] != "conditional"
            or type(value["version"]) is not int
            or value["version"] != 1
        ):
            raise ValidationError("Unsupported conditional reducer declaration")
        return cls(
            when=_decode_condition(value["when"]),
            then=decode_binding(value["then"]),
            otherwise=decode_binding(value["otherwise"]),
        )

    def _compile(self):
        from .workflow import _condition_matches, _decode_condition, _resolve, decode_binding

        wire = self.to_dict()
        condition = _decode_condition(wire["when"])
        then = decode_binding(wire["then"])
        otherwise = decode_binding(wire["otherwise"])

        def choose(current, incoming):
            values = {"current": current, "incoming": incoming}

            def resolve(binding):
                return _resolve(binding, values, {})

            return resolve(then if _condition_matches(condition, resolve) else otherwise)

        return choose


def _validate_keyed_records(name, records, *, allow_removals):
    error = f"Invalid Graph state value for {name!r} (merge_by_id)"
    if type(records) is not list:
        raise ValidationError(error)
    seen = set()
    for record in records:
        record_id = record.get("id") if type(record) is dict else None
        if (
            type(record_id) is not str
            or not record_id.strip()
            or len(record_id) > 512
            or record_id in seen
        ):
            raise ValidationError(
                f"{error}: expected unique, nonblank string IDs of at most 512 characters"
            )
        if "$remove" in record and (
            not allow_removals or record["$remove"] is not True or len(record) != 2
        ):
            raise ValidationError(f"{error}: removals require exactly id and $remove=true")
        seen.add(record_id)


@dataclass(frozen=True)
class GraphState:
    """Declare initial JSON state, reducers by field, and an optional snapshot Schema."""

    reducers: dict[str, str | ConditionalReducer]
    initial: dict = field(default_factory=dict)
    schema: dict | bool | None = None
    overwrite_fields: tuple[str, ...] = field(default=(), kw_only=True)

    def __post_init__(self):
        if (
            type(self.reducers) is not dict
            or not 1 <= len(self.reducers) <= 256
            or any(type(name) is not str or not name for name in self.reducers)
        ):
            raise ValidationError("Graph state requires named fields with known reducers")
        if type(self.initial) is not dict:
            raise ValidationError("Graph state initial value must be an object")
        reducers = {}
        for name, declaration in self.reducers.items():
            reducer = (
                ConditionalReducer.from_dict(declaration)
                if type(declaration) is dict
                else declaration
            )
            if type(reducer) is ConditionalReducer:
                if name not in self.initial:
                    raise ValidationError(
                        f"Conditional reducer for {name!r} requires an initial value"
                    )
            elif type(reducer) is not str or reducer not in _REDUCERS:
                raise ValidationError(f"Unknown Graph state reducer for {name!r}")
            reducers[name] = reducer
        if (
            type(self.overwrite_fields) not in (tuple, list)
            or any(type(name) is not str or name not in reducers for name in self.overwrite_fields)
            or len(set(self.overwrite_fields)) != len(self.overwrite_fields)
        ):
            raise ValidationError("Graph state overwrite fields must be distinct declared fields")
        object.__setattr__(self, "reducers", reducers)
        object.__setattr__(self, "overwrite_fields", tuple(sorted(self.overwrite_fields)))
        self._validate_patch(self.initial, initial=True)
        if self.schema is not None:
            try:
                Draft202012Validator.check_schema(self.schema)
            except SchemaError as exc:
                raise ValidationError("Invalid Graph state Schema") from exc
        self._validate_snapshot(self.initial)
        for name in ("initial", "schema"):
            object.__setattr__(self, name, copy.deepcopy(getattr(self, name)))

    def to_dict(self):
        return {
            "reducers": {
                name: rule.to_dict() if type(rule) is ConditionalReducer else rule
                for name, rule in self.reducers.items()
            },
            "initial": copy.deepcopy(self.initial),
            "schema": copy.deepcopy(self.schema),
            **({"overwrite_fields": list(self.overwrite_fields)} if self.overwrite_fields else {}),
        }

    def validate_patch(self, patch):
        self._validate_patch(patch)

    def _validate_patch(self, patch, *, initial=False):
        if type(patch) is not dict or patch.keys() - self.reducers.keys():
            raise ValidationError("Graph state patch must be an object of declared fields")
        updates = []
        for name, value in patch.items():
            reducer = self.reducers[name]
            overwrite = (
                not initial
                and name in self.overwrite_fields
                and type(value) is dict
                and _OVERWRITE in value
            )
            if overwrite:
                if value.keys() != {_OVERWRITE}:
                    raise ValidationError("Graph state overwrite requires only the $overwrite key")
                value = value[_OVERWRITE]
                _bounded_json(value, "Graph state overwrite")
            elif type(reducer) is ConditionalReducer:
                _bounded_json(value, "Conditional reducer value")
            if reducer == "merge_by_id":
                _validate_keyed_records(name, value, allow_removals=not initial and not overwrite)
            if (
                (reducer == "append" and type(value) is not list)
                or (reducer == "sum" and type(value) is not int)
                or (reducer == "merge" and type(value) is not dict)
            ):
                raise ValidationError(f"Invalid Graph state value for {name!r} ({reducer})")
            updates.append((name, reducer, value, overwrite))
        return updates

    def _validate_snapshot(self, snapshot):
        _bounded_json(snapshot, "Graph state")
        if self.schema is not None and not is_valid(snapshot, self.schema):
            raise ValidationError("Graph state does not match its Schema")

    def project(self, patches):
        snapshot = copy.deepcopy(self.initial)
        keyed_fields = {}
        conditional = {
            name: rule._compile()
            for name, rule in self.reducers.items()
            if type(rule) is ConditionalReducer
        }
        for patch in patches:
            for name, reducer, value, overwrite in self._validate_patch(patch):
                if overwrite:
                    keyed_fields.pop(name, None)
                    snapshot[name] = copy.deepcopy(value)
                elif name in conditional:
                    snapshot[name] = conditional[name](snapshot[name], value)
                elif reducer == "append":
                    snapshot.setdefault(name, []).extend(value)
                elif reducer == "sum":
                    snapshot[name] = snapshot.get(name, 0) + value
                elif reducer == "merge":
                    snapshot.setdefault(name, {}).update(value)
                elif reducer == "merge_by_id":
                    if name not in keyed_fields:
                        keyed_fields[name] = {
                            record["id"]: record for record in snapshot.get(name, [])
                        }
                    records = keyed_fields[name]
                    for record in value:
                        if "$remove" in record:
                            records.pop(record["id"], None)
                        else:
                            records[record["id"]] = record
                else:
                    snapshot[name] = value
        for name, records in keyed_fields.items():
            snapshot[name] = list(records.values())
        self._validate_snapshot(snapshot)
        return copy.deepcopy(snapshot)
