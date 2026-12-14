"""Project Team state from the original successful visits in dispatch order."""

from .errors import ValidationError
from .graph_state import _OVERWRITE, GraphState
from .types import canonical

MAX_TURN_HISTORY_BYTES = 32 * 1024


def normalize_access(access, members, fields):
    if type(access) is not dict or access.keys() - members.keys():
        raise ValidationError("Team state access must name a registered member")
    result = {}
    for name, rules in access.items():
        if type(rules) is not dict or rules.keys() - {"read", "write"}:
            raise ValidationError("Team state access accepts read and write field lists")
        result[name] = {}
        for operation, names in rules.items():
            if (
                not isinstance(names, (list, tuple))
                or any(type(field) is not str or field not in fields for field in names)
                or len(set(names)) != len(names)
            ):
                raise ValidationError("Team state access requires distinct declared state fields")
            result[name][operation] = list(names)
    return result


def _source_calls(input):
    if type(input) is not dict or set(input) != {"source_calls"}:
        raise ValidationError("Team state reducer requires only source call IDs")
    sources = input["source_calls"]
    if (
        type(sources) not in (tuple, list)
        or not 1 <= len(sources) <= 64
        or any(type(source) is not str or not source for source in sources)
        or len(set(sources)) != len(sources)
    ):
        raise ValidationError("Team state reducer requires 1 to 64 distinct source call IDs")
    return list(sources)


def team_reducer_call(call_id, member, *, sources):
    """Select original completed Team calls for an explicitly granted reducer."""
    from .orchestration_types import ChildCall

    return ChildCall(call_id, member, {"source_calls": _source_calls({"source_calls": sources})})


def _reducer_field(definition, member):
    if member not in definition.get("state_reducer_members", ()):
        return None
    state = definition["members"][member].get("state", {})
    fields = state.get("overwrite_fields", ())
    if len(fields) != 1:
        raise ValidationError("Team state reducer must publish its declared field")
    return fields[0]


def _state_output(definition, member, output):
    writable = definition.get("state_access", {}).get(member, {}).get("write", ())
    field = _reducer_field(definition, member)
    if field is not None:
        if (
            field not in writable
            or type(output) is not dict
            or set(output) != {field}
            or type(output[field]) is not dict
            or set(output[field]) != {_OVERWRITE}
        ):
            raise ValidationError("Team state reducer returned an invalid field replacement")
        return {field: output[field][_OVERWRITE]}, output
    if not writable:
        return output, None
    if type(output) is not dict or output.keys() != {"result", "state_update"}:
        raise ValidationError(f"Team state writer {member!r} must return result and state_update")
    patch = output["state_update"]
    if type(patch) is not dict or patch.keys() - set(writable):
        raise ValidationError(f"Team member {member!r} wrote an undeclared state field")
    return output["result"], patch


def project(definition, completed):
    state = GraphState(**definition["state"])
    patches, results = [], {}
    for member, output in completed:
        result, patch = _state_output(definition, member, output)
        if patch is not None:
            patches.append(patch)
        results[member] = result
    return state.project(patches), results


def bind_call(definition, call, state, *, receipts=None):
    member = call["member"]
    readable = definition["state_access"].get(member, {}).get("read", ())
    field = _reducer_field(definition, member)
    if field is not None:
        sources = _source_calls(call["input"])
        if field not in readable or field not in state:
            raise ValidationError("Team state reducer cannot read its original field")
        updates = []
        for source in sources:
            if receipts is None or source not in receipts:
                raise ValidationError("Team state reducer requires an adopted source call")
            source_member, output = receipts[source]
            value, _ = _state_output(definition, source_member, output)
            if type(value) is not dict or field not in value:
                raise ValidationError("Team state reducer source result lacks the declared field")
            updates.append(value[field])
        return {**call, "input": {"field": field, "current": state[field], "updates": updates}}
    return {
        **call,
        "input": {
            "input": call["input"],
            "state": {name: state[name] for name in readable if name in state},
        },
    }


def recent_turns(definition, completed):
    """A bounded, ordered view of adopted business outputs for a strategy."""
    if definition.get("strategy") == "model-selector":
        selector = definition["strategy_config"]["selector"]
        completed = [call for call in completed if call[1] != selector]
    turns, used = [], 2
    for call_id, member, output in reversed(completed[-definition["turn_history"] :]):
        value, _ = _state_output(definition, member, output)
        turn = {"id": call_id, "member": member, "result": value}
        try:
            size = len(canonical(turn).encode("utf-8")) + bool(turns)
        except UnicodeError:
            raise ValidationError("Team turns must contain valid UTF-8 text") from None
        if used + size > MAX_TURN_HISTORY_BYTES:
            if not turns:
                raise ValidationError("Latest Team turn exceeds 32768 bytes")
            break
        used += size
        turns.append(turn)
    return turns[::-1]
