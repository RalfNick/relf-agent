"""Confirmed write evidence for a declared compensation node."""

import copy

from .errors import DefinitionMismatch, ValidationError
from .types import canonical

EFFECT_SOURCE = "$effect"
WRITE_EFFECTS = frozenset({"idempotent_write", "queryable_write", "unqueryable_write"})


def compensation_sources(nodes):
    return {node["compensates"] for node in nodes if "compensates" in node}


def member_write_node(member):
    nodes = member.get("nodes", ())
    if member.get("kind") != "graph" or len(nodes) != 1:
        raise ValidationError("Dynamic compensation requires a single direct write member")
    (node,) = nodes
    executor = node.get("executor")
    tool = "__relf_node__:" + executor if executor is not None else node.get("tool")
    if tool is None:
        raise ValidationError("Dynamic compensation requires a single direct write member")
    return {"id": node["id"], "tool": tool}


def validate_compensation_tools(nodes, tools):
    from .tool_approval import EXEMPTION

    def registration(node):
        name = node.get("tool")
        if executor := node.get("executor"):
            name = "__relf_node__:" + executor
        return tools.get(name, {})

    by_id = {node["id"]: node for node in nodes}
    for node in nodes:
        if "compensates" not in node:
            continue
        original = registration(by_id[node["compensates"]])
        undo = registration(node)
        if original.get("effect") not in WRITE_EFFECTS or undo.get("effect") not in WRITE_EFFECTS:
            raise ValidationError("Compensation requires registered write nodes on both sides")
        if undo.get("requires_approval") is not True or EXEMPTION in undo.get("config", {}):
            raise ValidationError("Compensation write requires explicit approval")


def confirmed_effect(node, run_id, actions, result):
    tools = [action for action in actions if action["kind"] == "tool"]
    if len(tools) != 1:
        raise DefinitionMismatch("Compensation source requires its original single Tool Action")
    (action,) = tools
    if (
        action["status"] != "completed"
        or action["tool"] != node["tool"]
        or not isinstance(action.get("receipt"), dict)
        or not action["receipt"].get("source")
        or "result" not in action
        or canonical(action.get("published_result", action["result"])) != canonical(result)
        or any(
            type(action.get(name)) is not str or not action[name] for name in ("id", "effect_key")
        )
    ):
        raise DefinitionMismatch(
            "Compensation source requires its original committed write receipt"
        )
    return {
        "run_id": run_id,
        "node_id": node["id"],
        "action_id": action["id"],
        "effect_key": action["effect_key"],
        "result": copy.deepcopy(action["result"]),
    }
