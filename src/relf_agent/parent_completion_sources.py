"""Checks for settled graph branches excluded from parent business evidence."""

from .errors import ValidationError
from .schema_validation import is_valid
from .workflow_join import JOIN_FAILURES, alternative_sources


def rejected_nodes(plan, nodes):
    failed = {name for name, record in nodes.items() if record["state"] == "failed"}
    if not failed:
        return {}
    if plan["schema_version"] not in (5, 6) or not failed <= alternative_sources(plan["nodes"]):
        raise ValidationError("Parent evidence contains a failed non-alternative node")
    return {node["id"]: node for node in plan["nodes"] if node["id"] in failed}


def rejected_calls(dag, calls):
    if dag is None:
        return {}
    by_id = {call["id"]: call for call in calls}
    rejected = {}
    for name, node in rejected_nodes(dag["plan"], dag["nodes"]).items():
        identifier = dag["nodes"][name].get("call_id")
        call = by_id.get(identifier)
        if (
            call is None
            or not call.get("settled")
            or call.get("call_id", (call.get("proposal") or {}).get("id")) != name
            or identifier in rejected
        ):
            raise ValidationError("Rejected node lacks its original settled child call")
        rejected[identifier] = node
    return rejected


def check_rejected(node, state, result, error):
    if state == "failed" and (error or {}).get("code") in JOIN_FAILURES:
        return
    schema = node.get("output_schema")
    if state == "succeeded" and schema is not None and not is_valid(result, schema):
        return
    raise ValidationError("Rejected node lacks a supported original failure")
