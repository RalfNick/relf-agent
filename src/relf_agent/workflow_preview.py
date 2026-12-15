"""Read declaration topology without building or submitting a runtime."""

import json
import re
from itertools import count

from .binding_definitions import AgentDefinition, BoundDefinition
from .errors import ValidationError
from .schema_validation import validate_workflow_input
from .spec_codec import encode_spec
from .types import canonical, digest
from .workflow_plan_revision import WorkflowPlanRevision, decode_revision

_NO_SAMPLE = object()


def preview_definition(definition, *, task_input=_NO_SAMPLE):
    """Return declaration-only topology and optionally check the root input Schema."""
    bindings = {}
    if isinstance(definition, AgentDefinition):
        spec, identity = encode_spec(definition.spec), definition.to_dict()
        bindings = {"agent": identity["bindings"]}
    elif isinstance(definition, BoundDefinition):
        identity = definition.to_dict()
        spec = identity["definition"]
        bindings = identity["agent_bindings"]
    else:
        spec = identity = encode_spec(definition)
    try:
        fingerprint = digest(identity)
    except (UnicodeError, RecursionError) as exc:
        raise ValidationError("Preview requires finite UTF-8 declarations") from exc
    if task_input is not _NO_SAMPLE:
        canonical(task_input)
        validate_workflow_input(spec, task_input)
    return {
        "definition_digest": fingerprint,
        "sample_input_checked": task_input is not _NO_SAMPLE,
        "topology": _topology(spec),
        **(
            {"bindings": {path: _binding_roles(value) for path, value in bindings.items()}}
            if bindings
            else {}
        ),
    }


def preview_plan_revision(revision, *, previous=None):
    """Show the topology of an adopted revision and optionally compare two views."""
    if type(revision) is not WorkflowPlanRevision or (
        previous is not None and type(previous) is not WorkflowPlanRevision
    ):
        raise ValidationError("Preview requires adopted Workflow plan revisions")
    revision = decode_revision(revision.to_dict())
    report = {
        "run_id": revision.run_id,
        "revision": revision.revision,
        "oldest_available": revision.oldest_available,
        "proposal_digest": revision.proposal_digest,
        "topology": {
            "kind": "dag",
            "name": f"Adopted revision {revision.revision}",
            "routing": "static",
            "nodes": [
                {
                    "id": node.node_id,
                    "kind": "member",
                    "member": node.member,
                    "depends_on": list(node.dependencies),
                    "definition_digest": node.definition_digest,
                }
                for node in revision.nodes
            ],
        },
    }
    if previous is not None:
        previous = decode_revision(previous.to_dict())
        if previous.run_id != revision.run_id:
            raise ValidationError("Compare adopted revisions from the same Run")
        current = {node.node_id: node for node in revision.nodes}
        original = {node.node_id: node for node in previous.nodes}
        report["changes"] = {
            "from_revision": previous.revision,
            "from_proposal_digest": previous.proposal_digest,
            "proposal_changed": previous.proposal_digest != revision.proposal_digest,
            "added": sorted(current.keys() - original.keys()),
            "removed": sorted(original.keys() - current.keys()),
            "modified": sorted(
                key for key in current.keys() & original.keys() if current[key] != original[key]
            ),
        }
    return report


def _binding_roles(value):
    return {
        role: {key: item for key, item in choice.items() if key != "selector"}
        for role, choice in value.items()
        if role != "schema_version" and choice["mode"] != "inherit"
    }


def _topology(spec):
    kind = spec.get("kind", "agent")
    result = {"kind": kind, "name": spec["name"], "version": spec["version"]}
    if kind == "agent":
        return {**result, "provider": spec["provider"], "tools": list(spec["tools"])}
    if kind == "sequence":
        return {
            **result,
            "routing": "static",
            "nodes": [
                {
                    "id": f"step-{index + 1}",
                    **_topology(agent),
                    "depends_on": [f"step-{index}"] if index else [],
                }
                for index, agent in enumerate(spec["steps"])
            ],
        }
    if kind == "graph":
        return {
            **result,
            "routing": "static",
            "max_concurrency": spec.get("max_concurrency", 1),
            "nodes": [_node(node) for node in spec["nodes"]],
        }
    selectors = (
        ("strategy", "max_steps")
        if kind == "team"
        else ("planner", "verifier", "plan_mode", "max_steps", "max_revisions")
    )
    return {
        **result,
        "routing": "runtime",
        "max_concurrency": spec["max_concurrency"],
        **{key: spec[key] for key in selectors if key in spec},
        "members": [
            {"id": alias, "topology": _topology(spec["members"][alias])}
            for alias in spec["member_order"]
        ],
    }


def _node(node):
    kind = next(
        key for key in ("agent", "executor", "tool", "transform") if node.get(key) is not None
    )
    details = _topology(node["agent"]) if kind == "agent" else {"component": node[kind]}
    return {
        "id": node["id"],
        "kind": kind,
        **details,
        "depends_on": list(node["depends_on"]),
        "conditional": node.get("when") is not None,
        **{
            key: node[key]
            for key in ("writes_state", "min_successes", "on_failure_of", "compensates")
            if key in node
        },
    }


def render_preview(report):
    lines = []

    def visit(topology, indent="", prefix=""):
        name = json.dumps(topology["name"], ensure_ascii=True)
        lines.append(f"{indent}{prefix}{topology['kind']} {name}")
        if topology.get("routing") == "runtime":
            lines.append(f"{indent}  Members selected at runtime")
        for node in topology.get("nodes", ()):
            details = ", ".join(node["depends_on"])
            row = f"{indent}  {node['id']} [{node.get('member', node['kind'])}]"
            if details:
                row += f" after {details}"
            if node.get("conditional"):
                row += " (conditional)"
            lines.append(row)
        for member in topology.get("members", ()):
            visit(member["topology"], indent + "  ", prefix=f"{member['id']} · ")

    visit(report["topology"])
    if "oldest_available" in report:
        lines.append(f"Retained revisions start at {report['oldest_available']}")
    if "profile" in report:
        profile = report["profile"]
        name = json.dumps(profile["name"], ensure_ascii=True)
        version = json.dumps(profile["version"], ensure_ascii=True)
        lines.append(f"Profile declarations checked for {name} version {version}")
    if report.get("sample_input_checked"):
        lines.append("Sample input checked")
    if "changes" in report:
        changes = report["changes"]
        lines.append(f"Compared with adopted revision {changes['from_revision']}")
        for label in ("added", "removed", "modified"):
            lines.append(f"  {label.capitalize()} nodes: {', '.join(changes[label]) or 'none'}")
        if changes["proposal_changed"]:
            lines.append("  Proposal digest changed")
    return "\n".join(lines)


def preview_mermaid(report):
    """Render synthetic graph IDs and escaped labels from a preview report."""
    lines = ["flowchart TD"]
    ids = count()
    changes = report.get("changes", {})
    annotations = {
        node_id: state for state in ("added", "modified") for node_id in changes.get(state, ())
    }

    def label(value):
        value = "".join(char if char.isprintable() else " " for char in value)
        return re.sub(r"[^\w .-]", lambda match: f"#{ord(match[0])};", value)

    def visit(topology, title):
        group = f"n{next(ids)}"
        title = f"{title} ({topology['kind']})"
        if topology["kind"] == "agent":
            lines.append(f'{group}["{label(title)}"]')
            return
        if topology["routing"] == "runtime":
            title += " - runtime selection"
        lines.append(f'subgraph {group}["{label(title)}"]')
        nodes = topology.get("nodes", ())
        node_ids = {node["id"]: f"n{next(ids)}" for node in nodes}
        for node in nodes:
            title = f"{node['id']} ({node.get('member', node['kind'])})"
            if node.get("conditional"):
                title += " - conditional"
            if node["id"] in annotations:
                title += f" - {annotations[node['id']]}"
            lines.append(f'{node_ids[node["id"]]}["{label(title)}"]')
        for node in nodes:
            for source in node["depends_on"]:
                edge = " -. failure .-> " if source == node.get("on_failure_of") else " --> "
                lines.append(f"{node_ids[source]}{edge}{node_ids[node['id']]}")
        for member in topology.get("members", ()):
            child = member["topology"]
            visit(child, f"{member['id']} - {child['name']}")
        lines.append("end")

    title = report["topology"]["name"]
    if changes:
        title += f" - compared with revision {changes['from_revision']}"
    visit(report["topology"], title)
    return "\n".join(lines)
