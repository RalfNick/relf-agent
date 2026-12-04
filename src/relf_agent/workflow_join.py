"""Pure selection of a graph's durably completed parallel dependencies."""

from .errors import ValidationError

FAILURE_SOURCE = "$failure"
JOIN_SOURCE = "$join"
JOIN_FAILURES = {"provider_error", "validation_error", "completion_rejected"}
JOIN_TERMINAL = {"completed", "skipped", "failed"}


def quorum_sources(nodes):
    return {dep for node in nodes if "min_successes" in node for dep in node["depends_on"]}


def failure_sources(nodes):
    return {node["on_failure_of"] for node in nodes if "on_failure_of" in node}


def alternative_sources(nodes):
    return quorum_sources(nodes) | failure_sources(nodes)


def winners(dependencies, minimum, states):
    completed = [dep for dep in dependencies if states[dep]["state"] == "completed"]
    return sorted(completed, key=lambda dep: states[dep]["completion_order"])[:minimum]


def admitted_dependencies(node, states):
    minimum = node.get("min_successes")
    if minimum is None:
        return node["depends_on"]
    state = states[node["id"]]
    if state["state"] == "skipped":
        return ()
    return state["joined"] if "joined" in state else winners(node["depends_on"], minimum, states)


def validate_read_only(names, tools):
    if any(tools.get(name, {}).get("effect") != "read_only" for name in names):
        raise ValidationError("Workflow quorum and failure sources require read-only tools")


def validate_alternative_tools(nodes, tools):
    sources = alternative_sources(nodes)
    for node in nodes:
        if node["id"] in sources:
            name = node.get("tool")
            if node.get("executor") is not None:
                name = "__relf_node__:" + node["executor"]
            validate_read_only(
                [name] if name else (node.get("agent") or {}).get("tools", ()), tools
            )
