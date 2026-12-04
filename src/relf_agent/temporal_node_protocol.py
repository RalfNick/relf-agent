"""Fixed node metadata and original parent/child envelopes; no execution I/O."""

from dataclasses import asdict

from .errors import DefinitionMismatch, ValidationError
from .schema_validation import is_valid
from .tool_output_policy import _CONFIG, _PARENT_PUBLICATION_PROTOCOL, ToolOutputPolicy
from .types import Scope, canonical, credits, digest
from .workflow_executors import NodeExecutorSpec, _embedded_schema, is_alias

MARKER = "workflow_node"
DEPLOYMENT_PROTOCOL = "deployment_workflow_node_protocol"
SESSION_PROTOCOL = "workflow_node_session_protocol"
DIRECT_PROTOCOL = "workflow_direct_tool_protocol"
DIRECT_INPUT_PROTOCOL = "workflow_direct_input_protocol"


def graph_tool_child(name, manifest):
    return name is not None and (is_alias(name) or manifest.get(DIRECT_PROTOCOL) == 1)


def direct_input(name, manifest):
    release = manifest.get(DIRECT_INPUT_PROTOCOL)
    return type(release) is dict and name in release.get("tools", ())


def direct_tool_manifest(name, manifest):
    tool = manifest.get("tools", {}).get(name)
    if (
        manifest.get(DIRECT_PROTOCOL) != 1
        or is_alias(name)
        or type(tool) is not dict
        or type(tool.get("config")) is not dict
        or "delegated_runner" in tool["config"]
        or (name in manifest.get("user_input_tools", {}) or "user_input" in tool["config"])
        and not direct_input(name, manifest)
    ):
        raise DefinitionMismatch("Workflow requires an ordinary Tool or an enabled input Tool")
    return tool


def validate_prepared_arguments(body, manifest, arguments):
    tool = direct_tool_manifest(body["definition"]["steps"][0]["tool"], manifest)
    original = body["input"]
    if (
        type(original) is not dict
        or type(arguments) is not dict
        or not is_valid(arguments, tool["input_schema"])
        or any(
            key not in arguments or canonical(arguments[key]) != canonical(value)
            for key, value in original.items()
        )
    ):
        raise DefinitionMismatch("Original Workflow Tool arguments changed during preparation")


def is_node_request(request):
    return (
        type(request) is dict
        and type(request.get("definition")) is dict
        and request["definition"].get("kind") == "executor"
    )


def validate_protocol(manifest):
    if type(manifest) is not dict:
        raise DefinitionMismatch("Temporal nodes require a fixed runtime manifest")
    if DEPLOYMENT_PROTOCOL in manifest:
        deployment = manifest.get("deployment_admission_protocol")
        if (
            type(manifest[DEPLOYMENT_PROTOCOL]) is not int
            or manifest[DEPLOYMENT_PROTOCOL] != 1
            or manifest.get("workflow_node_protocol") != 1
            or type(deployment) is not dict
            or deployment.get("version") != 2
        ):
            raise DefinitionMismatch("Unsupported original deployment node protocol")
    if SESSION_PROTOCOL in manifest:
        deployment = manifest.get("deployment_admission_protocol")
        if (
            type(manifest[SESSION_PROTOCOL]) is not int
            or manifest[SESSION_PROTOCOL] != 1
            or manifest.get("workflow_node_protocol") != 1
            or manifest.get("session_protocol") != 1
            or "session_data_protocol" in manifest
            and "session_tree_protocol" not in manifest
            or "coding_execution_protocol" in manifest
            or deployment is not None
            and (type(deployment) is not dict or deployment.get("version") != 4)
        ):
            raise DefinitionMismatch(
                "Workflow node Sessions require the original History or external tree protocol"
            )
    direct = manifest.get(DIRECT_PROTOCOL)
    if DIRECT_PROTOCOL in manifest and (
        type(direct) is not int or direct != 1 or manifest.get("workflow_node_protocol") != 1
    ):
        raise DefinitionMismatch("Unsupported original direct Workflow Tool protocol")
    if DIRECT_INPUT_PROTOCOL in manifest:
        inputs = manifest[DIRECT_INPUT_PROTOCOL]
        if (
            direct != 1
            or manifest.get("user_input_protocol") != 1
            or type(manifest.get("user_input_tools")) is not dict
            or type(inputs) is not dict
            or set(inputs) != {"version", "tools"}
            or type(inputs["version"]) is not int
            or inputs["version"] != 1
            or type(inputs["tools"]) is not list
            or not inputs["tools"]
            or any(
                type(name) is not str or name not in manifest["user_input_tools"]
                for name in inputs["tools"]
            )
            or inputs["tools"] != sorted(set(inputs["tools"]))
        ):
            raise DefinitionMismatch(
                "Direct Workflow input requires its original input registration"
            )
    if "workflow_node_protocol" not in manifest and "workflow_nodes" not in manifest:
        return
    value = manifest.get("workflow_nodes")
    if (
        type(manifest.get("workflow_node_protocol")) is not int
        or manifest["workflow_node_protocol"] != 1
        or manifest.get("kernel") != "temporal-3"
        or "tool_execution_protocol" not in manifest
        or type(value) is not dict
        or set(value) != {"protocol", "tool_executor", "registrations"}
        or type(value["protocol"]) is not int
        or value["protocol"] != 1
        or type(value["tool_executor"]) is not dict
        or not value["tool_executor"]
        or type(value["registrations"]) is not dict
        or (not value["registrations"] and direct != 1)
    ):
        raise DefinitionMismatch("Unsupported original Temporal node protocol")
    from .temporal_state import validate_schema_references

    aliases = {name for name in manifest.get("tools", {}) if is_alias(name)}
    if aliases != set(value["registrations"]):
        raise DefinitionMismatch("Temporal node tools differ from their fixed registrations")
    for alias, registration in value["registrations"].items():
        try:
            if (
                type(registration) is not dict
                or set(registration) != {"spec", "component", "implementation_digest"}
                or type(registration["component"]) is not dict
                or not registration["component"]
                or type(registration["implementation_digest"]) is not str
                or len(registration["implementation_digest"]) != 64
                or any(c not in "0123456789abcdef" for c in registration["implementation_digest"])
            ):
                raise DefinitionMismatch("Invalid original node component metadata")
            spec = NodeExecutorSpec(**registration["spec"])
            tool = manifest["tools"][alias]
            config = tool["config"]
            if type(config) is not dict:
                raise DefinitionMismatch("Invalid fixed Temporal node Tool configuration")
            fixed_config = {"node_executor": registration}
            if _CONFIG in config:
                publication = ToolOutputPolicy.from_dict(config[_CONFIG]).to_dict()
                if publication["protocol"] != _PARENT_PUBLICATION_PROTOCOL:
                    raise DefinitionMismatch("Unsupported fixed node output policy")
                fixed_config[_CONFIG] = publication
            if alias != "__relf_node__:" + spec.name or (
                tool["name"] != alias
                or config != fixed_config
                or any(
                    tool[field] != getattr(spec, field)
                    for field in ("description", "version", "effect", "requires_approval", "cost")
                )
                or tool["input_schema"]
                != {
                    "type": "object",
                    "properties": {
                        "input": _embedded_schema(spec.input_schema),
                        "config": {
                            "allOf": [{"type": "object"}, _embedded_schema(spec.config_schema)]
                        },
                    },
                    "required": ["input", "config"],
                    "additionalProperties": False,
                }
            ):
                raise DefinitionMismatch("Temporal node registration and Tool metadata disagree")
            validate_schema_references(spec.output_schema)
        except (KeyError, TypeError, ValueError) as exc:
            raise DefinitionMismatch("Invalid fixed Temporal node registration") from exc
    canonical(value)


def _text(value):
    return type(value) is str and bool(value.strip()) and len(value) <= 1024


def child_request(state, node, value, budget):
    key = f"{state.planning_revision}:{node.id}"
    command = "ralf-child:" + digest([state.scope, state.run_id, key])
    run_id = "ralf-temporal-" + digest([state.scope, command])
    alias = node.tool
    body = {
        "definition": {
            "kind": "executor",
            "name": node.id,
            "version": state.manifest["tools"][alias]["version"],
            "steps": [{"tool": alias, "output_schema": node.output_schema}],
        },
        "input": value,
        "budget": budget,
        "session_id": None,
        MARKER: {
            "version": 1,
            "scope": state.scope,
            "parent_run_id": state.run_id,
            "parent_execution_epoch": state.epoch,
            "parent_release_digest": state.release_digest,
            "node_id": node.id,
            "planning_revision": state.planning_revision,
            "run_id": run_id,
            "command_id": command,
        },
    }
    if state.manifest.get(SESSION_PROTOCOL) == 1:
        observer = state.request.get("session_turn", state.request.get("session_observer"))
        if observer is not None:
            # The executor only receives explicit graph input; its Session
            # proof participates in publication without inheriting model data.
            body.update(
                session_observer={"coordinator_id": observer["coordinator_id"]}, session_history=[]
            )
    validate_node_request(body, state.manifest)
    return body


def validate_node_request(request, manifest):
    validate_protocol(manifest)
    if not is_node_request(request) or manifest.get("workflow_node_protocol") != 1:
        raise DefinitionMismatch("Executor children require their original node release")
    try:
        fields = {"definition", "input", "budget", "session_id", MARKER}
        if "session_observer" in request and manifest.get(SESSION_PROTOCOL) == 1:
            from .temporal_session_state import validate_history

            validate_history(request, manifest, request[MARKER]["scope"])
            if request["session_history"] != [] or request["session_observer"] is None:
                raise ValidationError("Node Session observer must not carry conversation history")
            fields.update({"session_observer", "session_history"})
        if "deadline_parent" in request:
            from .temporal_absolute_deadlines import parent_proof, validate

            validate(request, manifest)
            origin = request[MARKER]
            if request["deadline_parent"] != parent_proof(
                origin["parent_run_id"], origin["parent_execution_epoch"]
            ):
                raise DefinitionMismatch("Node deadline differs from its original parent")
            fields.update({"deadline_at", "deadline_parent"})
        if set(request) != fields:
            raise ValidationError("Node child has unsupported request fields")
        definition, origin = request["definition"], request[MARKER]
        if (
            set(definition) != {"kind", "name", "version", "steps"}
            or type(definition["steps"]) is not list
            or len(definition["steps"]) != 1
            or type(origin) is not dict
            or set(origin)
            != {
                "version",
                "scope",
                "parent_run_id",
                "parent_execution_epoch",
                "parent_release_digest",
                "node_id",
                "planning_revision",
                "run_id",
                "command_id",
            }
            or type(origin["version"]) is not int
            or origin["version"] != 1
            or any(
                not _text(origin[name])
                for name in (
                    "parent_run_id",
                    "parent_execution_epoch",
                    "node_id",
                    "run_id",
                    "command_id",
                )
            )
            or type(origin["planning_revision"]) is not int
            or origin["planning_revision"] < 0
            or request["session_id"] is not None
            or definition["name"] != origin["node_id"]
            or type(origin["parent_release_digest"]) is not str
            or len(origin["parent_release_digest"]) != 64
            or any(c not in "0123456789abcdef" for c in origin["parent_release_digest"])
        ):
            raise ValidationError("Invalid original node child request")
        scope = asdict(Scope(**origin["scope"]))
        if scope != origin["scope"]:
            raise ValidationError("Invalid original node Scope")
        command = "ralf-child:" + digest(
            [scope, origin["parent_run_id"], f"{origin['planning_revision']}:{origin['node_id']}"]
        )
        if origin["command_id"] != command or origin["run_id"] != "ralf-temporal-" + digest(
            [scope, command]
        ):
            raise DefinitionMismatch("Node child lost its original parent-derived identity")
        step = definition["steps"][0]
        if type(step) is not dict or set(step) != {"tool", "output_schema"}:
            raise ValidationError("A node child requires one registered Tool step")
        name = step["tool"]
        if is_alias(name):
            registered = manifest["workflow_nodes"]["registrations"][name]["spec"]
            if definition["version"] != registered["version"]:
                raise DefinitionMismatch("Node child version differs from its fixed registration")
            if type(request["input"]) is not dict or set(request["input"]) != {"input", "config"}:
                raise ValidationError("Node child requires separate complete input and config")
            if not is_valid(request["input"], manifest["tools"][name]["input_schema"]):
                raise ValidationError("Node child input/config differ from the registered Schema")
        else:
            tool = direct_tool_manifest(name, manifest)
            if definition["version"] != tool["version"]:
                raise DefinitionMismatch("Node child version differs from its fixed Tool")
            if request["budget"] != tool["cost"]:
                raise DefinitionMismatch("Node child budget differs from its fixed Tool cost")
        from .temporal_state import validate_schema_references
        from .workflow import _schema

        _schema(step["output_schema"])
        validate_schema_references(step["output_schema"])
        credits(request["budget"])
        canonical(request)
    except (KeyError, TypeError, ValueError) as exc:
        raise ValidationError("Malformed original node child request") from exc
    return request


def validate_node_identity(request, scope, run_id, command_id):
    origin = request[MARKER]
    if origin["scope"] != scope or origin["run_id"] != run_id or origin["command_id"] != command_id:
        raise DefinitionMismatch("Node Workflow identity differs from its accepted parent intent")


def validate_graph(graph, request, manifest):
    if "workflow_node_protocol" not in manifest and any(node.agent is None for node in graph.nodes):
        raise ValidationError("Temporal graph supports Agent nodes only")
    nodes = [node for node in graph.nodes if node.agent is None]
    if any(node.executor is None and not graph_tool_child(node.tool, manifest) for node in nodes):
        raise ValidationError("Temporal graph requires a supported Agent, executor or Tool node")
    if not nodes:
        return
    validate_protocol(manifest)
    if manifest.get("workflow_node_protocol") != 1:
        raise DefinitionMismatch("Temporal executor graph requires its original node release")
    session = (
        "session_turn" in request
        or "session_observer" in request
        or bool(request.get("session_history"))
    )
    from .temporal_native_session_fork import NATIVE_RECALL
    from .temporal_native_session_fork import supported as native_fork_supported

    lineage = request.get("session_lineage")
    native_lineage = (
        type(lineage) is dict and NATIVE_RECALL in lineage and native_fork_supported(manifest)
    )
    if (
        "session_native_history" in request
        and SESSION_PROTOCOL not in manifest
        or "session_root_snapshot" in request
        and "session_lineage" not in request
        or "session_lineage" in request
        and (
            SESSION_PROTOCOL not in manifest
            or "session_tree_protocol" not in manifest
            and not native_lineage
        )
        or session
        and SESSION_PROTOCOL not in manifest
        or "coding_composition_protocol" in manifest
        or (
            "deployment_admission_protocol" in manifest
            and DEPLOYMENT_PROTOCOL not in manifest
            and SESSION_PROTOCOL not in manifest
        )
    ):
        raise ValidationError(
            "Temporal executor graphs require the supported stateless composition"
        )
    from .governance import TemporalExecutionPolicy
    from .temporal_state import validate_schema_references

    policy = (
        TemporalExecutionPolicy.from_identity(manifest["execution_policy"])
        if "execution_policy" in manifest
        else TemporalExecutionPolicy()
    )

    for node in nodes:
        name = "__relf_node__:" + node.executor if node.executor is not None else node.tool
        if policy.allowed_tools is not None and name not in policy.allowed_tools:
            raise ValidationError("Tool forbidden by execution policy")
        if node.executor is None:
            direct_tool_manifest(name, manifest)
            continue
        alias = name
        try:
            registration = manifest["workflow_nodes"]["registrations"][alias]
        except KeyError as exc:
            raise DefinitionMismatch("Temporal node executor is not registered") from exc
        if not is_valid(node.config, registration["spec"]["config_schema"]):
            raise ValidationError("Node config does not match its registered Schema")
        validate_schema_references(node.output_schema)


def action_id(request):
    return request[MARKER]["run_id"] + ":tool:0:executor"


def validate_node_envelope(request, manifest):
    if type(request) is not dict:
        raise ValidationError("Node activity requires a fixed request object")
    if type(manifest) is not dict:
        raise DefinitionMismatch("Node activity requires its fixed runtime manifest")
    alias = request.get("tool")
    if "node_request" not in request:
        if manifest.get("workflow_node_protocol") == 1 and is_alias(alias):
            raise DefinitionMismatch("Private node Tool requires its original child request")
        return
    if not graph_tool_child(alias, manifest) or manifest.get("workflow_node_protocol") != 1:
        raise DefinitionMismatch("Tool cannot import a private node request")
    body = validate_node_request(request["node_request"], manifest)
    if direct_input(alias, manifest):
        raise DefinitionMismatch("Workflow input must be adopted by its original History")
    if alias != body["definition"]["steps"][0]["tool"]:
        raise DefinitionMismatch("Node envelope selected another registered executor")
    origin = body[MARKER]
    from .temporal_bindings import request_release_digest

    expected_action = action_id(body)
    arguments = body["input"]
    if not is_alias(alias):
        arguments = request.get("arguments")
        validate_prepared_arguments(body, manifest, arguments)
    operation = {
        "run_id": origin["run_id"],
        "action_id": expected_action,
        "scope": origin["scope"],
        "tool": manifest["tools"][alias],
        "arguments": arguments,
    }
    if (
        request.get("runtime_manifest") != manifest
        or request.get("scope") != origin["scope"]
        or request.get("run_id") != origin["run_id"]
        or request.get("action_id") != expected_action
        or request.get("attempt_id") != expected_action + ":attempt:1"
        or request.get("effect_key")
        != "ralf-temporal:" + digest([origin["scope"], origin["run_id"], expected_action])
        or request.get("operation_digest") != digest(operation)
        or request.get("arguments") != arguments
        or alias != body["definition"]["steps"][0]["tool"]
        or request.get("tool_manifest") != manifest["tools"][alias]
        or request.get("release_digest") != request_release_digest(body, manifest)
        or not _text(request.get("execution_epoch"))
        or "step_bindings" in request
    ):
        raise DefinitionMismatch("Node envelope differs from its original child execution")
