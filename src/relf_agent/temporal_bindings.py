"""Versioned scoped selections; no clients or alternate authority in History."""

import copy
import math
from dataclasses import asdict
from types import SimpleNamespace

from .binding_types import BINDING_ROLES, AgentBindingDescriptor, BindingSelection
from .errors import AuthorizationDenied, DefinitionMismatch, ValidationError
from .temporal_state import detached
from .types import Scope, digest, submission_request

ROLES = frozenset(
    {
        "provider",
        "context",
        "knowledge",
        "tool_set",
        "stage_policy",
        "facts",
        "limits",
        "verifier",
        "decision_policy",
        "session",
        "workspace",
        "skills",
        "sandbox",
        "artifacts",
        "model_history",
        "runner",
    }
)
_DEFAULT_STEP_BINDINGS = AgentBindingDescriptor()


def key(role, selection):
    return digest([role, selection.component_id, selection.version])


def provider_alias(selection):
    return "binding:" + key("provider", selection)


def coding_enabled(manifest):
    if not isinstance(manifest, dict) or "coding_execution_protocol" not in manifest:
        return False
    from .temporal_coding_protocol import validate_protocol

    validate_protocol(manifest)
    return True


def reject_runner_descriptor(descriptor, manifest=None):
    if isinstance(descriptor, dict) and "runner" in descriptor:
        if not coding_enabled(manifest):
            raise ValidationError("Temporal Runner bindings require original History integration")


def normalize_request(request, manifest=None):
    from .binding_definitions import AgentDefinition, BoundDefinition, decode_definition

    value = request["definition"]
    if value["kind"] not in {"bound_agent", "bound_definition"}:
        return detached(request)
    wrapper = decode_definition(value)
    if isinstance(wrapper, AgentDefinition):
        spec, selections = wrapper.spec, {"agent": wrapper.bindings.to_dict()}
    elif isinstance(wrapper, BoundDefinition):
        spec, selections = (
            wrapper.definition,
            {k: v.to_dict() for k, v in wrapper.agent_bindings.items()},
        )
    for descriptor in selections.values():
        reject_runner_descriptor(descriptor, manifest)
    result = submission_request(
        spec, request["input"], budget=request["budget"], session_id=request["session_id"]
    )
    if "vision_images" in request:
        result["vision_images"] = detached(request["vision_images"])
    result["agent_bindings"] = selections
    return result


def step_descriptor(request, node):
    path = "agent" if request["definition"]["kind"] == "agent" else f"sequence/steps/{node}"
    selections = request.get("agent_bindings", {})
    if type(selections) is dict:
        if path in selections:
            return detached(selections[path])
        return _DEFAULT_STEP_BINDINGS.to_dict()
    return detached(selections.get(path, AgentBindingDescriptor().to_dict()))


def validate_descriptor(manifest, descriptor, scope=None):
    reject_runner_descriptor(descriptor, manifest)
    descriptor = AgentBindingDescriptor.from_dict(descriptor)
    records = manifest.get("binding_catalog", {}).get("records", {})
    for role in (*BINDING_ROLES, "model_history"):
        choice = getattr(descriptor, role)
        if choice.mode == "inherit":
            continue
        if role not in ROLES or (
            choice.selector and role not in {"facts", "knowledge", "session", "artifacts"}
        ):
            raise ValidationError("Unsupported Temporal binding role or resource selector")
        if choice.mode == "disabled" and manifest.get("parent_completion_protocol") == 1:
            # The explicit new parent protocol permits disabling absent
            # auxiliary ports; it grants no resource or execution capability.
            continue
        if role == "artifacts":
            from .temporal_artifact_bindings import validate_protocol

            validate_protocol(manifest)
            if manifest.get("artifacts_binding_protocol") != 1:
                raise DefinitionMismatch(
                    "Artifact selection requires its original Temporal protocol"
                )
        if role == "skills" and (
            type(manifest.get("skills_binding_protocol")) is not int
            or manifest["skills_binding_protocol"] != 1
        ):
            raise DefinitionMismatch("Skills selection requires its original Temporal protocol")
        if role == "sandbox" and (
            type(manifest.get("sandbox_binding_protocol")) is not int
            or manifest["sandbox_binding_protocol"] != 1
        ):
            raise DefinitionMismatch("Sandbox selection requires its original Temporal protocol")
        if role == "workspace" and (
            type(manifest.get("workspace_binding_protocol")) is not int
            or manifest["workspace_binding_protocol"] not in {1, 2}
        ):
            raise DefinitionMismatch("Workspace selection requires its original Temporal protocol")
        if choice.mode == "ref":
            record = records.get(key(role, choice))
            if record is None or record["role"] != role:
                raise DefinitionMismatch("Original Temporal binding version unavailable")
            configuration = record["configuration"]
            if role == "artifacts":
                identity = record["identity"]
                if set(choice.selector) - {"namespace"}:
                    raise ValidationError("Artifact selector supports only namespace")
                namespace = choice.selector.get("namespace", identity["default_namespace"])
                if namespace not in identity["namespaces"]:
                    raise AuthorizationDenied("Artifact namespace is not approved by the host")
            if role in {"facts", "knowledge", "session"}:
                identity = (
                    configuration["facts_context"]["identity"]
                    if role == "facts"
                    else record["identity"]
                )
                if identity.get("kind") == role + "-binding-resource":
                    if role == "knowledge" and manifest.get("knowledge_protocol") != 1:
                        raise DefinitionMismatch("Scoped Knowledge requires its original protocol")
                    if set(choice.selector) - {"namespace"}:
                        raise ValidationError("Data selector supports only namespace")
                    namespace = choice.selector.get("namespace", identity["default_namespace"])
                    if namespace not in identity["namespaces"]:
                        raise AuthorizationDenied("Data namespace is not authorized by the host")
                elif choice.selector:
                    raise ValidationError("Data selectors require a host namespace resource")
            memory = configuration.get("managed_memory", {}).get("policy", {})
            context = configuration.get("managed_context", {}).get("policy", {})
            if scope is not None and (
                (memory and memory["scope"] != scope)
                or (context.get("kind") == "managed-data-context" and context["scope"] != scope)
            ):
                raise AuthorizationDenied("Selected Temporal component belongs to another Scope")
            if scope is not None and record["scope"] != scope:
                raise AuthorizationDenied("Temporal binding belongs to another Scope")
    return descriptor


def _plain_binding_inputs(manifest, selections, scope=None):
    """Bounded eligibility only; unusual Python inputs retain the original path."""
    pending = [(manifest, 0), (selections, 0), (scope, 0)]
    seen, remaining = set(), 32768
    while pending:
        value, depth = pending.pop()
        remaining -= 1
        if remaining < 0 or depth > 64:
            return False
        kind = type(value)
        if value is None or kind is str or kind is int or kind is bool:
            continue
        if kind is float:
            if not math.isfinite(value):
                return False
            continue
        if (kind is not dict and kind is not list) or id(value) in seen:
            return False
        seen.add(id(value))
        if len(value) + len(pending) > remaining:
            return False
        if kind is dict:
            for name, item in value.items():
                if type(name) is not str:
                    return False
                pending.append((item, depth + 1))
        else:
            pending.extend((item, depth + 1) for item in value)
    return True


def validate_bindings(request, manifest, scope=None):
    from .binding_paths import agent_paths

    selections = request.get("agent_bindings", {})
    if not isinstance(selections, dict) or set(selections) - set(
        agent_paths(request["definition"])
    ):
        raise ValidationError("Temporal binding path does not name an actual declared Agent")
    if selections and manifest["kernel"] != "temporal-3":
        raise DefinitionMismatch("Per-Agent bindings require temporal-3")
    protocol = manifest.get("deployment_admission_protocol") if type(manifest) is dict else None
    single_pass = (
        type(request) is dict
        and type(selections) is dict
        and bool(selections)
        and type(protocol) is dict
        and type(protocol.get("version")) is int
        and protocol["version"] == 4
        and "coding_execution_protocol" in manifest
        and _plain_binding_inputs(manifest, selections, scope)
    )
    for descriptor in selections.values():
        choices = validate_descriptor(manifest, descriptor, scope)
        if single_pass:
            _effective_manifest(manifest, choices)
        else:
            effective_manifest(manifest, descriptor)
    if selected_session_data(request, manifest) and (
        request["definition"]["kind"] not in {"agent", "sequence"}
        and "session_tree_protocol" not in manifest
        or (
            "session_save_protocol" not in manifest
            and any(k in request for k in ("session_history", "session_turn", "session_observer"))
        )
    ):
        raise ValidationError(
            "Temporal external Session writes/member addresses are not implemented"
        )
    if "session_save_protocol" in manifest:
        from .temporal_session_identity import validate_turn

        validate_turn(request, manifest, scope)
    memory = manifest.get("managed_memory")
    if memory is not None and scope is not None and memory["policy"]["scope"] != scope:
        raise AuthorizationDenied("Temporal memory belongs to another Scope")


def memory_registration(policy, providers):
    if policy is None:
        return None
    from .managed_memory import stage_identity
    from .temporal_activities import component_identity

    identity = stage_identity(policy, policy.scope)
    if identity["inspection"] != "exact-v1":
        raise ValidationError("Temporal memory requires exact fact inspection v1")
    if "selection" in identity:
        provider = providers.get(policy.provider)
        if provider is None:
            raise DefinitionMismatch("Memory selector provider unavailable")
        identity["selector_provider"] = component_identity(provider, ("complete",))
    from .component_fingerprint import executable_digest

    hooks = {
        "propose": executable_digest(policy.propose),
        "admit": executable_digest(policy.admission.validate),
    }
    if "selection" in identity:
        hooks.update(
            request=executable_digest(policy.request), select=executable_digest(policy.select)
        )
    return {
        "version": 1,
        "policy": identity,
        "implementation": hooks,
        "dispatch_admission": "history-1",
    }


def catalog_registration(runtime):
    catalog = runtime.binding_catalog
    if catalog is None:
        return None
    records = {}
    from .temporal_context import context_registration
    from .temporal_managed_context import registration

    for (role, component_id, version), (component, record) in sorted(catalog._entries.items()):
        if role not in ROLES:
            continue
        if role == "runner" and not getattr(runtime, "coding_execution", False):
            continue
        choice = BindingSelection.ref(component_id, version)
        component, record = catalog.resolve(role, choice, catalog.scope)
        extra = {}
        if role == "context":
            extra = {
                "context_builder": detached(component.identity),
                "context_registration": context_registration(component),
            }
            managed = registration(SimpleNamespace(context=component, providers=runtime.providers))
            if managed is not None:
                extra["managed_context"] = managed
        elif role == "knowledge":
            from .temporal_activities import component_identity

            extra["knowledge_context"] = component_identity(component, ("references", "validate"))
            from .binding_data import KnowledgeBindingResource

            original = catalog._entries[(role, component_id, version)][0]
            if isinstance(original, KnowledgeBindingResource):
                from .temporal_knowledge import KnowledgeRegistration

                extra["knowledge_registration"] = KnowledgeRegistration(original).identity
        elif role == "session":
            from .temporal_session_data import registration

            original = catalog._entries[(role, component_id, version)][0]
            extra["session_data"] = registration(original, runtime.session_query)
        elif role == "facts":
            from .temporal_facts import registration

            original = catalog._entries[(role, component_id, version)][0]
            extra["facts_context"] = registration(original)
        elif role == "stage_policy":
            extra["managed_memory"] = memory_registration(component, runtime.providers)
        elif role == "limits":
            from .temporal_limits import registration as limits_registration

            extra["agent_limits"] = limits_registration(component)
        elif role == "verifier":
            from .temporal_completion import registration as completion_registration

            extra["completion_verifier"] = completion_registration(component)
        elif role == "model_history":
            from .model_history import model_history_registration

            extra["model_history"] = model_history_registration(component)
            extra["model_history_protocol"] = (
                2 if component.identity.get("scope") == "session" else 1
            )
        elif role == "decision_policy":
            from .temporal_decision import registration as decision_registration

            extra.update(
                harness=detached(component.identity),
                decision_registration=decision_registration(component),
            )
        records[key(role, choice)] = {**record, "configuration": extra}
    return {"version": 1, "scope": asdict(catalog.scope), "records": records}


def effective_manifest(manifest, descriptor, *, scope=None):
    choices = validate_descriptor(manifest, descriptor, scope)
    return _effective_manifest(manifest, choices)


def _effective_manifest(manifest, choices):
    result = detached(manifest)
    if manifest.get("binding_protocol") in (
        8,
        9,
        10,
        11,
        12,
        13,
        14,
        15,
        16,
        17,
        18,
        19,
        20,
        21,
        22,
        23,
    ):
        if "model_history" in result:
            result["model_history_protocol"] = (
                2 if result["model_history"]["identity"].get("scope") == "session" else 1
            )
        else:
            result.pop("model_history_protocol", None)
    for role in (
        "context",
        "knowledge",
        "stage_policy",
        "facts",
        "verifier",
        "decision_policy",
        "session",
        "model_history",
    ):
        selection = getattr(choices, role)
        if selection.mode == "inherit":
            continue
        fields = {
            "context": ("context_builder", "context_registration", "managed_context"),
            "knowledge": ("knowledge_context", "knowledge_registration"),
            "stage_policy": ("managed_memory",),
            "facts": ("facts_context",),
            "verifier": ("completion_verifier",),
            "decision_policy": ("harness", "decision_registration"),
            "session": ("session_data",),
            "model_history": ("model_history", "model_history_protocol"),
        }[role]
        for field in fields:
            result.pop(field, None)
        if selection.mode == "ref":
            record = result["binding_catalog"]["records"][key(role, selection)]
            configuration = detached(record["configuration"])
            if (
                role == "knowledge"
                and record["identity"].get("kind") == "knowledge-binding-resource"
            ):
                configuration["knowledge_context"]["namespace"] = selection.selector.get(
                    "namespace", record["identity"]["default_namespace"]
                )
            if role == "session":
                configuration["session_data"]["namespace"] = selection.selector.get(
                    "namespace", configuration["session_data"]["identity"]["default_namespace"]
                )
            result.update(configuration)
    from .temporal_artifact_bindings import effective

    selected = effective(manifest, choices, result["context_builder"])
    if selected is not None:
        result.update(detached(selected))
    return result


def effective_step(step, manifest, descriptor):
    result = detached(step)
    choices = validate_descriptor(manifest, descriptor)
    if choices.provider.mode == "ref":
        result["provider"] = provider_alias(choices.provider)
    if choices.tool_set.mode == "ref":
        names = manifest["binding_catalog"]["records"][key("tool_set", choices.tool_set)][
            "identity"
        ]["names"]
        if not set(names) <= set(step["tools"]):
            raise AuthorizationDenied("Binding tool set exceeds declared Agent tool grants")
        result["tools"] = names
    elif choices.tool_set.mode == "disabled":
        result["tools"] = []
    if choices.workspace.mode != "inherit":
        from .binding_workspace import select_workspace_tools

        resource = None
        if choices.workspace.mode == "ref":
            resource = manifest["binding_catalog"]["records"][key("workspace", choices.workspace)][
                "identity"
            ]
        names = result["tools"]
        try:
            registrations = {name: manifest["tools"][name] for name in names}
        except KeyError:
            raise DefinitionMismatch("Original Workspace tool registrations unavailable") from None
        result["tools"] = list(select_workspace_tools(names, registrations, resource))
    if choices.skills.mode != "inherit":
        from .binding_skills import select_skill_tools

        resource = None
        if choices.skills.mode == "ref":
            resource = manifest["binding_catalog"]["records"][key("skills", choices.skills)][
                "identity"
            ]
        names = result["tools"]
        try:
            registrations = {name: manifest["tools"][name] for name in names}
        except KeyError:
            raise DefinitionMismatch("Original Skills tool registrations unavailable") from None
        result["tools"] = list(select_skill_tools(names, registrations, resource))
    if choices.sandbox.mode != "inherit":
        from .binding_sandbox import select_sandbox_tools

        resource = None
        if choices.sandbox.mode == "ref":
            resource = manifest["binding_catalog"]["records"][key("sandbox", choices.sandbox)][
                "identity"
            ]
        names = result["tools"]
        try:
            registrations = {name: manifest["tools"][name] for name in names}
        except KeyError:
            raise DefinitionMismatch("Original Sandbox tool registrations unavailable") from None
        result["tools"] = list(select_sandbox_tools(names, registrations, resource))
    validate_runner_tools(manifest, choices, result["tools"])
    return result


def validate_runner_tools(manifest, choices, names):
    """Compare selected grants to their original fixed Runner resource in History."""
    if not coding_enabled(manifest):
        return
    resources = []
    for name in names:
        try:
            marker = manifest["tools"][name].get("config", {}).get("delegated_runner")
        except KeyError:
            raise DefinitionMismatch("Original selected Tool registration unavailable") from None
        if marker is not None:
            if type(marker) is not dict or set(marker) != {"version", "runner"}:
                raise DefinitionMismatch("Original Coding Tool resource marker changed")
            if name not in manifest["coding_execution_protocol"]["tools"]:
                raise DefinitionMismatch(
                    "Selected Coding tool lacks original protocol registration"
                )
            resources.append(marker["runner"])
    choice = choices.runner
    if choice.mode == "disabled" and resources:
        raise AuthorizationDenied("Disabled Runner cannot grant a selected Coding tool")
    if not resources:
        if choice.mode == "ref":
            raise AuthorizationDenied("Selected Runner has no already-granted Coding tool")
        return
    if any(resource != resources[0] for resource in resources[1:]):
        raise ValidationError("Runner binding requires one unique selected Coding resource")
    if choice.mode == "ref":
        record = manifest["binding_catalog"]["records"][key("runner", choice)]
        if record["identity"].get("runner") != resources[0]:
            raise DefinitionMismatch("Selected Runner differs from original Coding tool resource")


def selected_runtime(runtime, request):
    if getattr(runtime, "_selected_host", None) is not None:
        return runtime
    descriptor = request.get("step_bindings", AgentBindingDescriptor().to_dict())
    choices = validate_descriptor(runtime.manifest, descriptor, request.get("scope"))
    view = copy.copy(runtime)
    view._selected_host = runtime
    view._manifest = effective_manifest(runtime.manifest, descriptor)
    for role, attr in (
        ("context", "context"),
        ("knowledge", "knowledge"),
        ("stage_policy", "stage_policy"),
        ("facts", "facts"),
        ("verifier", "verifier"),
        ("decision_policy", "harness"),
        ("session", "session_store"),
        ("model_history", "model_history"),
    ):
        selection = getattr(choices, role)
        if selection.mode == "ref":
            component, _ = runtime.binding_catalog.resolve(
                role, selection, Scope(**request["scope"])
            )
            setattr(view, attr, component)
        elif selection.mode == "disabled":
            setattr(view, attr, None)
    if choices.model_history.mode != "inherit":
        from .model_history import model_history_registration
        from .task_controls import _binding

        view._model_history_pin = view.model_history
        view._model_history_registration = (
            None if view.model_history is None else model_history_registration(view.model_history)
        )
        view._model_history_methods = (
            {}
            if view.model_history is None
            else {
                name: _binding(getattr(view.model_history, name))
                for name in view._model_history_registration["implementation"]
            }
        )
    if choices.artifacts.mode != "inherit" and not (
        choices.artifacts.mode == "disabled"
        and runtime.manifest.get("parent_completion_protocol") == 1
        and not getattr(view.context, "bind_artifacts", None)
    ):
        from .binding_runtime import AgentBindingResolver

        target = None
        if choices.artifacts.mode == "ref":
            target, _ = runtime.binding_catalog.resolve(
                "artifacts", choices.artifacts, Scope(**request["scope"])
            )
        view.context = AgentBindingResolver(runtime)._artifact_context(view.context, target)
        if view.context.identity != view._manifest["context_builder"]:
            raise DefinitionMismatch("Actual Artifact Context differs from fixed History selection")
    return view


def project_child(parent_request, member, request):
    if "session_native_history" in parent_request:
        native = detached(parent_request["session_native_history"])
        native["path"] += [
            parent_request["definition"]["kind"],
            "nodes" if parent_request["definition"]["kind"] == "graph" else "members",
            member,
        ]
        request = {**request, "session_native_history": native}
    if "session_history" in parent_request:
        request = {**request, "session_history": detached(parent_request["session_history"])}
        source = parent_request.get("session_turn", parent_request.get("session_observer"))
        if source is not None:
            request["session_observer"] = {"coordinator_id": source["coordinator_id"]}
    if "agent_bindings" not in parent_request or member in {"@planner", "@verifier"}:
        return request
    prefix = f"{parent_request['definition']['kind']}/" + (
        f"nodes/{member}"
        if parent_request["definition"]["kind"] == "graph"
        else f"members/{member}"
    )
    selections = parent_request["agent_bindings"]
    if request["definition"]["kind"] == "agent":
        values = {"agent": selections[prefix]} if prefix in selections else {}
    else:
        values = {
            p[len(prefix) + 1 :]: v for p, v in selections.items() if p.startswith(prefix + "/")
        }
    return {**request, "agent_bindings": detached(values)}


def request_release_digest(request, manifest):
    value = {"definition": request["definition"], "manifest": manifest}
    if "agent_bindings" in request:
        value["agent_bindings"] = request["agent_bindings"]
    return digest(value)


def capabilities(manifest):
    if "coding_composition_protocol" in manifest or manifest.get("binding_protocol") in (
        12,
        13,
        15,
        17,
        18,
        19,
        20,
        21,
        22,
        23,
    ):
        from .temporal_coding_composition_protocol import validate_protocol

        validate_protocol(manifest)
    configurations = [manifest] + [
        r["configuration"] for r in manifest.get("binding_catalog", {}).get("records", {}).values()
    ]
    return {
        **(
            {
                "managed_workflow_nodes": True,
                **(
                    {"workflow_direct_tools": True}
                    if manifest.get("workflow_direct_tool_protocol") == 1
                    else {}
                ),
                "workflow_node_sessions": manifest.get("workflow_node_session_protocol") == 1,
                **(
                    {"deployment_workflow_nodes": True}
                    if manifest.get("deployment_workflow_node_protocol") == 1
                    else {}
                ),
            }
            if manifest.get("workflow_node_protocol") == 1
            else {}
        ),
        "context_read_lifetime": "context_read_protocol" in manifest,
        "per_agent_bindings": manifest["kernel"] == "temporal-3",
        "automatic_memory": any("managed_memory" in c for c in configurations),
        "automatic_context_compression": any("managed_context" in c for c in configurations),
        "large_tool_result_offload": any(
            c.get("managed_context", {}).get("policy", {}).get("kind") == "managed-data-context"
            for c in configurations
        ),
        "facts_recall": any("facts_context" in c for c in configurations),
        "rag": any("knowledge_context" in c for c in configurations),
        "agent_limits": manifest.get("limits_protocol") == 1,
        "completion_verification": manifest.get("completion_protocol") == 1,
        **(
            {"parent_completion_verification": True}
            if manifest.get("parent_completion_protocol") == 1
            else {}
        ),
        "custom_harness": manifest.get("decision_protocol") == 1,
        "session_data_reads": manifest.get("session_data_protocol") == 1,
        "session_data_writes": "session_save_protocol" in manifest,
        "external_session_store": False,
        **(
            {
                "coding_composition": "bounded-recursive-orchestration"
                if manifest.get("binding_protocol") == 23
                else "bounded-agent-orchestration"
                if manifest.get("binding_protocol") in (17, 19, 21, 23)
                else "bounded-agent-graph"
            }
            if manifest.get("binding_protocol") in (13, 15, 17, 19, 21, 23)
            and "coding_composition_protocol" in manifest
            else {}
        ),
    }


def _session_data_for_path(manifest, selections, path):
    if type(manifest) is not dict or type(selections) is not dict:
        descriptor = selections.get(path, AgentBindingDescriptor().to_dict())
        return effective_manifest(manifest, descriptor).get("session_data")
    if path in selections:
        return effective_manifest(manifest, selections[path]).get("session_data")
    # An implicit Agent inherits the already validated host Session. Its
    # selection does not need a detached copy of the entire host Release.
    return detached(manifest.get("session_data"))


def selected_session_data(request, manifest):
    from .binding_paths import agent_paths

    selections = request.get("agent_bindings", {})
    values = [
        data
        for path in agent_paths(request["definition"])
        if (data := _session_data_for_path(manifest, selections, path)) is not None
    ]

    # Model planners are managed child Agents and inherit host capabilities.
    # They are absent from the public member binding paths.
    def visit(definition):
        if definition.get("completion_policy") is not None:
            stage = (
                manifest.get("parent_completion_policies", {})
                .get(definition["completion_policy"], {})
                .get("effective_agent_release")
            )
            if stage is not None:
                selected = _session_data_for_path(manifest, stage["agent_bindings"], "agent")
                if selected is not None:
                    values.append(selected)
        if definition.get("kind") == "dynamic":
            planner = (
                manifest.get("orchestration", {}).get("planners", {}).get(definition["planner"], {})
            )
            if planner.get("agent") is not None and manifest.get("session_data") is not None:
                values.append(manifest["session_data"])
        for member in definition.get("members", {}).values():
            visit(member)

    visit(request["definition"])
    return values
