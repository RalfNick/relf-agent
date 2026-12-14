"""One deployment acceptance owns Coding index, close and quota across scopes."""

import copy
from dataclasses import asdict

import pytest

from relf_agent import ToolSpec
from relf_agent.errors import CapacityExceeded, DefinitionMismatch, ValidationError
from relf_agent.temporal_deployment_admission import root_run_id
from relf_agent.temporal_state import TemporalCommandRegistryState
from relf_agent.temporal_tool_execution import notification_identity
from relf_agent.types import digest
from tests.test_temporal_deployment_public_registry import NAMESPACE, POLICY, setup


def registry():
    return TemporalCommandRegistryState(
        admission_policy=POLICY.identity, namespace=NAMESPACE, admission_protocol=3
    )


def coding_request():
    from relf_agent.temporal_absolute_deadlines import PUBLIC_PROTOCOL
    from relf_agent.temporal_deployment_checkpoint_fork import PROTOCOL
    from relf_agent.temporal_deployment_protocol import CODING_SOURCE_FILES
    from tests.test_temporal_coding_configuration import manifest

    _, request = setup()
    envelope = request["root_admission"]["submission"]
    release = envelope["manifest"]
    release.pop(PROTOCOL, None)
    release.pop(PUBLIC_PROTOCOL, None)
    native = manifest()
    release.update(native)
    release["tools"] = {
        name: {
            **asdict(ToolSpec(name, name, {"type": "object"}, config=value["config"])),
            "implementation_digest": "c" * 64,
        }
        for name, value in native["tools"].items()
    }
    release["tool_execution_protocol"] = {
        "version": 1,
        "owner": {"kind": "original-test-owner", "version": "1"},
        "implementation": {name: "d" * 64 for name in ("execute", "wait", "aclose")},
        "notifications": notification_identity(),
    }
    release["deployment_admission_protocol"].update(
        version=3, implementation={name: "e" * 64 for name in CODING_SOURCE_FILES}
    )
    request["root_admission"]["manifest_digest"] = digest(release)
    return request


def scoped(request, **fields):
    return {
        **{k: copy.deepcopy(request[k]) for k in ("scope", "admission_policy", "namespace")},
        "manifest_digest": request["root_admission"]["manifest_digest"],
        **fields,
    }


def candidate_query(request):
    return scoped(request, kind="coding_composition_candidates")


def admission_query(request):
    return scoped(
        request,
        kind="coding_composition_admission",
        command_id=request["command_id"],
        run_id=request["target"],
        request_digest=request["payload_digest"],
    )


def test_registry_three_serves_ordinary_two_without_another_quota():
    state = registry()
    _, first = setup()
    receipt = state.reserve(first)
    assert receipt["target"] == first["target"]
    assert state.coding_candidates(candidate_query(first)) == []
    second = copy.deepcopy(first)
    second["scope"]["principal"] = "second"
    second["target"] = root_run_id(POLICY.deployment_id, second["scope"], second["command_id"])
    with pytest.raises(CapacityExceeded):
        state.reserve(second)
    assert len(state.deployment.roots) == 1


@pytest.mark.parametrize("version", [3, 4])
def test_mixed_registry_reuses_retired_scope_without_indexing_fork_as_coding(version):
    from relf_agent import (
        AgentSpec,
        DeploymentAdmissionPolicy,
        GraphNode,
        GraphWorkflowSpec,
        TemporalRuntime,
        ToolRegistry,
    )
    from relf_agent.temporal_deployment_checkpoint_fork import MARKER, original_submission
    from relf_agent.types import submission_request
    from tests.test_temporal_deployment_public_registry import Provider

    policy = DeploymentAdmissionPolicy(POLICY.deployment_id, max_active_root_runs=2)
    state = TemporalCommandRegistryState(
        admission_policy=policy.identity,
        namespace=NAMESPACE,
        admission_protocol=version,
        **({"registry_execution_epoch": "registry-epoch"} if version == 4 else {}),
    )
    release = TemporalRuntime(
        providers={"default": Provider()},
        tools=ToolRegistry(),
        admission_policy=policy,
    ).orchestration_release
    graph = GraphWorkflowSpec(
        "ordinary", [GraphNode("original", agent=AgentSpec("node", "Answer"))]
    )
    _, source = setup()
    scope = source["scope"]
    request = submission_request(graph, "task", budget=4)
    source.update(
        command_id="source",
        target=root_run_id(policy.deployment_id, scope, "source"),
        admission_policy=policy.identity,
        payload_digest=digest(request),
    )
    source["root_admission"]["submission"].update(request=request, manifest=release)
    source["root_admission"]["manifest_digest"] = digest(release)
    root = state.reserve(source)["root_admission"]
    binding = {
        "scope": scope,
        "namespace": NAMESPACE,
        "admission_policy": policy.identity,
        "execution_epoch": "original-epoch",
        **{
            key: root[key]
            for key in ("command_id", "run_id", "request_digest", "manifest_digest", "proof_digest")
        },
    }
    bound = state.bind_deployment_root(binding)
    fork = copy.deepcopy(source)
    fork.update(command_id="fork", target=root_run_id(policy.deployment_id, scope, "fork"))
    intent = {
        "source": {
            "run_id": root["run_id"],
            "node_id": "original",
            "release_digest": digest(release),
        },
        "budget": 4,
    }
    payload = fork["root_admission"]["submission"]["request"]
    payload[MARKER] = {
        "version": 1,
        "intent": intent,
        "epoch": "original-epoch",
        "digest": digest("checkpoint"),
    }
    fork["payload_digest"] = digest(payload)
    with pytest.raises(ValidationError, match="original retired source"):
        state.reserve(fork)
    certificate = {
        "version": 1,
        "terminal_state": "succeeded",
        "children": [],
        "original_execution_epoch": "original-epoch",
        **{
            k: binding[k]
            for k in (
                "scope",
                "run_id",
                "namespace",
                "command_id",
                "execution_epoch",
                "request_digest",
                "manifest_digest",
            )
        },
        **{k: digest(k) for k in ("admission_digest", "receipt_digest", "closure_digest")},
    }
    certificate["proof_digest"] = digest(certificate)
    state.deployment.commit_deployment_release(
        {**binding, "certificate": certificate},
        {"root": bound, "certificate": certificate},
    )
    stale = copy.deepcopy(fork)
    stale_payload = stale["root_admission"]["submission"]["request"]
    stale_payload[MARKER]["epoch"] = "unrelated-epoch"
    stale["payload_digest"] = digest(stale_payload)
    with pytest.raises(ValidationError, match="original retired source"):
        state.reserve(stale)

    coding = coding_request()
    coding["admission_policy"] = policy.identity
    selected = coding["root_admission"]["submission"]["manifest"]
    selected["deployment_admission_protocol"]["policy"] = policy.identity
    coding["root_admission"]["manifest_digest"] = digest(selected)
    state.reserve(coding)
    accepted = state.reserve(fork)
    query = {
        "scope": scope,
        "namespace": NAMESPACE,
        "admission_policy": policy.identity,
        "command_id": "fork",
        "intent": intent,
    }
    assert original_submission(state.deployment, query)["reservation"]["target"] == fork["target"]
    assert len(state.deployment.roots) == 2 and len(state.deployment.coding_index) == 1
    assert state.close_coding_submissions(scoped(coding))["close_requested"]
    assert state.reserve(fork) == accepted
    assert not state.coding_candidates(candidate_query(fork))


def test_coding_index_is_atomic_detached_and_exact_first_acceptance():
    state, request = registry(), coding_request()
    receipt = state.reserve(request)
    result = state.coding_candidates(candidate_query(request))
    assert result == [
        {
            "command_id": "one",
            "run_id": request["target"],
            "request_digest": request["payload_digest"],
            "manifest_digest": request["root_admission"]["manifest_digest"],
            "close_requested": False,
            "execution_epoch": None,
            "namespace": None,
        }
    ]
    result[0]["run_id"] = "foreign"
    moved = copy.deepcopy(request)
    moved["root_admission"]["submission"]["task_queue"] = "moved"
    assert state.reserve(moved) == receipt
    assert state.coding_admission(admission_query(request))["admitted"] is True
    assert len(state.deployment.roots) == len(state.deployment.submissions) == 1


def test_close_is_scope_manifest_exact_and_survives_late_original_binding():
    state, request = registry(), coding_request()
    first = state.reserve(request)
    closed = state.close_coding_submissions(scoped(request))
    assert closed["close_requested"] is True
    assert state.reserve(request) == first
    bound = state.bind_coding_submission(
        {k: v for k, v in admission_query(request).items() if k != "kind"}
        | {"execution_epoch": "original-epoch"}
    )
    assert bound["admitted"] is False
    assert bound["execution_epoch"] == "original-epoch"
    assert bound["namespace"] == NAMESPACE
    with pytest.raises(DefinitionMismatch):
        state.bind_coding_submission(
            {k: v for k, v in admission_query(request).items() if k != "kind"}
            | {"execution_epoch": "replacement"}
        )
    fresh = copy.deepcopy(request)
    fresh["command_id"] = "new"
    fresh["target"] = root_run_id(POLICY.deployment_id, fresh["scope"], "new")
    with pytest.raises(DefinitionMismatch):
        state.reserve(fresh)
    assert len(state.deployment.roots) == 1


def test_close_before_acceptance_cannot_be_bypassed_with_a_new_command():
    state, request = registry(), coding_request()
    assert state.close_coding_submissions(scoped(request))["candidates"] == []
    with pytest.raises(DefinitionMismatch):
        state.reserve(request)
    assert not state.deployment.roots and not state.deployment.submissions


def test_foreign_scope_cannot_find_or_bind_an_original_coding_submission():
    state, request = registry(), coding_request()
    state.reserve(request)
    foreign = admission_query(request)
    foreign["scope"]["principal"] = "other"
    with pytest.raises(DefinitionMismatch):
        state.coding_admission(foreign)
    assert state.coding_candidates(candidate_query(request) | {"scope": foreign["scope"]}) == []


def test_registry_two_refuses_coding_three_without_consuming_a_root():
    state, _ = setup()
    with pytest.raises(DefinitionMismatch):
        state.reserve(coding_request())
    assert not state.deployment.roots and not state.deployment.submissions


def test_close_tombstones_are_bounded_without_expiring_an_original_close():
    state = TemporalCommandRegistryState(
        admission_policy=POLICY.identity, namespace=NAMESPACE, admission_protocol=3, capacity=2
    )
    _, ordinary = setup()
    first = scoped(ordinary, manifest_digest="a" * 64)
    second = scoped(ordinary, manifest_digest="b" * 64)
    assert state.close_coding_submissions(first)["close_requested"] is True
    state.close_coding_submissions(second)
    with pytest.raises(ValidationError):
        state.close_coding_submissions(scoped(ordinary, manifest_digest="c" * 64))
    assert state.close_coding_submissions(first)["close_requested"] is True


def test_malformed_submit_is_typed_before_scoped_index_access():
    state = registry()
    _, value = setup()
    value.pop("command_id")
    with pytest.raises(ValidationError):
        state.reserve(value)
    assert not state.deployment.roots
