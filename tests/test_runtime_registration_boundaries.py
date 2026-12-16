"""Explicit host settings must survive admission and execution."""

import asyncio
from dataclasses import asdict

import pytest

import relf_agent as r
from relf_agent.errors import AuthorizationDenied, DefinitionMismatch, ValidationError
from relf_agent.temporal_bindings import selected_runtime
from relf_agent.temporal_state import TemporalRunState
from relf_agent.types import digest, submission_request

from .temporal_agent_fixture import StateClient, worker_runtime
from .test_temporal_engine import Provider


class Tenant(r.Scope):
    def __bool__(self):
        return False


def local(store, scope):
    return r.LocalEngine(
        store, providers={"default": Provider()}, tools=r.ToolRegistry(), scope=scope
    )


@pytest.mark.parametrize("scope", [False, {}, "", [], "invalid"])
def test_invalid_explicit_scope_cannot_select_default_receipts(scope):
    with r.SQLiteStore(":memory:") as store, pytest.raises(ValidationError, match="Scope"):
        with local(store, scope):
            pass


def test_falsy_scope_keeps_distinct_command_identities(tmp_path):
    scope = Tenant("workspace", "other")
    path = tmp_path / "scopes.sqlite"
    spec = r.AgentSpec("a", "answer")
    with local(r.SQLiteStore(path), None) as engine:
        original = engine.submit(spec, "task", command_id="one")
    with local(r.SQLiteStore(path), scope) as engine:
        assert engine.submit(spec, "task", command_id="one").run_id != original.run_id
        with pytest.raises(AuthorizationDenied):
            engine.status(original.run_id)


def test_temporal_scope_does_not_fall_back_to_default_registry():
    def registry(scope):
        return r.TemporalEngine(
            StateClient(), task_queue="q", release=worker_runtime().manifest, scope=scope
        ).command_registry_id

    tenant = Tenant("workspace", "other")
    assert registry(tenant) == registry(r.Scope("workspace", "other")) != registry(None)


def test_mcp_session_scope_is_preserved_in_transport_identity():
    scope = Tenant("workspace", "other")
    transport = r.MCPHTTPTransport(
        "https://example.org/mcp", version="1", persistent_session=True, session_scope=scope
    )
    try:
        assert transport.identity["session_scope_digest"] == digest(asdict(scope))
    finally:
        asyncio.run(transport.aclose())


def tool_call(calls, **options):
    async def read(arguments, context):
        calls.append(context.action_id)
        return "default"

    tools = r.ToolRegistry()
    tools.register(r.ToolSpec("read", "Read", {"type": "object"}), read)
    runtime = r.TemporalRuntime(providers={"default": Provider()}, tools=tools, **options)
    state = TemporalRunState(
        "run",
        asdict(r.Scope()),
        "submit",
        submission_request(r.AgentSpec("a", "Read", ("read",)), "task"),
        runtime.manifest,
    )
    model, _ = state.next_operation()
    state.accept_model(
        model["id"],
        {
            "ok": True,
            "output": None,
            "tool_calls": [{"name": "read", "arguments": {}, "call_id": "c"}],
            "usage": None,
        },
    )
    return runtime, state.next_operation()[1]


@pytest.mark.parametrize("change", ["removed", "replaced", "entry", "identity", "view", "during"])
def test_changed_authorization_refuses_before_tool_dispatch(change):
    class Deny:
        identity = {"kind": "deny-read", "version": "1"}

        def __call__(self, *args):
            if change == "during":
                runtime.policy = None
                return
            raise AuthorizationDenied("not allowed")

    calls = []
    runtime, request = tool_call(calls, policy=Deny())
    if change == "removed":
        runtime.policy = None
    elif change == "replaced":
        runtime.policy = lambda *_: None
    elif change == "entry":
        Deny.__call__ = lambda *_: None
    elif change == "identity":
        runtime.policy.identity["version"] = "2"
    elif change == "view":
        runtime = selected_runtime(runtime, request)
        runtime.policy = None
    outcome = asyncio.run(runtime.execute_tool(request))
    assert outcome == {"ok": False, "code": "definition_mismatch", "dispatched": False}
    assert calls == []
    with pytest.raises(DefinitionMismatch):
        runtime.validate_release(request["runtime_manifest"])


def test_empty_explicit_policy_identity_is_not_replaced_by_callable_identity():
    def policy(*args):
        return None

    policy.identity = {"kind": "example", "version": "1"}
    with pytest.raises(ValidationError):
        tool_call([], policy=policy, policy_identity={})


@pytest.mark.parametrize("invalid", [False, {}, []])
def test_invalid_executor_cannot_select_python_handler(invalid):
    with pytest.raises(ValidationError):
        tool_call([], tool_executor=invalid)


def test_empty_executor_is_still_the_selected_executor():
    class Executor:
        identity = {"kind": "custom", "version": "1"}

        def __len__(self):
            return 0

        async def execute(self, envelope):
            return r.EffectObservation("custom")

        async def reconcile(self, envelope):
            return None

    calls = []
    runtime, request = tool_call(calls, tool_executor=Executor())
    assert asyncio.run(runtime.execute_tool(request))["result"] == "custom"
    assert calls == []


def test_falsy_context_and_recall_limits_are_published():
    class Context(r.BudgetedContextAssembler):
        def __bool__(self):
            return False

    class Recall(r.MemoryRecallPolicy):
        def __bool__(self):
            return False

    from .test_temporal_binding_isolation import advance

    memory = r.InMemoryMemory()
    for i in range(3):
        memory.put_fact(r.Scope(), "a", str(i), "fact", expected_version=0)
    context = Context(max_units=400)
    runtime = r.TemporalRuntime(
        providers={"default": Provider()},
        tools=r.ToolRegistry(),
        context_builder=context,
        facts=memory,
        recall_policy=Recall(facts=r.RecallQuery(max_items=2)),
    )
    assert runtime.manifest["context_builder"] == context.identity
    assert runtime.manifest["facts_recall"]["policy"]["facts"]["max_items"] == 2
    state = TemporalRunState(
        "r",
        asdict(r.Scope()),
        "s",
        submission_request(r.AgentSpec("a", "answer"), "task"),
        runtime.manifest,
    )
    asyncio.run(advance(runtime, state))
    assert len(state.context_snapshot["facts"]) == 2


@pytest.mark.parametrize("asynchronous", [True, False])
def test_profile_builder_may_be_falsy_without_silently_using_default(tmp_path, asynchronous):
    class Builder:
        def __bool__(self):
            return False

        def build(self, *args, **kwargs):
            raise ValidationError("custom admission")

        async def abuild(self, *args, **kwargs):
            return self.build(*args, **kwargs)

    async def scenario():
        profile = r.RuntimeProfile("p", "1", {"default": {"adapter": "offline-echo"}})
        path = tmp_path / "scoped.sqlite"
        with pytest.raises(ValidationError, match="custom admission"):
            if asynchronous:
                runtime = await r.Runtime.afrom_profile(profile, path, builder=Builder())
            else:
                runtime = r.Runtime.from_profile(profile, path, builder=Builder())
            await runtime.aclose()
        assert not path.exists()

    asyncio.run(scenario())


@pytest.mark.parametrize("asynchronous", [True, False])
def test_scoped_profile_can_close_and_recover_an_original_run(tmp_path, asynchronous):
    async def scenario():
        profile = r.RuntimeProfile("p", "1", {"default": {"adapter": "offline-echo"}})
        path = tmp_path / "scoped.sqlite"
        tenant = Tenant("workspace", "other")
        scope = r.Scope("workspace", "other")
        if asynchronous:
            runtime = await r.Runtime.afrom_profile(profile, path, scope=tenant)
        else:
            runtime = r.Runtime.from_profile(profile, path, scope=tenant)
        async with runtime:
            handle = await runtime.create_agent(r.AgentSpec("a", "A")).submit("q", command_id="s")
            assert (await handle.wait(wait_timeout=1)).snapshot.state == "succeeded"
        async with r.Runtime.from_profile(profile, path, scope=scope) as recovered:
            assert (await recovered.attach(handle.ref).status()).state == "succeeded"

    asyncio.run(scenario())


def test_scope_with_extra_identity_fields_is_not_reduced_to_a_shared_address():
    from dataclasses import dataclass

    @dataclass(frozen=True)
    class ExtraScope(r.Scope):
        region: str = "one"

    with pytest.raises(ValidationError, match="Scope"):
        r.TemporalEngine(
            StateClient(), task_queue="q", release=worker_runtime().manifest, scope=ExtraScope()
        )


@pytest.mark.parametrize("identity", [{"kind": "required", "version": "1"}, {}, False])
def test_policy_identity_without_authorization_is_refused(identity):
    with pytest.raises(ValidationError, match="policy"):
        tool_call([], policy_identity=identity)
