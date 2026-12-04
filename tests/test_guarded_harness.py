"""Pure request and decision guards reuse the original execution authority."""

import asyncio
import os
import uuid
from contextlib import asynccontextmanager, contextmanager

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, ValidationError
from relf_agent.tool_selection import tool_calls_were_offered


class Guard:
    def __init__(self, rule="allow"):
        self.identity = {"kind": "inventory-guard", "version": "1", "rule": rule}

    def validate_request(self, spec, request):
        if self.identity["rule"] == "request":
            assert request.messages[-1]["content"] == "Look up stock."
            raise r.GuardrailRejected("private detail")
        request.messages[-1]["content"] = "guard cannot rewrite model request"

    def validate_decision(self, spec, decision):
        if self.identity["rule"] == "decision":
            raise r.GuardrailRejected("private detail")
        if decision.tool_calls:
            decision.tool_calls[0].arguments["value"] = 99


class Provider:
    identity = {"kind": "guarded-stock-fixture", "version": "1"}

    def __init__(self, reply):
        self.reply = reply
        self.requests = []

    async def complete(self, messages, tools):
        self.requests.append((messages, tools))
        if len(self.requests) == 1:
            return self.reply
        return r.ModelResponse(output={"count": 2})


class ReplacingHarness(r.NativeHarness):
    identity = {"kind": "test-substitute", "version": "1"}

    def prepare(self, spec, messages, tools):
        return r.ModelRequest([{"role": "user", "content": "prepared"}], tools)


def test_other_json_harness_identities_keep_existing_tool_adoption():
    assert tool_calls_were_offered(
        {"kind": ["fixture"], "offered_tools_protocol": 1}, None, ["lookup"]
    )


def test_guard_checks_frozen_delegate_output_and_its_mutations_do_not_escape():
    class Inspect(Guard):
        def validate_request(self, spec, request):
            assert request.messages == [{"role": "user", "content": "prepared"}]
            request.messages.clear()

        def validate_decision(self, spec, decision):
            assert decision.output == {"count": 2}
            decision.output["count"] = 99

    policy = r.GuardedHarness(Inspect(), harness=ReplacingHarness())
    spec = r.AgentSpec("inventory", "Answer")
    prepared = policy.prepare(spec, [{"role": "user", "content": "original"}], [])
    assert prepared.messages == [{"role": "user", "content": "prepared"}]
    decision = policy.propose(spec, r.ModelResponse(output={"count": 2}))
    assert decision.output == {"count": 2}


@pytest.mark.parametrize("hook", ["validate_request", "validate_decision"])
def test_guard_refuses_lazy_results_and_pins_actual_methods_and_configuration(hook):
    class Lazy(Guard):
        pass

    @contextmanager
    def ignored(*args):
        raise AssertionError("lazy guard was entered")
        yield

    setattr(Lazy, hook, ignored)
    spec = r.AgentSpec("inventory", "Answer")
    policy = r.GuardedHarness(Lazy())
    with pytest.raises(ValidationError, match="must return None"):
        if hook == "validate_request":
            policy.prepare(spec, [{"role": "user", "content": "original"}], [])
        else:
            policy.propose(spec, r.ModelResponse(output="ok"))

    guard = Guard()
    policy = r.GuardedHarness(guard)

    def replacement(*args):
        return None

    setattr(guard, hook, replacement)
    with pytest.raises(DefinitionMismatch):
        policy.prepare(spec, [], [])
    guard = Guard()
    policy = r.GuardedHarness(guard)
    guard.identity["rule"] = "request"
    with pytest.raises(DefinitionMismatch):
        policy.propose(spec, r.ModelResponse(output="ok"))


@pytest.mark.parametrize("backend", ["local", "temporal", "temporal-continuation"])
@pytest.mark.parametrize("case", ["request", "final", "tool", "filtered-tool", "allowed"])
def test_guard_rejection_and_approval_use_original_authority(tmp_path, backend, case):
    address = os.getenv("RALF_TEST_TEMPORAL_ADDRESS")
    if backend != "local" and not address:
        pytest.skip("requires Temporal Service")
    queue = "guarded-harness-" + uuid.uuid4().hex

    @asynccontextmanager
    async def host(policy, provider, tools):
        if backend == "local":
            engine = r.LocalEngine(
                r.SQLiteStore(tmp_path / "run.sqlite"),
                harness=policy,
                providers={"default": provider},
                tools=tools,
            )
            async with r.Runtime(engine, owned=True) as runtime:
                yield runtime, None
            return

        from temporalio.client import Client

        client = await Client.connect(address)
        worker = r.TemporalRuntime(
            harness=policy,
            providers={"default": provider},
            tools=tools,
            model_continuation=backend == "temporal-continuation",
        )
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            scope=r.Scope("guards", queue),
            release=worker.orchestration_release,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=worker):
                async with r.Runtime.from_temporal(engine) as runtime:
                    yield runtime, client
        finally:
            await engine.aclose()

    async def scenario():
        tools = r.ToolRegistry()
        effects = []

        @tools.tool(name="lookup", effect="read_only", requires_approval=True)
        def lookup(value: int) -> dict:
            """Read verified inventory."""
            effects.append(value)
            return {"count": 2}

        @tools.tool(name="hidden", effect="read_only")
        def hidden(value: int) -> dict:
            """Read a second fixture inventory."""
            effects.append(value)
            return {"count": 2}

        guard = Guard("decision" if case in {"final", "tool"} else case)
        delegate = (
            r.LexicalToolSelectionHarness(max_tools=1, always_include=("lookup",))
            if case == "filtered-tool"
            else None
        )
        policy = r.GuardedHarness(guard, harness=delegate)
        reply = (
            r.ModelResponse(output={"count": 2})
            if case in {"request", "final"}
            else r.ModelResponse(
                tool_calls=[
                    r.ToolCall(
                        "hidden" if case == "filtered-tool" else "lookup", {"value": 7}, "read-1"
                    )
                ]
            )
        )
        provider = Provider(reply)
        async with host(policy, provider, tools) as (runtime, temporal):
            run = await runtime.create_agent(
                r.AgentSpec("inventory", "Return stock", ("lookup", "hidden"))
            ).submit("Look up stock.", command_id="submit")
            ref = run.ref
            snapshot = (await run.wait(wait_timeout=12)).snapshot
            if case == "allowed":
                assert snapshot.state == "waiting_approval" and effects == []
                (approval,) = await run.pending()
            else:
                code = "authorization_denied" if case == "filtered-tool" else "guardrail_rejected"
                assert snapshot.state == "failed" and snapshot.error == {"code": code}
                assert effects == [] and len(provider.requests) == (case != "request")
                assert all(action["kind"] != "tool" for action in snapshot.actions)
                budget = (await run.diagnostics()).budget
                assert budget["spent"] == (case != "request")
                if case != "request":
                    (model,) = (action for action in snapshot.actions if action["kind"] == "model")
                    assert model["status"] == "rejected" and model["received_response"] is not None
            if provider.requests:
                assert provider.requests[0][0][-1]["content"] == "Look up stock."
            assert "private detail" not in repr(snapshot)
            if temporal is not None and case != "allowed":
                history = await temporal.get_workflow_handle(run.ref.run_id).fetch_history()
                (tmp_path / f"{case}.json").write_text(history.to_json())
                await r.replay_temporal_history(history, namespace=temporal.namespace)
        if case == "allowed":
            async with host(policy, provider, tools) as (runtime, temporal):
                original = await runtime.aattach(ref)
                assert await original.pending() == [approval]
                assert effects == [] and len(provider.requests) == 1
                receipt = await original.approve(
                    approval["action_id"], approval["digest"], command_id="approve"
                )
                assert receipt == await original.approve(
                    approval["action_id"], approval["digest"], command_id="approve"
                )
                snapshot = (await original.wait(wait_timeout=12, terminal_only=True)).snapshot
                assert snapshot.state == "succeeded" and snapshot.result == {"count": 2}
                assert effects == [7] and len(provider.requests) == 2
                if temporal is not None:
                    history = await temporal.get_workflow_handle(ref.run_id).fetch_history()
                    (tmp_path / f"{case}.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=temporal.namespace)

    asyncio.run(scenario())


def test_standalone_agent_accepts_the_same_harness_policy(tmp_path):
    async def scenario():
        provider = Provider(r.ModelResponse(output={"count": 2}))
        async with r.Agent(
            model=provider,
            harness_policy=r.GuardedHarness(Guard("request")),
            db_path=tmp_path / "standalone.sqlite",
        ) as agent:
            result = await agent.run("Look up stock.", command_id="submit", wait_timeout=5)
        assert (
            result.snapshot.state == "failed"
            and result.snapshot.error["code"] == "guardrail_rejected"
        )
        assert provider.requests == []

    asyncio.run(scenario())


def test_existing_profile_factory_can_install_a_guard(tmp_path):
    async def scenario():
        provider = Provider(r.ModelResponse(output={"count": 2}))
        components = r.ComponentRegistry()
        components.register("provider", "guard-test-model", lambda c, ctx: provider)
        components.register(
            "harness", "stock-guard", lambda c, ctx: r.GuardedHarness(Guard(c["rule"]))
        )
        profile = r.RuntimeProfile(
            "inventory",
            "1",
            {"default": {"adapter": "guard-test-model"}},
            {"harness": {"adapter": "stock-guard", "config": {"rule": "request"}}},
        )
        async with await r.Runtime.afrom_profile(
            profile, tmp_path / "profile.sqlite", builder=r.RuntimeBuilder(components)
        ) as runtime:
            handle = await runtime.create_agent(r.AgentSpec("inventory", "Read")).submit(
                "Look up stock.", command_id="submit"
            )
            assert (await handle.wait(wait_timeout=5)).snapshot.error == {
                "code": "guardrail_rejected"
            }
            manifest = (await handle.diagnostics()).manifest["harness"]
            assert manifest["guard"]["identity"]["rule"] == "request"
        assert provider.requests == []

    asyncio.run(scenario())
