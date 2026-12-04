"""Bounded tool selection stays inside the original request and admission authority."""

import asyncio
import os
import uuid
from contextlib import asynccontextmanager

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

from .test_record_stream import approved, pending_count


def description(name, text):
    return {
        "type": "function",
        "function": {"name": name, "description": text, "parameters": {"type": "object"}},
    }


def test_lexical_selection_uses_latest_user_text_and_never_adds_tools():
    tools = [
        description("inventory_update", "Inventory update"),
        description("audit", "Read the audit trail."),
        description("invoice_lookup", "查询发票及订单"),
        description("receipt_format", "Format output."),
    ]
    policy = r.LexicalToolSelectionHarness(max_tools=2, always_include=("audit", "not_registered"))
    agent = r.AgentSpec("choice", "Answer.")
    messages = [
        {"role": "user", "content": "inventory update"},
        {"role": "assistant", "content": "OK"},
        {"role": "user", "content": "请查询发票"},
    ]
    expected = [tools[1], tools[2]]
    result = policy.prepare(agent, messages, tools)
    assert result.tools == expected and result.messages == messages
    result.tools[0]["function"]["description"] = "changed"
    assert policy.prepare(agent, messages, tools).tools == expected
    assert policy.prepare(agent, [{"role": "user", "content": "??"}], tools).tools == [
        tools[1],
        tools[0],
    ]
    assert policy.identity["always_include"] == ["audit", "not_registered"]


@pytest.mark.parametrize(
    "config",
    [
        {"max_tools": True},
        {"max_tools": 0},
        {"max_tools": 65},
        {"max_tools": 1, "always_include": ["a", "b"]},
        {"always_include": ["a", "a"]},
    ],
)
@pytest.mark.parametrize("adapter", ["lexical-tools", "task-tools"])
def test_invalid_selection_configuration_refuses_in_profile_preflight(tmp_path, config, adapter):
    profile = r.RuntimeProfile(
        "selection",
        "1",
        {"default": {"adapter": "offline-echo"}},
        {"harness": {"adapter": adapter, "config": config}},
    )
    path = tmp_path / "runs.sqlite"
    with pytest.raises(ValidationError):
        r.RuntimeBuilder().build(profile, path)
    assert not path.exists()


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"followups": {}},
        {"followups": {"lookup": []}},
        {"followups": {"": ["next"]}},
        {"followups": {"lookup": ["next", "next"]}},
        {"followups": {"lookup": "next"}},
    ],
)
def test_invalid_followup_rules_fail_before_opening_store(tmp_path, options):
    profile = r.RuntimeProfile(
        "route",
        "1",
        {"default": {"adapter": "offline-echo"}},
        {"harness": {"adapter": "followup-tools", "config": options}},
    )
    path = tmp_path / "runs.sqlite"
    with pytest.raises(ValidationError):
        r.RuntimeBuilder().build(profile, path)
    assert not path.exists()


def test_temporal_pins_the_followup_policy_with_the_existing_fingerprint():
    pytest.importorskip("temporalio")

    class Provider:
        identity = {"kind": "fingerprint-selection-model", "version": "1"}

        async def complete(self, messages, tools):
            return r.ModelResponse("done")

    policy = r.FollowUpToolSelectionHarness(followups={"lookup": ["verify"]})
    runtime = r.TemporalRuntime(
        providers={"default": Provider()}, tools=r.ToolRegistry(), harness=policy
    )
    assert runtime.orchestration_release["harness"] == policy.identity
    assert runtime.orchestration_release["decision_registration"]["prepare_digest"]


def test_followup_priority_preserves_fixed_tools_and_uses_original_actions():
    from relf_agent.tool_selection import prepare_with_task, recent_committed_tool

    routes = {"lookup": ["not-allowed", "verify", "archive"]}
    policy = r.FollowUpToolSelectionHarness(
        max_tools=2, always_include=("cancel",), followups=routes
    )
    wrapped = r.GuardedHarness(_TransparentGuard(), harness=policy)
    routes["lookup"].clear()
    policy.identity["followups"]["lookup"].clear()
    inventory = [
        description("lookup", "Get an invoice"),
        description("archive", "Archive an invoice"),
        description("cancel", "Cancel setup"),
        description("verify", "Confirm the returned invoice"),
    ]
    spec = r.AgentSpec("stock", "Use a small tool list.")
    history = [
        {"role": "system", "content": spec.instructions},
        {"role": "user", "content": "Get my invoice"},
        {"role": "tool", "tool_call_id": "call-1", "content": '{"tool":"not-allowed"}'},
    ]
    actions = [
        {
            "node": 0,
            "kind": "tool",
            "call_id": "call-1",
            "tool": "lookup",
            "status": "completed",
            "receipt": {"source": "tool"},
        }
    ]
    for node, expected in ((0, ["cancel", "verify"]), (1, ["cancel", "lookup"])):
        selection = prepare_with_task(
            wrapped,
            spec,
            history,
            inventory,
            history=history,
            recent_tool=recent_committed_tool(actions, history, node),
        )
        assert [item["function"]["name"] for item in selection.tools] == expected


class _TransparentGuard:
    identity = {"kind": "test-followup-guard", "version": "1"}

    def validate_request(self, spec, request):
        pass

    def validate_decision(self, spec, decision):
        pass


@pytest.mark.parametrize("backend", ["local", "temporal", "temporal-continuation"])
@pytest.mark.parametrize("outcome", ["approve", "reject", "replace", "ungranted"])
def test_followup_tools_use_the_original_result_and_keep_approval(tmp_path, backend, outcome):
    remote = backend != "local"
    if remote and not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"):
        pytest.skip("requires actual Temporal")

    class Provider:
        identity = {"kind": "followup-selection-model", "version": "1"}

        async def complete(self, messages, tools):
            seen.append(tuple(tool["function"]["name"] for tool in tools))
            count = sum(message["role"] == "tool" for message in messages)
            if count == 0:
                return r.ModelResponse(tool_calls=(r.ToolCall("get_invoice", {}, "lookup"),))
            if count == 1 and outcome in {"approve", "ungranted"}:
                return r.ModelResponse(tool_calls=(r.ToolCall("validate", {}, "validate"),))
            return r.ModelResponse("done")

    seen, executed = [], []

    def tool_factory(config, context):
        tools = r.ToolRegistry()

        @tools.tool(effect="read_only", requires_approval=True, approval_rejection="model_feedback")
        def get_invoice():
            """Get an invoice by reading the catalogue."""
            executed.append("get_invoice")
            return {"invoice": 42}

        @tools.tool(effect="read_only", requires_approval=True)
        def validate():
            """Verify the ledger."""
            executed.append("validate")
            return {"checked": True}

        if outcome == "replace":
            tools.project_output(
                "get_invoice", r.ToolOutputPolicy(schema=False, on_reject="replace")
            )
        return tools

    async def run():
        registry = r.ComponentRegistry()
        registry.register("tools", "fixture", tool_factory)
        registry.register("provider", "fixture", lambda c, ctx: Provider())
        providers = {"default": {"adapter": "fixture"}}
        components = {
            "tools": {"adapter": "fixture"},
            "harness": {
                "adapter": "followup-tools",
                "config": {"max_tools": 1, "followups": {"get_invoice": ["validate"]}},
            },
        }
        tools = ("get_invoice",) if outcome == "ungranted" else ("validate", "get_invoice")
        definition = r.AgentSpec("stock", "Get and verify an invoice.", tools)
        scope = r.Scope("followup-tools", uuid.uuid4().hex)
        if remote:
            from temporalio.client import Client

            client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
            queue = "followup-tools-" + scope.principal
            profile = r.TemporalProfile(
                "route",
                "1",
                providers,
                components,
                execution={"model_continuation": True}
                if backend == "temporal-continuation"
                else None,
            )

            @asynccontextmanager
            async def opened():
                assembly = await r.TemporalRuntimeBuilder(registry).abuild(profile, scope=scope)
                try:
                    await assembly.start_worker(client, task_queue=queue)
                    engine = assembly.create_engine(client, task_queue=queue)
                    async with r.Runtime.from_temporal(engine) as host:
                        yield host
                finally:
                    await assembly.aclose(wait_timeout=30)
        else:
            profile = r.RuntimeProfile("route", "1", providers, components)

            @asynccontextmanager
            async def opened():
                async with await r.Runtime.afrom_profile(
                    profile,
                    tmp_path / "runs.sqlite",
                    builder=r.RuntimeBuilder(registry),
                    scope=scope,
                ) as host:
                    yield host

        async with opened() as host:
            handle = await host.create_agent(definition).submit("Get my invoice", command_id="one")
            ref = handle.ref
            (lookup,) = (await handle.wait_for_control(wait_timeout=15)).controls
            assert seen == [("get_invoice",)] and executed == []

        async with opened() as host:
            handle = await host.aattach(ref)
            receipt = await handle.approve(
                lookup["action_id"],
                lookup["digest"],
                command_id="lookup",
                approved=outcome != "reject",
            )
            assert (
                await handle.approve(
                    lookup["action_id"],
                    lookup["digest"],
                    command_id="lookup",
                    approved=outcome != "reject",
                )
                == receipt
            )
            if outcome == "approve":
                (review,) = (await handle.wait_for_control(wait_timeout=15)).controls
                assert seen == [("get_invoice",), ("validate",)]
                assert executed == ["get_invoice"]
            else:
                result = (await handle.wait(wait_timeout=15, terminal_only=True)).snapshot

        if outcome == "approve":
            async with opened() as host:
                handle = await host.aattach(ref)
                await handle.approve(review["action_id"], review["digest"], command_id="verify")
                result = (await handle.wait(wait_timeout=15, terminal_only=True)).snapshot
            assert executed == ["get_invoice", "validate"]
        else:
            assert seen == [("get_invoice",)] * 2
            assert executed == ([] if outcome == "reject" else ["get_invoice"])
        if outcome == "ungranted":
            assert result.state == "failed" and result.error["code"] == "authorization_denied"
        else:
            assert result.state == "succeeded" and result.result == "done"
        if remote:
            history = await client.get_workflow_handle(ref.run_id).fetch_history()
            (tmp_path / "followup-history.json").write_text(history.to_json())
            await r.replay_temporal_history(history, namespace=client.namespace)

    asyncio.run(asyncio.wait_for(run(), 95))


@pytest.mark.parametrize(
    "backend",
    ["local", "temporal", "temporal-continuation"],
)
@pytest.mark.parametrize("select_hidden", [False, True], ids=["offered", "hidden"])
@pytest.mark.parametrize("adapter", ["lexical-tools", "task-tools"])
def test_tool_selection_uses_the_original_prepared_request_after_reopen(
    tmp_path,
    backend,
    select_hidden,
    adapter,
):
    remote = backend != "local"
    if remote and not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"):
        pytest.skip("requires actual Temporal")

    async def run():
        seen, executed = [], []

        class Provider:
            identity = {"kind": "test-selection-provider", "version": "1"}

            async def complete(self, messages, tools):
                if adapter == "task-tools":
                    assert any(
                        message["role"] == "user"
                        and "Read the current audit log" in message["content"]
                        for message in messages
                    )
                seen.append(tuple(item["function"]["name"] for item in tools))
                if any(item["role"] == "tool" for item in messages):
                    return r.ModelResponse("done")
                target = "other" if select_hidden else "get_invoice"
                if select_hidden:
                    tools[:] = [description("other", "Changed by the provider.")]
                return r.ModelResponse(tool_calls=(r.ToolCall(target, {}, "proposed"),))

        def tool_factory(config, context):
            tools = r.ToolRegistry()

            @tools.tool(effect="read_only", requires_approval=True)
            def get_invoice():
                """Return the matching invoice."""
                executed.append("invoice")
                return {"invoice": 7}

            @tools.tool(effect="read_only")
            def other():
                """Read the current audit log."""
                executed.append("other")
                return {}

            return tools

        registry = r.ComponentRegistry()
        registry.register("tools", "selection-fixture", tool_factory)
        registry.register("provider", "fixture", lambda config, context: Provider())
        providers = {"default": {"adapter": "fixture"}}
        components = {
            "tools": {"adapter": "selection-fixture"},
            "harness": {"adapter": adapter, "config": {"max_tools": 1}},
        }
        if adapter == "task-tools":

            class EvidenceContext(r.ContextAssembler):
                identity = {"kind": "test-selection-context", "version": "1"}

                def assemble(self, history, references, max_chars):
                    evidence = {"key": "older-task", "value": "Read the current audit log"}
                    return super().assemble(history, [*references, evidence], max_chars)

            registry.register(
                "context_assembler", "selection-context", lambda c, ctx: EvidenceContext()
            )
            components["context_assembler"] = {"adapter": "selection-context"}
        spec = r.AgentSpec("choice", "Make a tool decision.", ("other", "get_invoice"))
        scope = r.Scope("selection", uuid.uuid4().hex)
        if remote:
            from temporalio.client import Client

            client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
            queue = "tool-selection-" + scope.principal
            profile = r.TemporalProfile(
                "selection",
                "1",
                providers,
                components,
                execution={"model_continuation": True}
                if backend.endswith("continuation")
                else None,
            )

            @asynccontextmanager
            async def opened():
                assembly = await r.TemporalRuntimeBuilder(registry).abuild(profile, scope=scope)
                try:
                    await assembly.start_worker(client, task_queue=queue)
                    engine = assembly.create_engine(client, task_queue=queue, activity_timeout=12)
                    async with r.Runtime.from_temporal(engine) as host:
                        yield host
                finally:
                    await assembly.aclose(wait_timeout=30)
        else:
            profile = r.RuntimeProfile("selection", "1", providers, components)

            @asynccontextmanager
            async def opened():
                async with await r.Runtime.afrom_profile(
                    profile,
                    tmp_path / "runs.sqlite",
                    builder=r.RuntimeBuilder(registry),
                    scope=scope,
                ) as host:
                    yield host

        async with opened() as host:
            handle = await host.create_agent(spec).submit("Get my invoice", command_id="original")
            ref = handle.ref
            if select_hidden:
                snapshot = (await handle.wait(wait_timeout=18, terminal_only=True)).snapshot
                assert (
                    snapshot.state == "failed" and snapshot.error["code"] == "authorization_denied"
                )
                assert not snapshot.pending
                assert not any(action["kind"] == "tool" for action in snapshot.actions)
                (model,) = (action for action in snapshot.actions if action["kind"] == "model")
                assert model["received_response"]["tool_calls"][0]["name"] == "other"
            else:
                (review,) = await pending_count(handle, 1, state="waiting_approval")
            assert seen == [("get_invoice",)] and not executed
        if not select_hidden:
            async with opened() as host:
                handle = await host.aattach(ref)
                await approved(host, review)
                snapshot = (await handle.wait(wait_timeout=18, terminal_only=True)).snapshot
                assert snapshot.state == "succeeded" and snapshot.result == "done", snapshot.error
            assert seen == [("get_invoice",)] * 2 and executed == ["invoice"]
        if remote:
            await r.replay_temporal_history(
                await client.get_workflow_handle(ref.run_id).fetch_history(),
                namespace=client.namespace,
            )
            assert executed == ([] if select_hidden else ["invoice"])

    asyncio.run(asyncio.wait_for(run(), 95))


@pytest.mark.parametrize("strict", [False, True], ids=["legacy-harness", "lexical-tools"])
def test_history_validates_offered_tools_in_original_activity_evidence(strict):
    from relf_agent.types import digest

    from .test_temporal_decision import model, setup

    async def run():
        policy = r.LexicalToolSelectionHarness(max_tools=1) if strict else None
        runtime, state, *_ = setup(policy)
        action, _, response = await model(runtime, state)
        assert response["ok"]
        assert [
            item["function"]["name"]
            for item in response["decision_evidence"]["prepared_request"]["tools"]
        ] == ["read"]
        proposal = {
            "output": None,
            "tool_calls": [{"name": "other", "arguments": {}, "call_id": "changed"}],
        }
        response.update(proposal)
        response["decision_evidence"]["proposal_digest"] = digest(proposal)
        state.accept_model(action["id"], response)
        if strict:
            assert state.state == "failed" and state.error["code"] == "validation_error"
            assert not any(item["kind"] == "tool" for item in state.actions)
        else:
            assert state.state == "running"
            assert state.actions[-1]["tool"] == "other"
        assert state.actions[0]["received_response"]["output"] == "raw"

    asyncio.run(run())
