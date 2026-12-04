"""Settled read-only graph failures can select a declarative recovery node."""

import asyncio
import json
import os
import uuid

import pytest

import relf_agent as r
from relf_agent.errors import ValidationError

NOTICE = {"node_id": "primary", "code": "validation_error"}


def graph(*, tools=(), fallback_tools=(), require_code=None, concurrency=1, node_schema=None):
    return r.GraphWorkflowSpec(
        "fallback",
        [
            r.GraphNode(
                "primary",
                agent=r.AgentSpec("primary", "Fetch", tools, provider="primary"),
                output_schema=node_schema,
            ),
            r.GraphNode(
                "normal",
                agent=r.AgentSpec("normal", "Report primary"),
                depends_on=("primary",),
                input=r.ValueRef("primary"),
            ),
            r.GraphNode(
                "fallback",
                agent=r.AgentSpec("fallback", "Use fallback", fallback_tools),
                depends_on=("primary",),
                on_failure_of="primary",
                input=r.ValueRef("$failure"),
                when=None
                if require_code is None
                else r.BranchCondition(r.ValueRef("$failure", ("code",)), require_code),
            ),
        ],
        max_concurrency=concurrency,
    )


def test_selector_accepts_only_original_settled_failure_and_compiles_roundtrip():
    definition = graph()
    assert r.GraphWorkflowSpec.from_dict(definition.to_dict()).to_dict() == definition.to_dict()
    plan = r.StaticWorkflowCompiler().compile(definition)
    assert plan.identity["schema_version"] == 6
    scheduler = r.StaticWorkflowScheduler()
    states = {
        "primary": {"state": "waiting_reconciliation"},
        "normal": {"state": "pending"},
        "fallback": {"state": "pending"},
    }
    assert not scheduler.select(plan, {}, states, 1).selections
    states["primary"] = {"state": "failed", "failure": NOTICE}
    batch = scheduler.select(plan, {}, states, 1)
    (selection,) = batch.selections
    assert (selection.node_id, selection.input, batch.skipped) == ("fallback", NOTICE, ("normal",))
    states["primary"]["failure"] = {**NOTICE, "code": "model_call_unknown"}
    with pytest.raises(ValidationError):
        scheduler.select(plan, {}, states, 1)


class Provider:
    def __init__(self, name, visits, mode):
        self.name, self.visits, self.mode = name, visits, mode
        self.identity = {"kind": "graph-failure-fixture", "name": name, "mode": mode}

    async def complete(self, messages, tools):
        user = next(message["content"] for message in messages if message["role"] == "user")
        self.visits.append((self.name, user))
        if self.name == "primary" and self.mode == "unknown":
            raise RuntimeError("response interrupted")
        if tools and not any(message["role"] == "tool" for message in messages):
            return r.ModelResponse(tool_calls=[r.ToolCall("approve_read", {}, "original")])
        if self.name == "primary":
            return r.ModelResponse(output="source output" if self.mode == "success" else None)
        return r.ModelResponse(output=json.loads(user) if self.mode != "success" else user)


@pytest.mark.parametrize(
    ("mode", "require_code", "state", "nodes"),
    [
        ("failure", None, "succeeded", ["primary", "default"]),
        ("success", None, "succeeded", ["primary", "default"]),
        ("failure", "provider_error", "failed", ["primary"]),
        ("unknown", None, "waiting_reconciliation", ["primary"]),
    ],
)
def test_local_routes_only_a_confirmed_failure(tmp_path, mode, require_code, state, nodes):
    async def run():
        path = tmp_path / "run.sqlite"
        visits = []
        with r.LocalEngine(
            r.SQLiteStore(path),
            providers={name: Provider(name, visits, mode) for name in ("primary", "default")},
            tools=r.ToolRegistry(),
        ) as engine:
            handle = engine.submit(graph(require_code=require_code), "start", command_id="submit")
            done = await engine.drive(handle.run_id)
            assert done.state == state, done.error
            assert [name for name, _ in visits] == nodes
            if state == "succeeded":
                if mode == "failure":
                    assert done.result == {"fallback": NOTICE}
                else:
                    assert done.result == {"primary": "source output", "normal": "source output"}

    asyncio.run(asyncio.wait_for(run(), timeout=20))


def test_rejects_write_source_before_an_action_is_accepted(tmp_path):
    tools = r.ToolRegistry()

    @tools.tool(effect="idempotent_write")
    async def apply() -> str:
        raise AssertionError("A failure source with a write must be rejected")

    with r.LocalEngine(
        r.SQLiteStore(tmp_path / "run.sqlite"),
        providers={name: Provider(name, [], "failure") for name in ("primary", "default")},
        tools=tools,
    ) as engine:
        with pytest.raises(ValidationError, match="read-only"):
            engine.submit(graph(tools=("apply",)), "start", command_id="submit")


def source_and_fallback(visits, effects):
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only", requires_approval=True)
    async def approve_read() -> str:
        effects.append("read")
        return "fresh evidence"

    return {
        "tools": tools,
        "providers": {name: Provider(name, visits, "failure") for name in ("primary", "default")},
    }


def test_local_fallback_approval_survives_sqlite_reopen(tmp_path):
    async def run():
        db = tmp_path / "run.sqlite"
        visits, effects = [], []
        options = source_and_fallback(visits, effects)
        with r.LocalEngine(r.SQLiteStore(db), **options) as first:
            handle = first.submit(
                graph(fallback_tools=("approve_read",)), "start", command_id="submit"
            )
            waiting = await first.drive(handle.run_id)
            assert waiting.state == "waiting_approval", waiting.error
            (target,) = waiting.pending
            assert not effects
        with r.LocalEngine(r.SQLiteStore(db), **options) as second:
            args = (handle.run_id, target["action_id"], target["digest"])
            receipt = second.approve(*args, command_id="approve")
            assert second.approve(*args, command_id="approve") == receipt
            done = await second.drive(handle.run_id)
            assert done.state == "succeeded" and done.result == {"fallback": NOTICE}, done.error
            assert [name for name, _ in visits] == ["primary", "default", "default"]
            assert effects == ["read"]

    asyncio.run(asyncio.wait_for(run(), timeout=20))


@pytest.mark.skipif(
    not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal Service"
)
@pytest.mark.parametrize("concurrency", [1, 2])
@pytest.mark.parametrize("invalid_node_output", [False, True])
def test_temporal_failure_route_reconnects_at_the_original_fallback_approval(
    tmp_path, concurrency, invalid_node_output
):
    async def run():
        from temporalio.client import Client

        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "graph-fallback-" + uuid.uuid4().hex
        visits, effects = [], []
        options = source_and_fallback(visits, effects)
        if invalid_node_output:
            options["providers"]["primary"] = Provider("primary", visits, "success")
        execution = r.TemporalRuntime(**options)
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=execution.orchestration_release,
            scope=r.Scope("fallback-service", queue),
            activity_timeout=10,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.create_agent(
                        graph(
                            fallback_tools=("approve_read",),
                            concurrency=concurrency,
                            node_schema={"type": "integer"} if invalid_node_output else None,
                        )
                    ).submit("start", command_id="first")
                    ref = handle.ref
                    waiting = (await handle.wait(wait_timeout=20)).snapshot
                    assert waiting.state == "waiting_approval", waiting.error
                    (target,) = await handle.pending()
                    assert not effects
            async with r.build_temporal_worker(client, task_queue=queue, runtime=execution):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.aattach(ref)
                    assert await handle.pending() == [target]
                    owner = await host.aattach(r.RunRef.from_dict(target["ref"]))
                    args = (target["action_id"], target["digest"])
                    receipt = await owner.approve(*args, command_id="approve")
                    assert await owner.approve(*args, command_id="approve") == receipt
                    done = (await handle.wait(wait_timeout=25, terminal_only=True)).snapshot
                    assert done.state == "succeeded" and done.result == {"fallback": NOTICE}, (
                        done.error
                    )
                    info = await handle.diagnostics()
                    assert info.workflow["dag"]["nodes"]["primary"]["failure"] == NOTICE
                    original = next(
                        child for child in info.workflow["children"] if child["member"] == "primary"
                    )
                    assert original["settled"]
                    assert original["state"] == ("succeeded" if invalid_node_output else "failed")
                    assert [name for name, _ in visits] == ["primary", "default", "default"]
                    assert effects == ["read"]
                for run_id in [ref.run_id, *(c["run_id"] for c in info.workflow["children"])]:
                    history = await client.get_workflow_handle(run_id).fetch_history()
                    (tmp_path / f"{run_id}.json").write_text(history.to_json())
                    await r.replay_temporal_history(history, namespace=client.namespace)
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), timeout=75))
