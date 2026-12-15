"""Compose configured and SDK tool registries through the original execution authority."""

import asyncio
import json
import os
import sqlite3
import uuid
from contextlib import asynccontextmanager

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, ValidationError

from .http_tool_fixture import endpoint
from .mcp_http_fixture import peer
from .test_http_tool_configuration import config as http_config
from .test_mcp_http import business_calls
from .test_mcp_http_configuration import config as mcp_config
from .test_record_stream import approved, pending_count


def bundle(*sources):
    return {"adapter": "bundle", "config": {"sources": list(sources)}}


def test_combine_registries_retains_entry_identity_and_detaches_registration():
    python, write = r.ToolRegistry(), r.ToolRegistry()

    @python.tool(effect="read_only")
    def prepare(value: int = 5):
        return {"value": value}

    async def change(args, context):
        return args

    async def query(args, context):
        return args

    spec = r.ToolSpec(
        "change", "Change.", {"type": "object"}, effect="queryable_write", requires_approval=True
    )
    write.register(spec, change, reconciler=query)
    combined = r.ToolRegistry.combine(python, write)
    native = combined.get("prepare")
    assert native.handler is python.get("prepare").handler
    assert native.resolve_arguments({}) == {"value": 5}
    selected = combined.get("change")
    assert selected.handler is change and selected.reconciler is query
    assert selected.manifest == write.get("change").manifest
    selected.spec.input_schema["type"] = "array"
    assert combined.get("change").spec.input_schema == {"type": "object"}

    with pytest.raises(DefinitionMismatch, match="prepare"):
        r.ToolRegistry.combine(python, write, python)
    with pytest.raises(ValidationError, match="ToolRegistry"):
        r.ToolRegistry.combine(python, [write])


@pytest.mark.parametrize(
    "declaration",
    [
        bundle(),
        bundle({"adapter": "missing"}),
        bundle({"adapter": "empty", "config": {"unexpected": 1}}),
        bundle(bundle({"adapter": "empty"})),
        bundle({"adapter": "codex-coding"}),
        bundle({"adapter": "codex-coding-connected-postgres"}),
    ],
)
def test_invalid_bundle_declaration_is_rejected_during_preflight(tmp_path, declaration):
    path = tmp_path / "running.sqlite"
    profile = r.RuntimeProfile(
        "invalid", "1", {"default": {"adapter": "offline-echo"}}, {"tools": declaration}
    )
    with pytest.raises(ValidationError):
        r.RuntimeBuilder().build(profile, path)
    assert not path.exists()


@pytest.mark.parametrize(
    "policies",
    [
        [],
        {"": {"schema": True}},
        {"lookup": {}},
        {"lookup": {"schema": True, "protocol": 1}},
        {"lookup": {"schema": {"$ref": "https://example.invalid/schema"}}},
        {"lookup": {"projection": {"kind": "ref", "source": "another-node"}}},
        {"lookup": {"schema": False, "on_reject": "retry"}},
    ],
)
def test_invalid_bundle_publication_fails_before_factory_or_store(tmp_path, policies):
    registry, calls = r.ComponentRegistry(), []

    def build(config, context):
        calls.append("factory")
        return r.ToolRegistry()

    registry.register("tools", "tracked", build)
    declaration = bundle({"adapter": "tracked"})
    declaration["config"]["output_policies"] = policies
    profile = r.RuntimeProfile(
        "publication", "1", {"default": {"adapter": "offline-echo"}}, {"tools": declaration}
    )
    path = tmp_path / "runtime.sqlite"
    with pytest.raises(ValidationError):
        r.RuntimeBuilder(registry).build(profile, path)
    assert calls == []
    assert not path.exists()


def test_unknown_publication_target_closes_owned_sources(tmp_path):
    async def run():
        registry, events = r.ComponentRegistry(), []

        class Resource:
            async def aclose(self):
                events.append("closed")

        async def build(config, context):
            events.append("opened")
            context.own_async(Resource())
            return r.ToolRegistry()

        registry.register_async("tools", "owned", build)
        declaration = bundle({"adapter": "owned"})
        declaration["config"]["output_policies"] = {"missing": {"schema": True}}
        profile = r.RuntimeProfile(
            "publication", "1", {"default": {"adapter": "offline-echo"}}, {"tools": declaration}
        )
        with pytest.raises(DefinitionMismatch, match="missing"):
            await r.RuntimeBuilder(registry).abuild(profile, tmp_path / "runtime.sqlite")
        assert events == ["opened", "closed"]

    asyncio.run(run())


def test_known_duplicate_names_are_rejected_before_sync_or_async_construction(tmp_path):
    url = "http://127.0.0.1:1"
    http = http_config(url)
    http["tools"][0]["prefix"] = "mcp_"
    profile = r.RuntimeProfile(
        "duplicate",
        "1",
        {"default": {"adapter": "offline-echo"}},
        {
            "tools": bundle(
                {"adapter": "http-json", "config": http},
                {"adapter": "mcp-http", "config": mcp_config(url)},
            )
        },
    )
    with pytest.raises(DefinitionMismatch, match="mcp_read"):
        asyncio.run(r.RuntimeBuilder().abuild(profile, tmp_path / "tools.sqlite"))
    assert not (tmp_path / "tools.sqlite").exists()


def test_bundle_preflight_rejects_a_declared_user_input_tool_collision(tmp_path):
    profile = r.RuntimeProfile(
        "controls",
        "1",
        {"default": {"adapter": "offline-echo"}},
        {
            "tools": bundle({"adapter": "http-json", "config": http_config("http://127.0.0.1:1")}),
            "user_input_policies": {
                "adapter": "configured",
                "config": {
                    "policies": {
                        "standard": {"version": "1", "reply_schema": {"type": "object"}},
                    },
                    "tools": {"http_read": {"policy": "standard"}},
                },
            },
        },
    )
    with pytest.raises(ValidationError, match="User input tool collides"):
        asyncio.run(r.RuntimeBuilder().abuild(profile, tmp_path / "tools.sqlite"))
    assert not (tmp_path / "tools.sqlite").exists()


def test_all_sync_bundle_uses_the_sync_builder(tmp_path):
    registry = r.ComponentRegistry()

    def build(config, context):
        tools = r.ToolRegistry()

        @tools.tool(effect="read_only", name=config["name"])
        def prepare(value: int = 5):
            return {"value": value}

        return tools

    registry.register("tools", "python-fixture", build)
    profile = r.RuntimeProfile(
        "sync",
        "1",
        {"default": {"adapter": "offline-echo"}},
        {
            "tools": bundle(
                {"adapter": "python-fixture", "config": {"name": "first"}},
                {"adapter": "python-fixture", "config": {"name": "second"}},
            )
        },
    )
    with r.RuntimeBuilder(registry).build(profile, tmp_path / "sync.sqlite") as runtime:
        assert set(runtime.tools.manifests(("first", "second"))) == {"first", "second"}


@pytest.mark.parametrize("temporal", [False, True], ids=["local", "temporal"])
def test_dynamic_collision_drains_all_owned_members(tmp_path, temporal):
    async def run():
        registry, events = r.ComponentRegistry(), []

        class Resource:
            def __init__(self, name):
                self.name = name

            async def aclose(self):
                events.append(("closed", self.name))

        async def make(config, context):
            context.own_async(Resource(config["label"]))
            events.append(("opened", config["label"]))
            tools = r.ToolRegistry()

            @tools.tool(effect="read_only")
            def already():
                return {}

            return tools

        registry.register_async("tools", "tracks-owned", make)
        declaration = bundle(
            *[
                {"adapter": "tracks-owned", "config": {"label": label}}
                for label in ("first", "second")
            ]
        )
        components = {"tools": declaration}
        providers = {"default": {"adapter": "offline-echo"}}
        path = tmp_path / "tools.sqlite"
        with pytest.raises(DefinitionMismatch, match="already"):
            if temporal:
                await r.TemporalRuntimeBuilder(registry).abuild(
                    r.TemporalProfile("collision", "1", providers, components)
                )
            else:
                await r.RuntimeBuilder(registry).abuild(
                    r.RuntimeProfile("collision", "1", providers, components), path
                )
        assert events == [
            ("opened", "first"),
            ("opened", "second"),
            ("closed", "second"),
            ("closed", "first"),
        ]
        if not temporal:
            async with await r.RuntimeBuilder().abuild(
                r.RuntimeProfile("clean", "1", providers), path
            ):
                pass

    asyncio.run(run())


@pytest.mark.parametrize("temporal", [False, True], ids=["local", "temporal"])
@pytest.mark.parametrize("publication", [False, True], ids=["raw", "projected"])
def test_mixed_bundle_uses_original_actions_through_worker_or_sqlite_reopen(
    tmp_path, temporal, publication
):
    if temporal and not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"):
        pytest.skip("requires actual Temporal")
    if temporal and not os.getenv("RALF_TEST_POSTGRES_DSN"):
        pytest.skip("requires actual PostgreSQL EffectJournal")
    names = ("python_prepare", "http_read", "mcp_write")

    class Provider:
        identity = {"kind": "mixed-tools-model", "version": "1"}

        async def complete(self, messages, tools):
            assert set(names) == {value["function"]["name"] for value in tools}
            results = [message for message in messages if message["role"] == "tool"]
            index = len(results)
            if index >= 2:
                assert json.loads(results[1]["content"]) == (
                    {"selected": 7} if publication else {"value": 7}
                )
            if index == len(names):
                return r.ModelResponse("done")
            arguments = {} if index == 0 else {"value": 7}
            return r.ModelResponse(
                tool_calls=(r.ToolCall(names[index], arguments, f"call-{index}"),)
            )

    with (
        endpoint() as (http_url, http_calls, _, _),
        peer("resume-disconnect", write=True, root=tmp_path) as (mcp_url, mcp_calls, _, _),
    ):

        async def run():
            registry, python_calls = r.ComponentRegistry(), []

            def python(config, context):
                tools = r.ToolRegistry()

                @tools.tool(effect="read_only")
                def python_prepare(value: int = 7):
                    python_calls.append(value)
                    return {"value": value}

                return tools

            registry.register("tools", "python-fixture", python)
            registry.register("provider", "mixed-fixture", lambda c, ctx: Provider())
            mcp = mcp_config(mcp_url, write=True, effect="unqueryable_write")
            mcp["servers"][0].update(persistent_session=True, resume_streams=True)
            components = {
                "tools": bundle(
                    {"adapter": "python-fixture"},
                    {"adapter": "http-json", "config": http_config(http_url + "/normal")},
                    {"adapter": "mcp-http", "config": mcp},
                )
            }
            if publication:
                components["tools"]["config"]["output_policies"] = {
                    "http_read": {
                        "projection": {
                            "kind": "object",
                            "fields": {"selected": {"kind": "ref", "path": ["value"]}},
                        }
                    }
                }
            providers = {"default": {"adapter": "mixed-fixture"}}
            scope = r.Scope("bundle", uuid.uuid4().hex)
            local = r.RuntimeBuilder(registry)
            path = tmp_path / "runs.sqlite"
            agent = r.AgentSpec("bundle", "Use the three tools.", names)
            if temporal:
                from temporalio.client import Client

                client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
                queue = "tool-bundle-" + scope.principal
                components["effect_journal"] = {
                    "adapter": "postgres",
                    "config": {
                        "dsn_env": "RALF_TEST_POSTGRES_DSN",
                        "backend_id": "bundle-effects",
                        "initialize": True,
                    },
                }
                profile = r.TemporalProfile("mixed", "1", providers, components)
                builder = r.TemporalRuntimeBuilder(registry)

                @asynccontextmanager
                async def opened():
                    assembly = await builder.abuild(profile, scope=scope)
                    try:
                        await assembly.start_worker(client, task_queue=queue)
                        engine = assembly.create_engine(
                            client, task_queue=queue, activity_timeout=10
                        )
                        async with r.Runtime.from_temporal(engine) as host:
                            yield host
                    finally:
                        await assembly.aclose(wait_timeout=30)
            else:
                profile = r.RuntimeProfile("mixed", "1", providers, components)
                with pytest.raises(ValidationError, match="abuild"):
                    local.build(profile, path, scope=scope)
                assert not path.exists()

                @asynccontextmanager
                async def opened():
                    async with await r.Runtime.afrom_profile(
                        profile, path, builder=local, scope=scope
                    ) as host:
                        yield host

            async with opened() as host:
                handle = await host.create_agent(agent).submit("fixture", command_id="once")
                (review,) = await pending_count(handle, 1, state="waiting_approval")
                ref = handle.ref
                assert python_calls == [7] and len(http_calls) == 1
                assert not business_calls(mcp_calls)
            async with opened() as host:
                handle = await host.aattach(ref)
                await approved(host, review)
                result = (await handle.wait(wait_timeout=20, terminal_only=True)).snapshot
                assert result.state == "succeeded" and result.result == "done", result.error
            if temporal:
                await r.replay_temporal_history(
                    await client.get_workflow_handle(ref.run_id).fetch_history(),
                    namespace=client.namespace,
                )
            assert python_calls == [7] and len(http_calls) == len(business_calls(mcp_calls)) == 1
            assert sum(item["verb"] == "GET" for item in mcp_calls) == 1

        asyncio.run(asyncio.wait_for(run(), 75))
    with sqlite3.connect(tmp_path / "business.sqlite") as connection:
        assert connection.execute("SELECT count(*) FROM effects").fetchone()[0] == 1
