"""Facade observations never drive or cancel authoritative business work."""

import asyncio
from dataclasses import replace

import pytest

import relf_agent as r
from relf_agent.errors import AuthorizationDenied, DefinitionMismatch, ValidationError

from .helpers import ScriptedProvider


def api():
    assert hasattr(r, "Runtime"), "Missing independently hosted Runtime"
    return r.Runtime


def engine(path, provider, **options):
    return r.LocalEngine(
        r.SQLiteStore(path),
        providers={"default": provider},
        tools=options.pop("tools", r.ToolRegistry()),
        **options,
    )


@pytest.mark.parametrize("nested", [False, True])
def test_close_parks_composite_on_original_child_reconciliation(tmp_path, nested):
    async def exercise():
        visible, effects = False, []

        async def change(arguments, context):
            effects.append(context.effect_key)
            raise TimeoutError("The business write committed before its response")

        async def reconcile(arguments, context):
            assert effects == [context.effect_key]
            return {"applied": True} if visible else None

        tools = r.ToolRegistry()
        tools.register(
            r.ToolSpec("change", "Change", {"type": "object"}, effect="queryable_write"),
            change,
            reconciler=reconcile,
        )
        provider = ScriptedProvider(
            [r.ModelResponse(tool_calls=[r.ToolCall("change", {})]), r.ModelResponse("done")]
        )
        graph = r.TeamSpec("team", {"worker": r.AgentSpec("worker", "Do it", ("change",))})
        if nested:
            graph = r.TeamSpec("outer", {"team": graph})
        path = tmp_path / "resume.sqlite"
        runtime = r.Runtime(engine(path, provider, tools=tools), owned=True)
        async with runtime:
            root = await runtime.create_agent(graph).submit("task", command_id="original")
            (control,) = (await root.wait_for_control(wait_timeout=5)).controls
            assert control["kind"] == "reconciliation" and control["ref"] != root.ref.to_dict()
            ref = root.ref
        assert runtime.close_report.parked == (ref,)
        assert len(effects) == 1

        visible = True
        async with r.Runtime(engine(path, provider, tools=tools), owned=True) as runtime:
            root = await runtime.aattach(ref)
            assert (await root.status()).state == "outcome_unknown"
            assert await root.pending() == [control]
            await root.resume()
            done = (await root.wait(wait_timeout=5, terminal_only=True)).snapshot
            assert (done.state, done.result) == ("succeeded", "done"), await root.failure_trace()
            assert (await root.diagnostics()).budget["held"] == 0
        assert len(effects) == 1

    asyncio.run(exercise())


def test_close_does_not_park_composite_without_a_reconciliation_control(tmp_path):
    async def exercise():
        class Provider:
            identity = {"kind": "unknown-model-only", "version": "1"}

            async def complete(self, messages, tools):
                raise r.ProviderError("Model response was lost")

        runtime = r.Runtime(engine(tmp_path / "model.sqlite", Provider()), owned=True)
        root = await runtime.create_agent(
            r.TeamSpec("team", {"worker": r.AgentSpec("worker", "Answer")})
        ).submit("task", command_id="original")
        try:
            assert (await root.wait(wait_timeout=5)).snapshot.state == "outcome_unknown"
            assert await root.pending() == []
            with pytest.raises(r.CloseIncomplete) as failed:
                await runtime.aclose()
            assert isinstance(failed.value.__cause__, r.ExecutionHostFailed)
        finally:
            await root.cancel(command_id="stop")
            await runtime.aclose()

    asyncio.run(exercise())


@pytest.mark.parametrize("cancel", [False, True])
def test_wait_timeout_or_cancellation_preserves_hosted_run(cancel, tmp_path):
    async def scenario():
        started, release = asyncio.Event(), asyncio.Event()

        class Provider:
            identity = {"kind": "facade-delayed", "version": "1"}

            async def complete(self, messages, tools):
                started.set()
                await release.wait()
                return r.ModelResponse(output="done")

        runtime = api()(engine(tmp_path / "wait.sqlite", Provider()), owned=True)
        async with runtime:
            agent = runtime.create_agent(r.AgentSpec("a", "A"))
            run = await agent.submit("q", command_id="s")
            await started.wait()
            if cancel:
                observer = asyncio.create_task(run.wait())
                await asyncio.sleep(0)
                observer.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await observer
            else:
                result = await run.wait(wait_timeout=0)
                assert result.wait_reason == "observation_timeout"
            assert (await run.status()).state == "running"
            release.set()
            result = await run.wait(wait_timeout=1)
            assert result.snapshot.result == "done"
            assert not any(event.kind == "run_cancelled" for event in await run.events())

    asyncio.run(scenario())


def test_duplicate_submission_has_one_hosted_execution(tmp_path):
    async def scenario():
        provider = ScriptedProvider([r.ModelResponse(output="ok")])
        async with api()(engine(tmp_path / "duplicate.sqlite", provider), owned=True) as runtime:
            agent = runtime.create_agent(r.AgentSpec("a", "A"))
            first = await agent.submit("q", command_id="s")
            second = await agent.submit("q", command_id="s")
            assert first.ref == second.ref
            await first.wait(wait_timeout=1)
            assert provider.calls == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("kind", ["sequence", "graph", "team", "dynamic", "bound"])
def test_existing_local_compositions_execute_through_new_entry(kind, tmp_path):
    async def scenario():
        spec = r.AgentSpec("a", "A")
        definition = {
            "sequence": r.WorkflowSpec("s", [spec]),
            "graph": r.GraphWorkflowSpec("g", [r.GraphNode("a", agent=spec)], max_concurrency=2),
            "team": r.TeamSpec("t", {"a": spec}),
            "dynamic": r.DynamicWorkflowSpec("d", {"a": spec}),
            "bound": r.AgentDefinition(spec, r.AgentBindingDescriptor()),
        }[kind]
        async with api()(
            engine(tmp_path / "compose.sqlite", ScriptedProvider([r.ModelResponse(output="ok")])),
            owned=True,
        ) as runtime:
            result = await runtime.create_agent(definition).run("q", command_id="s", wait_timeout=1)
            assert result.snapshot.state == "succeeded"

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "option", [{"session_id": "shared"}, {"deadline_at": True}, {"queue": True}]
)
def test_unsupported_business_semantics_refuse_before_acceptance(option, tmp_path):
    async def scenario():
        raw = engine(tmp_path / "unsupported.sqlite", ScriptedProvider([]))
        async with api()(raw, owned=True) as runtime:
            with pytest.raises(ValidationError):
                await runtime.create_agent(r.AgentSpec("a", "A")).submit(
                    "q", command_id="s", **option
                )
            assert raw.store.conn.execute("SELECT count(*) FROM runs").fetchone()[0] == 0

    asyncio.run(scenario())


def test_attach_validates_scope_authority_release_and_never_resumes(tmp_path):
    async def scenario():
        provider = ScriptedProvider([r.ModelResponse(output="ok")])
        raw = engine(tmp_path / "attach.sqlite", provider)
        handle = raw.submit(r.AgentSpec("a", "A"), "q", command_id="s")
        async with api()(raw, owned=True) as runtime:
            ref = runtime.reference(handle.run_id)
            run = runtime.attach(ref)
            assert (await run.wait(wait_timeout=0)).snapshot.state == "queued"
            assert provider.calls == 0
            for bad in [
                replace(ref, authority_locator="wrong"),
                replace(ref, release_digest="b" * 64),
            ]:
                with pytest.raises(DefinitionMismatch):
                    runtime.attach(bad)
            with pytest.raises(AuthorizationDenied):
                runtime.attach(replace(ref, principal="other"))
            await run.resume()
            assert (await run.wait(wait_timeout=1)).snapshot.state == "succeeded"

    asyncio.run(scenario())


def test_closed_borrowed_agent_keeps_handle_and_shared_runtime_usable(tmp_path):
    async def scenario():
        provider = ScriptedProvider([r.ModelResponse(output="one"), r.ModelResponse(output="two")])
        async with api()(engine(tmp_path / "shared.sqlite", provider), owned=True) as runtime:
            agent = runtime.create_agent(r.AgentSpec("a", "A"))
            run = await agent.submit("q", command_id="one")
            await agent.aclose()
            assert (await run.wait(wait_timeout=1)).snapshot.result == "one"
            with pytest.raises(r.RuntimeClosed):
                await agent.submit("q", command_id="closed")
            assert (
                await runtime.create_agent(r.AgentSpec("b", "B")).run(
                    "q", command_id="two", wait_timeout=1
                )
            ).snapshot.result == "two"
        with pytest.raises(r.RuntimeClosed):
            await run.status()

    asyncio.run(scenario())


def test_terminal_history_is_not_retained_as_runtime_tasks(tmp_path):
    async def scenario():
        provider = ScriptedProvider([r.ModelResponse(output="ok") for _ in range(100)])
        async with api()(engine(tmp_path / "bounded.sqlite", provider), owned=True) as runtime:
            agent = runtime.create_agent(r.AgentSpec("a", "A"))
            for index in range(100):
                result = await agent.run("q", command_id=str(index), wait_timeout=1)
                assert result.snapshot.state == "succeeded"
                assert result.snapshot.result == "ok"
            # A terminal observation can precede the hosted drive's done callback.
            # Observe actual idle without closing, draining or restarting the host.
            async with asyncio.timeout(1):
                while runtime.hosting_status["running"]:  # noqa: ASYNC110 - no public idle event
                    await asyncio.sleep(0)
            assert provider.calls == 100
            assert runtime.hosting_status == {"running": 0, "paused": 0, "failed": 0}

    asyncio.run(scenario())


def test_changed_host_scope_refuses_before_any_run_is_accepted(tmp_path):
    async def scenario():
        raw = engine(tmp_path / "scope.sqlite", ScriptedProvider([]))
        runtime = api()(raw, owned=True)
        raw.scope = r.Scope(principal="changed")
        with pytest.raises(DefinitionMismatch):
            await runtime.create_agent(r.AgentSpec("a", "A")).submit("q", command_id="s")
        assert raw.store.conn.execute("SELECT count(*) FROM runs").fetchone()[0] == 0
        raw.scope = r.Scope()
        await runtime.aclose()

    asyncio.run(scenario())


@pytest.mark.parametrize("asynchronous", [False, True])
def test_profile_invalid_close_configuration_does_not_allocate_store(asynchronous, tmp_path):
    async def scenario():
        from relf_agent import RuntimeProfile

        profile = RuntimeProfile("p", "1", {"default": {"adapter": "offline-echo"}})
        path = tmp_path / "invalid.sqlite"
        with pytest.raises(ValidationError):
            if asynchronous:
                await api().afrom_profile(profile, path, close_policy="handoff")
            else:
                api().from_profile(profile, path, close_policy="handoff")
        assert not path.exists()

    asyncio.run(scenario())


def test_standalone_agent_explicit_model_and_typed_tool(tmp_path):
    async def scenario():
        api()
        tools = r.ToolRegistry()

        def lookup(value: int) -> dict:
            return {"value": value}

        tools.register_function(lookup, effect="read_only")
        from relf_agent.types import ToolCall

        provider = ScriptedProvider(
            [
                r.ModelResponse(tool_calls=[ToolCall("lookup", {"value": 7})]),
                r.ModelResponse(output="ok"),
            ]
        )
        async with r.Agent(
            model=provider, tools=tools, db_path=tmp_path / "standalone.sqlite"
        ) as agent:
            run = await agent.submit("q", command_id="s")
            result = await run.wait(wait_timeout=1)
            assert result.snapshot.state == "succeeded"
            tool = next(a for a in result.snapshot.actions if a["kind"] == "tool")
            assert tool["result"] == {"value": 7}
        with pytest.raises(r.RuntimeClosed):
            await run.status()

    asyncio.run(scenario())


@pytest.mark.parametrize("registered", [False, True])
def test_standalone_agent_refuses_function_list_with_actionable_guidance_before_io(
    tmp_path, registered
):
    def lookup(value: int) -> dict:
        return {"value": value}

    if registered:
        registry = r.ToolRegistry()
        registry.register_function(lookup, effect="read_only")
    path = tmp_path / "not-created" / "runs.sqlite"
    with pytest.raises(ValidationError, match="ToolRegistry"):
        r.Agent(model=ScriptedProvider([]), tools=[lookup], db_path=path)
    assert not path.parent.exists()


def test_explicit_cancel_preserves_business_cancel_and_close_cancel_policy(tmp_path):
    async def scenario():
        started, release = asyncio.Event(), asyncio.Event()

        class Provider:
            identity = {"kind": "cancel-facade", "version": "1"}

            async def complete(self, messages, tools):
                started.set()
                await release.wait()
                return r.ModelResponse(output="late")

        async with api()(
            engine(tmp_path / "cancel.sqlite", Provider()), owned=True, close_policy="cancel"
        ) as runtime:
            run = await runtime.create_agent(r.AgentSpec("a", "A")).submit("q", command_id="s")
            await started.wait()
            first = await run.cancel(command_id="c")
            assert await run.cancel(command_id="c") == first
            release.set()
            result = await run.wait(wait_timeout=1)
            assert result.snapshot.state == "cancelled"

    asyncio.run(scenario())


def test_missing_original_provider_reports_host_error_without_replacing_run(tmp_path):
    async def scenario():
        provider = ScriptedProvider([])
        raw = engine(tmp_path / "host-failure.sqlite", provider)
        receipt = raw.submit(r.AgentSpec("a", "A"), "q", command_id="s")
        runtime = api()(raw, owned=True)
        ref = runtime.reference(receipt.run_id)
        raw.providers.clear()
        run = await runtime.resume(ref)
        with pytest.raises(r.ExecutionHostFailed):
            await run.wait(wait_timeout=1)
        assert raw.status(ref.run_id).state == "queued" and provider.calls == 0
        raw.providers["default"] = ScriptedProvider([r.ModelResponse(output="ok")])
        await run.resume()
        assert (await run.wait(wait_timeout=1)).snapshot.state == "succeeded"
        await runtime.aclose()

    asyncio.run(scenario())


def test_nested_approval_control_wakes_root_and_exposes_original_action_owner(tmp_path):
    async def scenario():
        from relf_agent.types import ToolCall

        writes = []
        tools = r.ToolRegistry()
        tools.register(
            r.ToolSpec("change", "Change", {"type": "object"}, requires_approval=True),
            lambda a, c: writes.append(c.effect_key) or {"applied": True},
        )
        nested = r.TeamSpec(
            "outer", {"inner": r.TeamSpec("inner", {"worker": r.AgentSpec("a", "A", ("change",))})}
        )
        provider = ScriptedProvider(
            [r.ModelResponse(tool_calls=[ToolCall("change", {})]), r.ModelResponse(output="ok")]
        )
        async with api()(
            engine(tmp_path / "nested-control.sqlite", provider, tools=tools), owned=True
        ) as runtime:
            root = await runtime.create_agent(nested).submit("q", command_id="s")
            assert (await root.wait(wait_timeout=1)).snapshot.state == "waiting_approval"
            pending = await root.pending()
            assert len(pending) == 1 and pending[0]["kind"] == "approval"
            owner = runtime.attach(r.RunRef.from_dict(pending[0]["ref"]))
            assert owner.ref.run_id != root.ref.run_id
            await owner.approve(pending[0]["action_id"], pending[0]["digest"], command_id="approve")
            assert (
                await root.wait(wait_timeout=1, terminal_only=True)
            ).snapshot.state == "succeeded"
            assert len(writes) == 1

    asyncio.run(scenario())


def test_control_wait_ignores_parent_pause_after_child_approval(tmp_path):
    async def scenario():
        effects = []
        tools = r.ToolRegistry()
        tools.register(
            r.ToolSpec("change", "Change", {"type": "object"}, requires_approval=True),
            lambda a, c: effects.append(c.effect_key) or {"applied": True},
        )
        provider = ScriptedProvider(
            [
                r.ModelResponse(tool_calls=[r.ToolCall("change", {}, "first")]),
                r.ModelResponse(tool_calls=[r.ToolCall("change", {}, "second")]),
                r.ModelResponse(output="ok"),
            ]
        )
        path = tmp_path / "control.sqlite"
        definition = r.TeamSpec("team", {"child": r.AgentSpec("a", "A", ("change",))})

        async with r.Runtime(engine(path, provider, tools=tools), owned=True) as runtime:
            root = await runtime.create_agent(definition).submit("q", command_id="submit")
            paused = await root.wait(wait_timeout=1)
            assert paused.snapshot.state == "waiting_approval"
            ref = root.ref
            (old,) = await root.pending()

        raw = engine(path, provider, tools=tools)
        async with r.Runtime(raw, owned=True) as runtime:
            root = runtime.attach(ref)
            available = await root.wait_for_control(wait_timeout=0)
            assert available.wait_reason == "control_available"
            assert available.controls == (old,)
            available.controls[0]["ref"]["run_id"] = "modified"
            assert (await root.wait_for_control(wait_timeout=0)).controls == (old,)
            with pytest.raises(ValidationError, match="finite non-negative"):
                await root.wait_for_control(wait_timeout=True)

            # Record the child command directly, without scheduling the parked parent.
            child = runtime.attach(r.RunRef.from_dict(old["ref"]))
            decision = raw.approve(
                child.ref.run_id, old["action_id"], old["digest"], command_id="first"
            )
            legacy = await root.wait(wait_timeout=0)
            assert legacy.snapshot.state == "waiting_approval"
            assert await root.pending() == []
            stale = await root.wait_for_control(wait_timeout=0)
            assert stale.wait_reason == "observation_timeout"
            assert stale.controls == () and stale.snapshot == legacy.snapshot

            watcher = asyncio.create_task(root.wait_for_control())
            await asyncio.sleep(0.03)
            assert not watcher.done()
            watcher.cancel()
            with pytest.raises(asyncio.CancelledError):
                await watcher
            assert effects == [] and (await root.status()).state == "waiting_approval"
            assert (
                raw.approve(child.ref.run_id, old["action_id"], old["digest"], command_id="first")
                == decision
            )

            await root.resume()
            ready = await root.wait_for_control(wait_timeout=1)
            (next_item,) = ready.controls
            assert ready.wait_reason == "control_available"
            assert next_item["ref"] == old["ref"]
            assert next_item["action_id"] != old["action_id"] and len(effects) == 1
            await child.approve(next_item["action_id"], next_item["digest"], command_id="second")
            done = await root.wait_for_control(wait_timeout=1)
            assert done.wait_reason == "state_reached" and done.controls == ()
            assert done.snapshot.state == "succeeded" and len(effects) == 2

    asyncio.run(scenario())


def test_cancelled_child_keeps_action_evidence_without_advertising_approval(tmp_path):
    async def scenario():
        effects = []
        tools = r.ToolRegistry()
        tools.register(
            r.ToolSpec("change", "Change", {"type": "object"}, requires_approval=True),
            lambda a, c: effects.append(c.effect_key) or {"applied": True},
        )
        provider = ScriptedProvider(
            [r.ModelResponse(tool_calls=[r.ToolCall("change", {}, "first")])]
        )
        path = tmp_path / "cancel-control.sqlite"
        definition = r.TeamSpec("team", {"child": r.AgentSpec("a", "A", ("change",))})
        async with r.Runtime(engine(path, provider, tools=tools), owned=True) as runtime:
            root = await runtime.create_agent(definition).submit("q", command_id="submit")
            (target,) = (await root.wait_for_control(wait_timeout=1)).controls
            root_ref = root.ref
            child_ref = r.RunRef.from_dict(target["ref"])

        raw = engine(path, provider, tools=tools)
        async with r.Runtime(raw, owned=True) as runtime:
            root, child = runtime.attach(root_ref), runtime.attach(child_ref)
            raw.cancel(child_ref.run_id, command_id="cancel-child")
            assert (await root.status()).state == "waiting_approval"
            snapshot = await child.status()
            assert snapshot.state == "cancelled"
            assert any(a["id"] == target["action_id"] for a in snapshot.actions)
            assert snapshot.pending == ()
            assert await root.pending() == []
            watched = await root.wait_for_control(wait_timeout=0)
            assert watched.wait_reason == "observation_timeout" and watched.controls == ()
            late = raw.approve(
                child_ref.run_id, target["action_id"], target["digest"], command_id="late"
            )
            assert late.outcome["reason"] == "target_closed"
            assert (
                raw.approve(
                    child_ref.run_id, target["action_id"], target["digest"], command_id="late"
                )
                == late
            )
            assert effects == []
            await root.resume()
            done = await root.wait_for_control(wait_timeout=1)
            assert done.snapshot.state == "failed" and done.controls == ()

    asyncio.run(scenario())


def test_cancelled_local_tree_retains_original_unknown_effect_for_reconciliation(tmp_path):
    async def scenario():
        effects = []
        tools = r.ToolRegistry()

        def change(args, context):
            effects.append(context.effect_key)
            raise ConnectionError("Original write reply was lost")

        tools.register(
            r.ToolSpec("change", "Change", {"type": "object"}, effect="unqueryable_write"),
            change,
        )
        provider = ScriptedProvider([r.ModelResponse(tool_calls=[r.ToolCall("change", {})])])
        path = tmp_path / "cancel-unknown.sqlite"
        definition = r.TeamSpec("team", {"child": r.AgentSpec("a", "A", ("change",))})
        async with r.Runtime(engine(path, provider, tools=tools), owned=True) as runtime:
            root = await runtime.create_agent(definition).submit("q", command_id="submit")
            (target,) = (await root.wait_for_control(wait_timeout=1)).controls
            assert target["kind"] == "reconciliation" and len(effects) == 1
            await root.cancel(command_id="cancel")
            terminal = await root.wait(wait_timeout=1, terminal_only=True)
            assert terminal.snapshot.state == "cancelled"
            stopped = await root.wait_for_control(wait_timeout=0)
            assert stopped.snapshot.state == "cancelled" and stopped.controls == ()
            assert await root.pending() == [target]
            child = runtime.attach(r.RunRef.from_dict(target["ref"]))
            receipt = await child.reconcile(target["action_id"], True, command_id="evidence")
            assert receipt == await child.reconcile(
                target["action_id"], True, command_id="evidence"
            )
            assert await root.pending() == [] and len(effects) == 1
            assert (await root.status()).state == "cancelled"

    asyncio.run(scenario())


@pytest.mark.parametrize("asynchronous", [False, True])
def test_rejected_profile_execution_backend_cleans_up_its_real_coordinator(asynchronous, tmp_path):
    async def scenario():
        from relf_agent import RuntimeBuilder, RuntimeProfile

        closed = []

        class Wrapped:
            def __init__(self, raw):
                self.raw = raw

            def __getattr__(self, name):
                return getattr(self.raw, name)

            def close(self):
                self.raw.close()
                closed.append(True)

        def build(store, **options):
            return Wrapped(r.LocalEngine(store, **options))

        profile = RuntimeProfile(
            "p",
            "1",
            {"default": {"adapter": "offline-echo"}},
        )
        path = tmp_path / "rejected.sqlite"
        with pytest.raises(ValidationError):
            if asynchronous:
                await api().afrom_profile(
                    profile, path, builder=RuntimeBuilder(engine_factory=build)
                )
            else:
                api().from_profile(profile, path, builder=RuntimeBuilder(engine_factory=build))
        with engine(path, ScriptedProvider([])):
            pass
        assert closed == [True]

    asyncio.run(scenario())


def test_control_arriving_before_paused_drive_finishes_is_not_lost(tmp_path):
    async def scenario():
        from relf_agent.types import ToolCall

        paused, finish = asyncio.Event(), asyncio.Event()

        class SlowReturnEngine(r.LocalEngine):
            async def drive(self, run_id):
                snapshot = await super().drive(run_id)
                if snapshot.state == "waiting_approval":
                    paused.set()
                    await finish.wait()
                return snapshot

        writes = []
        tools = r.ToolRegistry()
        tools.register(
            r.ToolSpec("change", "Change", {"type": "object"}, requires_approval=True),
            lambda a, c: writes.append(c.effect_key) or {"applied": True},
        )
        provider = ScriptedProvider(
            [r.ModelResponse(tool_calls=[ToolCall("change", {})]), r.ModelResponse(output="ok")]
        )
        raw = SlowReturnEngine(
            r.SQLiteStore(tmp_path / "wake.sqlite"), providers={"default": provider}, tools=tools
        )
        async with api()(raw, owned=True) as runtime:
            run = await runtime.create_agent(r.AgentSpec("a", "A", ("change",))).submit(
                "q", command_id="s"
            )
            await paused.wait()
            action = (await run.status()).pending[0]
            await run.approve(action["action_id"], action["digest"], command_id="a")
            finish.set()
            assert (
                await run.wait(wait_timeout=1, terminal_only=True)
            ).snapshot.state == "succeeded"
            assert len(writes) == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("asynchronous", [False, True])
def test_profile_entry_retains_explicit_trusted_scope(asynchronous, tmp_path):
    async def scenario():
        profile = r.RuntimeProfile("p", "1", {"default": {"adapter": "offline-echo"}})
        scope = r.Scope("workspace", "owner")
        if asynchronous:
            runtime = await api().afrom_profile(profile, tmp_path / "scoped.sqlite", scope=scope)
        else:
            runtime = api().from_profile(profile, tmp_path / "scoped.sqlite", scope=scope)
        async with runtime:
            run = await runtime.create_agent(r.AgentSpec("a", "A")).submit("q", command_id="s")
            assert (run.ref.workspace, run.ref.principal) == ("workspace", "owner")
            assert (await run.wait(wait_timeout=1)).snapshot.state == "succeeded"

    asyncio.run(scenario())


def test_nested_wait_reports_root_host_failure_and_allows_explicit_recovery(tmp_path):
    async def scenario():
        from relf_agent.types import ToolCall

        writes = []
        tools = r.ToolRegistry()
        tools.register(
            r.ToolSpec("change", "Change", {"type": "object"}, requires_approval=True),
            lambda a, c: writes.append(c.effect_key) or {"applied": True},
        )
        provider = ScriptedProvider(
            [r.ModelResponse(tool_calls=[ToolCall("change", {})]), r.ModelResponse(output="ok")]
        )
        raw = engine(tmp_path / "child-host.sqlite", provider, tools=tools)
        runtime = api()(raw, owned=True)
        root = await runtime.create_agent(
            r.TeamSpec("team", {"child": r.AgentSpec("a", "A", ("change",))})
        ).submit("q", command_id="s")
        assert (await root.wait(wait_timeout=1)).snapshot.state == "waiting_approval"
        action = (await root.pending())[0]
        child = runtime.attach(r.RunRef.from_dict(action["ref"]))
        try:
            raw.providers.clear()
            await child.approve(action["action_id"], action["digest"], command_id="approve")
            with pytest.raises(r.ExecutionHostFailed):
                await root.wait(wait_timeout=1, terminal_only=True)
            with pytest.raises(r.ExecutionHostFailed):
                await child.wait(wait_timeout=0.05, terminal_only=True)
        finally:
            raw.providers["default"] = provider
            await child.resume()
            assert (
                await root.wait(wait_timeout=1, terminal_only=True)
            ).snapshot.state == "succeeded"
            assert (await child.wait(wait_timeout=1)).snapshot.state == "succeeded"
            await runtime.aclose()
        assert len(writes) == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("entry", ["factory", "injected"])
@pytest.mark.parametrize("operation", ["submit", "close"])
def test_wrong_loop_first_call_refuses_without_preventing_owner_loop_recovery(
    entry, operation, tmp_path
):
    owner, foreign = asyncio.new_event_loop(), asyncio.new_event_loop()
    closed = []

    class Client:
        async def aclose(self):
            assert asyncio.get_running_loop() is owner
            closed.append(True)

    async def factory(config, context):
        context.own_async(Client())
        return ScriptedProvider([r.ModelResponse(output="ok")])

    registry = r.ComponentRegistry()
    registry.register_async("provider", "managed", factory)
    builder = r.RuntimeBuilder(registry)
    profile = r.RuntimeProfile("p", "1", {"default": {"adapter": "managed"}})

    async def create():
        if entry == "factory":
            return await api().afrom_profile(profile, tmp_path / "loop.sqlite", builder=builder)
        return api()(await builder.abuild(profile, tmp_path / "loop.sqlite"), owned=True)

    runtime = owner.run_until_complete(create())
    agent = runtime.create_agent(r.AgentSpec("a", "A"))

    async def wrong():
        with pytest.raises(ValidationError):
            if operation == "submit":
                await agent.submit("q", command_id="wrong")
            else:
                await runtime.aclose()

    async def recover():
        assert runtime.state == "open"
        assert runtime.engine.store.conn.execute("SELECT count(*) FROM runs").fetchone()[0] == 0
        result = await agent.run("q", command_id="owner", wait_timeout=1)
        assert result.snapshot.state == "succeeded"
        await runtime.aclose()
        assert closed == [True]

    try:
        foreign.run_until_complete(wrong())
        owner.run_until_complete(recover())
    finally:
        owner.run_until_complete(runtime.engine.aclose())
        owner.close()
        foreign.close()
