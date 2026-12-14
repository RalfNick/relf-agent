import asyncio
import os
import uuid

import pytest

import relf_agent as r

pytest.importorskip("opentelemetry.sdk.trace")

from opentelemetry import trace
from opentelemetry.sdk.trace import SpanProcessor, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from .test_record_stream import approved, pending_count


class FixtureProvider:
    identity = {"kind": "fixture-provider", "version": "1"}

    async def complete(self, messages, tools):
        if any(message["role"] == "tool" for message in messages):
            return r.ModelResponse("private-result")
        return r.ModelResponse(
            tool_calls=(r.ToolCall("read", {"value": "private-argument"}, "call"),)
        )


def tools_and_calls():
    calls = []
    tools = r.ToolRegistry()

    @tools.tool(effect="read_only", requires_approval=True)
    def read(value: str):
        calls.append(value)
        return {"result": "private-tool-result"}

    return tools, calls


def setup_tracing(*, broken_finish=False, **tracing_options):
    provider = TracerProvider()
    memory = InMemorySpanExporter()
    provider.add_span_processor(SimpleSpanProcessor(memory))
    if broken_finish:

        class RaisingProcessor(SpanProcessor):
            def on_end(self, span):
                if span.name.startswith("relf."):
                    raise RuntimeError("private-export-failure")

        provider.add_span_processor(RaisingProcessor())
    tracing = r.OpenTelemetryTracing(provider.get_tracer("relf-tests"), **tracing_options)
    return provider, memory, tracing


def assert_redacted(spans, ref, backend):
    assert [span.name for span in spans] == [
        "relf.model.invoke",
        "relf.tool.execute",
        "relf.model.invoke",
    ]
    run_key = r.OpenTelemetryTracing.run_key(ref, backend=backend)
    assert all(span.attributes["relf.run.key"] == run_key for span in spans)
    assert all(span.attributes["relf.execution.backend"] == backend for span in spans)
    assert all(span.attributes["relf.invocation.outcome"] == "returned" for span in spans)
    assert all(span.end_time >= span.start_time and not span.events for span in spans)
    assert all(
        set(span.attributes)
        <= {
            "relf.execution.backend",
            "relf.invocation.operation",
            "relf.invocation.outcome",
            "relf.run.key",
            "relf.action.key",
            "relf.attempt.key",
        }
        for span in spans
    )
    assert all(
        "private-" not in span.to_json() and ref.run_id not in span.to_json() for span in spans
    )


@pytest.mark.parametrize("broken_finish", [False, True])
def test_local_traces_model_and_only_approved_tool_without_changing_receipt(
    tmp_path, broken_finish
):
    async def run():
        provider, memory, tracing = setup_tracing(broken_finish=broken_finish)
        tools, calls = tools_and_calls()
        try:
            engine = r.LocalEngine(
                r.SQLiteStore(tmp_path / "runtime.sqlite"),
                providers={"default": FixtureProvider()},
                tools=tools,
                telemetry=tracing,
                scope=r.Scope("private-workspace", "private-principal"),
            )
            async with r.Runtime(engine, owned=True) as host:
                agent = host.create_agent(r.AgentSpec("a", "private-instructions", ("read",)))
                with provider.get_tracer("test").start_as_current_span("application") as outer:
                    run = await agent.submit("private-input", command_id="private-command")
                    (review,) = await pending_count(run, 1, state="waiting_approval")
                    assert [span.name for span in memory.get_finished_spans()] == [
                        "relf.model.invoke"
                    ]
                    assert not calls
                    await approved(host, review)
                    done = (await run.wait(wait_timeout=12, terminal_only=True)).snapshot
                    assert done.state == "succeeded" and done.result == "private-result"
                    spans = memory.get_finished_spans()
                    assert_redacted(spans, run.ref, "local")
                    assert all(span.parent == outer.get_span_context() for span in spans)
                assert calls == ["private-argument"]
        finally:
            provider.shutdown()

    asyncio.run(asyncio.wait_for(run(), 25))


def test_tracing_failure_and_cancellation_do_not_change_original_errors():
    from relf_agent.telemetry import invocation_span

    class BrokenTracer:
        def start_span(self, name, **options):
            raise RuntimeError("private-start-failure")

    broken = r.OpenTelemetryTracing(BrokenTracer())
    marker = ValueError("private-business-exception")
    with pytest.raises(ValueError) as raised, invocation_span(broken, "local", "model"):
        raise marker
    assert raised.value is marker
    provider, memory, tracing = setup_tracing()
    before = trace.get_current_span()
    try:
        with pytest.raises(ValueError) as raised, invocation_span(tracing, "local", "model"):
            raise marker
        assert raised.value is marker
        with pytest.raises(asyncio.CancelledError), invocation_span(tracing, "local", "tool"):
            raise asyncio.CancelledError
        assert trace.get_current_span() is before
        errored, cancelled = memory.get_finished_spans()
        assert (
            errored.status.status_code is trace.StatusCode.ERROR
            and errored.status.description is None
        )
        assert errored.attributes["relf.invocation.outcome"] == "error"
        assert cancelled.attributes["relf.invocation.outcome"] == "cancelled"
        assert all(
            not span.events and "private-" not in span.to_json() for span in (errored, cancelled)
        )
    finally:
        provider.shutdown()


def test_local_query_only_reconciliation_keeps_correlation(tmp_path):
    async def run():
        provider, memory, tracing = setup_tracing()
        tools = r.ToolRegistry()
        effects = []

        async def write(args, context):
            effects.append((args["value"], context.effect_key))
            raise ConnectionError("private-business-response-lost")

        async def reconcile(args, context):
            assert effects == [(args["value"], context.effect_key)]
            return {"result": "private-original-result"}

        tools.register(
            r.ToolSpec(
                "read",
                "Verify one fixture value",
                {
                    "type": "object",
                    "properties": {"value": {"type": "string"}},
                    "required": ["value"],
                },
                effect="queryable_write",
            ),
            write,
            reconciler=reconcile,
        )
        try:
            with r.LocalEngine(
                r.SQLiteStore(tmp_path / "reconcile.sqlite"),
                providers={"default": FixtureProvider()},
                tools=tools,
                telemetry=tracing,
            ) as engine:
                started = engine.submit(
                    r.AgentSpec("a", "private-instructions", ("read",)),
                    "private-input",
                    command_id="private-command",
                )
                assert (await engine.drive(started.run_id)).state == "waiting_reconciliation"
                assert (await engine.drive(started.run_id)).state == "succeeded"
            model, tool, query, final = memory.get_finished_spans()
            assert [span.name for span in (model, tool, query, final)] == [
                "relf.model.invoke",
                "relf.tool.execute",
                "relf.tool.reconcile",
                "relf.model.invoke",
            ]
            assert tool.attributes["relf.attempt.key"] == query.attributes["relf.attempt.key"]
            assert tool.attributes["relf.invocation.outcome"] == "error"
            assert query.attributes["relf.invocation.outcome"] == "returned"
            assert len(effects) == 1
            assert all("private-" not in span.to_json() for span in (model, tool, query, final))
        finally:
            provider.shutdown()

    asyncio.run(asyncio.wait_for(run(), 25))


def test_local_profile_borrows_tracing_without_putting_it_in_release(tmp_path):
    async def run():
        provider, memory, tracing = setup_tracing()
        profile = r.RuntimeProfile(
            "observe", "1", {"default": {"adapter": "offline-echo", "config": {}}}
        )
        try:
            with r.RuntimeBuilder().build(
                profile, tmp_path / "next.sqlite", telemetry=tracing
            ) as engine:
                handle = engine.submit(
                    r.AgentSpec("a", "private-question"), "private-input", command_id="one"
                )
                assert (await engine.drive(handle.run_id)).state == "succeeded"
                assert "telemetry" not in engine.diagnostics(handle.run_id).manifest
            assert len(memory.get_finished_spans()) == 1
            assert "private-" not in memory.get_finished_spans()[0].to_json()
        finally:
            provider.shutdown()

    asyncio.run(asyncio.wait_for(run(), 20))


def test_temporal_profile_borrows_tracing_without_changing_release(tmp_path):
    async def run():
        provider, memory, tracing = setup_tracing()
        profile = r.TemporalProfile("observe", "1", {"default": {"adapter": "offline-echo"}})
        builder = r.TemporalRuntimeBuilder(base_dir=tmp_path)
        try:
            normal = await builder.abuild(profile)
            expected_release = normal.release
            await normal.aclose()
            instrumented = await builder.abuild(profile, telemetry=tracing)
            try:
                assert instrumented.release == expected_release
            finally:
                await instrumented.aclose()
            with provider.get_tracer("host").start_as_current_span("host.after_close"):
                pass
            assert [span.name for span in memory.get_finished_spans()] == ["host.after_close"]
        finally:
            provider.shutdown()

    asyncio.run(asyncio.wait_for(run(), 20))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_worker_observes_original_invocations_across_replacement():
    from temporalio.client import Client

    async def run():
        provider, memory, tracing = setup_tracing()
        tools, calls = tools_and_calls()
        options = dict(providers={"default": FixtureProvider()}, tools=tools)
        normal = r.TemporalRuntime(**options)
        first = r.TemporalRuntime(**options, telemetry=tracing)
        assert first.manifest == normal.manifest
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "tracing-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=normal.manifest,
            scope=r.Scope("private-workspace", "private-principal"),
            activity_timeout=15,
        )
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=first):
                async with r.Runtime.from_temporal(engine) as host:
                    agent = host.create_agent(r.AgentSpec("a", "private-instructions", ("read",)))
                    run = await agent.submit("private-input", command_id="private-command")
                    ref = run.ref
                    (review,) = await pending_count(run, 1, state="waiting_approval")
                    assert [span.name for span in memory.get_finished_spans()] == [
                        "relf.model.invoke"
                    ]
                    assert not calls
            replacement = r.TemporalRuntime(**options, telemetry=tracing)
            assert replacement.manifest == first.manifest
            async with r.build_temporal_worker(client, task_queue=queue, runtime=replacement):
                async with r.Runtime.from_temporal(engine) as host:
                    run = await host.aattach(ref)
                    assert await pending_count(run, 1, state="waiting_approval") == [review]
                    await approved(host, review)
                    done = (await run.wait(wait_timeout=25, terminal_only=True)).snapshot
                    assert done.state == "succeeded" and done.result == "private-result"
                    assert_redacted(memory.get_finished_spans(), run.ref, "temporal")
                    assert calls == ["private-argument"]
            history = await client.get_workflow_handle(ref.run_id).fetch_history()
            await r.replay_temporal_history(history, namespace=client.namespace)
            assert len(memory.get_finished_spans()) == 3
        finally:
            await engine.aclose()
            provider.shutdown()

    asyncio.run(asyncio.wait_for(run(), 100))


def test_local_run_trace_survives_reopen_and_duplicate_submit(tmp_path):
    from opentelemetry import baggage

    async def run():
        provider, initial_spans, tracing = setup_tracing(propagate_runs=True)
        replacement, resumed_spans, resumed_tracing = setup_tracing(propagate_runs=True)
        tools, calls = tools_and_calls()
        options = dict(providers={"default": FixtureProvider()}, tools=tools)
        spec = r.AgentSpec("a", "private-instructions", ("read",))

        def host(telemetry):
            return r.Runtime(
                r.LocalEngine(
                    r.SQLiteStore(tmp_path / "runtime.sqlite"), **options, telemetry=telemetry
                ),
                owned=True,
            )

        try:
            async with host(tracing) as first:
                agent = first.create_agent(spec)
                with provider.get_tracer("app").start_as_current_span("submitter") as outer:
                    from opentelemetry import context

                    token = context.attach(baggage.set_baggage("private-account", "private-value"))
                    try:
                        handle = await agent.submit("private-input", command_id="private-command")
                    finally:
                        context.detach(token)
                ref = handle.ref
                (review,) = await pending_count(handle, 1, state="waiting_approval")
                assert not calls
                [submitted] = [
                    s for s in initial_spans.get_finished_spans() if s.name == "relf.run.submit"
                ]
                assert submitted.parent == outer.context
            with replacement.get_tracer("app").start_as_current_span("approver") as unrelated:
                async with host(resumed_tracing) as second:
                    repeated = await second.create_agent(spec).submit(
                        "private-input", command_id="private-command"
                    )
                    assert repeated.ref == ref
                    await approved(second, review)
                    assert (
                        await repeated.wait(wait_timeout=15, terminal_only=True)
                    ).snapshot.state == "succeeded"
                    assert calls == ["private-argument"]
            spans = resumed_spans.get_finished_spans()
            assert not any(s.name == "relf.run.submit" for s in spans)
            [tool] = [s for s in spans if s.name == "relf.tool.execute"]
            assert tool.context.trace_id == submitted.context.trace_id != unrelated.context.trace_id
            drive = next(s for s in spans if s.context.span_id == tool.parent.span_id)
            assert drive.name == "relf.run.drive"
            assert drive.parent.span_id == submitted.context.span_id
            assert all("private-" not in s.to_json() for s in spans)
            assert "private-account" not in (tmp_path / "runtime.sqlite").read_bytes().decode(
                errors="ignore"
            )
        finally:
            provider.shutdown()
            replacement.shutdown()

    asyncio.run(asyncio.wait_for(run(), 45))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("team", [False, True], ids=["native", "team-child"])
def test_temporal_trace_header_survives_worker_replacement_and_replay(team):
    from temporalio.client import Client

    async def run():
        client_provider, submitted_spans, client_tracing = setup_tracing(propagate_runs=True)
        first_provider, first_spans, first_tracing = setup_tracing(propagate_runs=True)
        next_provider, next_spans, next_tracing = setup_tracing(propagate_runs=True)
        tools, calls = tools_and_calls()
        options = dict(providers={"default": FixtureProvider()}, tools=tools)
        address = os.environ["RALF_TEST_TEMPORAL_ADDRESS"]
        client = await Client.connect(
            address, interceptors=[client_tracing.temporal_client_interceptor()]
        )
        worker_client = await Client.connect(address)
        queue = "run-tracing-" + uuid.uuid4().hex
        first = r.TemporalRuntime(**options, telemetry=first_tracing)
        spec = r.AgentSpec("a", "private-instructions", ("read",))
        definition = r.TeamSpec("team", {"worker": spec}) if team else spec
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=first.orchestration_release,
            scope=r.Scope("trace-tests", queue),
            activity_timeout=15,
        )
        try:
            async with r.build_temporal_worker(worker_client, task_queue=queue, runtime=first):
                async with r.Runtime.from_temporal(engine) as host:
                    with client_provider.get_tracer("client").start_as_current_span(
                        "request"
                    ) as outer:
                        handle = await host.create_agent(definition).submit(
                            "private-input", command_id="private-command"
                        )
                    (review,) = await pending_count(handle, 1)
                    assert not calls
                    ref = handle.ref
            [submitted] = [
                s for s in submitted_spans.get_finished_spans() if s.name == "relf.run.submit"
            ]
            assert submitted.parent == outer.context
            [before] = first_spans.get_finished_spans()
            assert before.name == "relf.model.invoke"
            assert before.parent.is_remote
            assert before.parent.span_id == submitted.context.span_id
            replacement = r.TemporalRuntime(**options, telemetry=next_tracing)
            async with r.build_temporal_worker(
                worker_client, task_queue=queue, runtime=replacement
            ):
                async with r.Runtime.from_temporal(engine) as host:
                    with client_provider.get_tracer("client").start_as_current_span(
                        "approver"
                    ) as unrelated:
                        handle = await host.aattach(ref)
                        await approved(host, review)
                        assert (
                            await handle.wait(wait_timeout=25, terminal_only=True)
                        ).snapshot.state == "succeeded"
                    assert calls == ["private-argument"]
            spans = next_spans.get_finished_spans()
            assert [s.name for s in spans] == ["relf.tool.execute", "relf.model.invoke"]
            assert all(
                s.context.trace_id == submitted.context.trace_id != unrelated.context.trace_id
                for s in spans
            )
            assert all(s.parent.span_id == submitted.context.span_id for s in spans)
            assert all("private-" not in s.to_json() for s in (*spans, before, submitted))
            for run_id in {ref.run_id, review["ref"]["run_id"]}:
                history = await client.get_workflow_handle(run_id).fetch_history()
                headers = history.events[
                    0
                ].workflow_execution_started_event_attributes.header.fields
                # Some SDKs also set the random trace ID flag on a sampled span.
                assert submitted.context.trace_flags.sampled
                expected = (
                    f"00-{submitted.context.trace_id:032x}-{submitted.context.span_id:016x}-"
                    f"{int(submitted.context.trace_flags):02x}"
                )
                assert headers["relf.traceparent"].data == expected.encode("ascii")
                await r.replay_temporal_history(history, namespace=client.namespace)
            assert next_spans.get_finished_spans() == spans
        finally:
            await engine.aclose()
            client_provider.shutdown()
            first_provider.shutdown()
            next_provider.shutdown()

    asyncio.run(asyncio.wait_for(run(), 100))
