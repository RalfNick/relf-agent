import asyncio
import os
import uuid
from dataclasses import replace

import pytest

import relf_agent as r

pytest.importorskip("opentelemetry.sdk.metrics")

from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from .test_invocation_telemetry import FixtureProvider, tools_and_calls
from .test_record_stream import approved, pending_count


class TokenProvider(FixtureProvider):
    identity = {"kind": "test-token-provider", "version": "1"}

    async def complete(self, messages, tools):
        response = await super().complete(messages, tools)
        usage = (
            {"input_tokens": 11, "provider_private": "do-not-export"}
            if response.tool_calls
            else {"input_tokens": 7, "output_tokens": 3}
        )
        return replace(response, usage=usage)


def setup_metrics():
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader])
    return provider, reader, r.OpenTelemetryMetrics(provider.get_meter("test"))


def read_metrics(reader):
    return {
        metric.name: metric
        for resource in reader.get_metrics_data().resource_metrics
        for scope in resource.scope_metrics
        for metric in scope.metrics
    }


def counts(metrics, name, *keys):
    return {
        tuple(point.attributes[key] for key in keys): point.value
        for point in metrics[name].data.data_points
    }


def assert_invocations(metrics, backend):
    totals = {("model", "returned"): 2, ("tool", "returned"): 1}
    assert counts(metrics, "relf.invocation.count", "relf.operation", "relf.outcome") == totals
    duration = metrics["relf.invocation.duration"]
    assert duration.unit == "s"
    assert {
        (point.attributes["relf.operation"], point.attributes["relf.outcome"]): point.count
        for point in duration.data.data_points
    } == totals
    assert all(point.sum >= 0 for point in duration.data.data_points)
    assert counts(metrics, "relf.model.tokens", "relf.token.type") == {
        ("input",): 18,
        ("output",): 3,
    }
    for name, metric in metrics.items():
        for point in metric.data.data_points:
            assert point.attributes["relf.execution.backend"] == backend
            assert set(point.attributes) <= {
                "relf.execution.backend",
                "relf.operation",
                "relf.outcome",
                "relf.token.type",
                "relf.run.state",
            }, name


def test_interruptible_model_stream_records_one_invocation_and_final_usage(tmp_path):
    from .test_local_stream_updates import Provider, make

    class WithUsage(Provider):
        async def stream(self, messages, tools):
            yield r.ModelStreamEvent("text", text="done")
            yield r.ModelStreamEvent(
                "response", response=r.ModelResponse("done", usage={"output_tokens": 3})
            )

    async def run():
        provider, reader, metrics = setup_metrics()
        try:
            with make(
                tmp_path / "stream.sqlite",
                WithUsage(),
                policy=r.StreamUpdatePolicy(),
                interrupt_model_streams=True,
                metrics=metrics,
            ) as engine:
                handle = engine.submit(r.AgentSpec("a", "Answer"), "q", command_id="submit")
                assert (await engine.drive(handle.run_id)).result == "done"
                snapshot = read_metrics(reader)
                assert counts(
                    snapshot, "relf.invocation.count", "relf.operation", "relf.outcome"
                ) == {("model", "returned"): 1}
                assert counts(snapshot, "relf.model.tokens", "relf.token.type") == {("output",): 3}
        finally:
            provider.shutdown()

    asyncio.run(run())


def test_local_metrics_separate_physical_calls_from_waits_after_reopen(tmp_path):
    async def run():
        provider, reader, metrics = setup_metrics()
        tools, calls = tools_and_calls()
        options = dict(providers={"default": TokenProvider()}, tools=tools, metrics=metrics)
        spec = r.AgentSpec("metrics", "private-instructions", ("read",))

        def open_host():
            return r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "runs.sqlite"), **options), owned=True
            )

        try:
            async with open_host() as host:
                agent = host.create_agent(spec)
                handle = await agent.submit("private-input", command_id="private-command")
                paused = await handle.wait(wait_timeout=12)
                assert paused.snapshot.state == "waiting_approval"
                assert paused.wait_reason == "state_reached"
                ref = handle.ref
                (review,) = await pending_count(handle, 1)
                first = read_metrics(reader)
                assert first["relf.invocation.count"].data.data_points[0].value == 1
                assert counts(first, "relf.model.tokens", "relf.token.type") == {("input",): 11}
                timed_out = await handle.wait(wait_timeout=0, terminal_only=True)
                assert timed_out.wait_reason == "observation_timeout"
                observer = asyncio.create_task(handle.wait(terminal_only=True))
                await asyncio.sleep(0)
                observer.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await observer
                assert (await handle.status()).state == "waiting_approval"
            async with open_host() as restored:
                handle = await restored.aattach(ref)
                await approved(restored, review)
                done = await handle.wait(wait_timeout=12, terminal_only=True)
                assert done.snapshot.state == "succeeded"
                assert calls == ["private-argument"]
            captured = read_metrics(reader)
            assert_invocations(captured, "local")
            assert counts(captured, "relf.run.wait.count", "relf.outcome", "relf.run.state") == {
                ("state_reached", "waiting_approval"): 1,
                ("observation_timeout", "waiting_approval"): 1,
                ("cancelled", "unknown"): 1,
                ("state_reached", "succeeded"): 1,
            }
            assert sum(p.count for p in captured["relf.run.wait.duration"].data.data_points) == 4
            assert "private-" not in repr(captured) and "do-not-export" not in repr(captured)
        finally:
            provider.shutdown()

    asyncio.run(asyncio.wait_for(run(), 40))


def test_profile_runtime_can_opt_in_to_metrics(tmp_path):
    async def run():
        provider, reader, metrics = setup_metrics()
        profile = r.RuntimeProfile("observe", "1", {"default": {"adapter": "offline-echo"}})
        try:
            async with await r.Runtime.afrom_profile(
                profile, tmp_path / "runs.sqlite", metrics=metrics
            ) as host:
                result = await host.create_agent(r.AgentSpec("demo", "Answer.")).run(
                    "hello", command_id="one"
                )
                assert result.snapshot.state == "succeeded"
                snapshot = read_metrics(reader)
                assert list(snapshot) and "relf.invocation.count" in snapshot
                assert "relf.run.wait.count" in snapshot
                assert counts(snapshot, "relf.model.tokens", "relf.token.type") == {
                    ("input",): 0,
                    ("output",): 0,
                }
        finally:
            provider.shutdown()

    asyncio.run(asyncio.wait_for(run(), 20))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
def test_temporal_does_not_count_approval_pause_replay_or_history_reads_as_invocations():
    from temporalio.client import Client

    async def run():
        provider, reader, metrics = setup_metrics()
        tools, calls = tools_and_calls()
        options = dict(providers={"default": TokenProvider()}, tools=tools)
        original = r.TemporalRuntime(**options)
        queue = "runtime-metrics-" + uuid.uuid4().hex
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=original.manifest,
            scope=r.Scope("observability", queue),
            activity_timeout=15,
        )
        try:
            initial = r.TemporalRuntime(**options, metrics=metrics)
            assert initial.manifest == original.manifest
            async with r.build_temporal_worker(client, task_queue=queue, runtime=initial):
                async with r.Runtime.from_temporal(engine, metrics=metrics) as host:
                    spec = r.AgentSpec("metrics", "private-instructions", ("read",))
                    handle = await host.create_agent(spec).submit(
                        "private-input", command_id="submit"
                    )
                    assert (await handle.wait(wait_timeout=15)).snapshot.state == "waiting_approval"
                    ref = handle.ref
                    (review,) = await pending_count(handle, 1)
                    assert not calls
                    observation = await handle.wait(wait_timeout=0, terminal_only=True)
                    assert observation.wait_reason == "observation_timeout"
                    observer = asyncio.create_task(handle.wait(terminal_only=True))
                    await asyncio.sleep(0)
                    observer.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await observer
                    assert (await handle.status()).state == "waiting_approval"
                    assert counts(
                        read_metrics(reader),
                        "relf.invocation.count",
                        "relf.operation",
                        "relf.outcome",
                    ) == {("model", "returned"): 1}
            restored = r.TemporalRuntime(**options, metrics=metrics)
            async with r.build_temporal_worker(client, task_queue=queue, runtime=restored):
                async with r.Runtime.from_temporal(engine, metrics=metrics) as host:
                    handle = await host.aattach(ref)
                    await approved(host, review)
                    assert (
                        await handle.wait(wait_timeout=20, terminal_only=True)
                    ).snapshot.state == "succeeded"
                    assert calls == ["private-argument"]
                    await handle.status()
                    await handle.events()
            await r.replay_temporal_history(
                await client.get_workflow_handle(ref.run_id).fetch_history(),
                namespace=client.namespace,
            )
            captured = read_metrics(reader)
            assert_invocations(captured, "temporal")
            assert counts(captured, "relf.run.wait.count", "relf.outcome", "relf.run.state") == {
                ("state_reached", "waiting_approval"): 1,
                ("observation_timeout", "waiting_approval"): 1,
                ("cancelled", "unknown"): 1,
                ("state_reached", "succeeded"): 1,
            }
        finally:
            await engine.aclose()
            provider.shutdown()

    asyncio.run(asyncio.wait_for(run(), 100))


def test_metrics_distinguish_adapter_errors_and_cancellation():
    from relf_agent.telemetry import invocation_span

    provider, reader, metrics = setup_metrics()
    try:
        error = ValueError("private-remote-failure")
        with (
            pytest.raises(ValueError) as failed,
            invocation_span(None, "local", "tool", metrics=metrics),
        ):
            raise error
        assert failed.value is error
        with (
            pytest.raises(asyncio.CancelledError),
            invocation_span(None, "local", "reconcile", metrics=metrics),
        ):
            raise asyncio.CancelledError
        captured = read_metrics(reader)
        assert counts(captured, "relf.invocation.count", "relf.operation", "relf.outcome") == {
            ("tool", "error"): 1,
            ("reconcile", "cancelled"): 1,
        }
        assert "private-remote-failure" not in repr(captured)
    finally:
        provider.shutdown()
