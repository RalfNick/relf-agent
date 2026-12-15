import asyncio
import os
import uuid

import pytest

import relf_agent as r

from .test_invocation_telemetry import FixtureProvider, tools_and_calls
from .test_record_stream import approved, pending_count
from .test_runtime_metrics import counts, read_metrics, setup_metrics


def test_local_run_timing_and_capacity_survive_approval_reopen(tmp_path):
    async def run():
        provider, reader, metrics = setup_metrics()
        tools, calls = tools_and_calls()
        policy = r.DeploymentAdmissionPolicy(
            "orders", max_active_root_runs=2, max_active_root_runs_per_scope=1
        )
        options = dict(
            providers={"default": FixtureProvider()},
            tools=tools,
            admission_policy=policy,
            metrics=metrics,
        )

        def opened():
            return r.Runtime(
                r.LocalEngine(r.SQLiteStore(tmp_path / "runs.sqlite"), **options), owned=True
            )

        try:
            async with opened() as first:
                quota = await first.root_capacity()
                assert quota.held_root_runs == 0 and quota.configured_limit == 1
                agent = first.create_agent(r.AgentSpec("test", "private-rule", ("read",)))
                handle = await agent.submit("private-request", command_id="first")
                (review,) = await pending_count(handle, 1, state="waiting_approval")
                parked = await handle.timing()
                ref = handle.ref
                assert parked.state == "waiting_approval"
                assert parked.accepted_at_ns > 0
                assert parked.terminal_at_ns is None and parked.elapsed_seconds is None
                assert (await first.root_capacity()).held_root_runs == 1
                assert await first.sample_run_metrics([ref, ref]) == (parked,)
                assert (
                    counts(read_metrics(reader), "relf.run.cohort.count", "relf.run.state")[
                        ("waiting_approval",)
                    ]
                    == 1
                )
                await asyncio.sleep(0.02)
            async with opened() as next_host:
                handle = await next_host.aattach(ref)
                assert await handle.timing() == parked
                assert (await next_host.root_capacity()).held_root_runs == 1
                await approved(next_host, review)
                assert (
                    await handle.wait(wait_timeout=12, terminal_only=True)
                ).snapshot.state == "succeeded"
                assert calls == ["private-argument"]
                timing = await handle.timing()
                assert (
                    timing.state == "succeeded" and timing.accepted_at_ns == parked.accepted_at_ns
                )
                assert timing.elapsed_seconds >= 0.02
                assert (await next_host.root_capacity()).held_root_runs == 0
                assert await next_host.sample_run_metrics([ref]) == (timing,)
                assert await next_host.sample_run_metrics([ref, ref]) == (timing,)
                data = read_metrics(reader)
                cohort = counts(data, "relf.run.cohort.count", "relf.run.state")
                assert cohort[("succeeded",)] == 1 and cohort[("waiting_approval",)] == 0
                assert (
                    counts(data, "relf.run.cohort.completed_duration.max", "relf.run.state")[
                        ("succeeded",)
                    ]
                    == timing.elapsed_seconds
                )
                assert counts(data, "relf.run.root_capacity.held") == {(): 0}
                await next_host.sample_run_metrics([])
                assert (
                    counts(read_metrics(reader), "relf.run.cohort.count", "relf.run.state")[
                        ("succeeded",)
                    ]
                    == 0
                )
                assert "private-" not in repr(data) and ref.run_id not in repr(data)
        finally:
            provider.shutdown()

    asyncio.run(asyncio.wait_for(run(), 40))


@pytest.mark.skipif(not os.getenv("RALF_TEST_TEMPORAL_ADDRESS"), reason="requires actual Temporal")
@pytest.mark.parametrize("team", [False, True], ids=["native", "team"])
def test_temporal_timing_is_original_business_completion_after_replay(team):
    from temporalio.client import Client

    async def run():
        tools, calls = tools_and_calls()
        options = dict(providers={"default": FixtureProvider()}, tools=tools)
        first = r.TemporalRuntime(**options)
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        queue = "run-lifecycle-" + uuid.uuid4().hex
        engine = r.TemporalEngine(
            client,
            task_queue=queue,
            release=first.orchestration_release,
            scope=r.Scope("run-lifecycle", queue),
            activity_timeout=15,
        )
        spec = r.AgentSpec("test", "private-rule", ("read",))
        definition = r.TeamSpec("team", {"agent": spec}) if team else spec
        try:
            async with r.build_temporal_worker(client, task_queue=queue, runtime=first):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.create_agent(definition).submit(
                        "private-request", command_id="first"
                    )
                    (review,) = await pending_count(handle, 1)
                    ref = handle.ref
                    start = await handle.timing()
                    assert start.accepted_at_ns > 0 and start.terminal_at_ns is None
                    assert await host.root_capacity() is None
            async with r.build_temporal_worker(
                client, task_queue=queue, runtime=r.TemporalRuntime(**options)
            ):
                async with r.Runtime.from_temporal(engine) as host:
                    handle = await host.aattach(ref)
                    assert await handle.timing() == start
                    await approved(host, review)
                    assert (
                        await handle.wait(wait_timeout=22, terminal_only=True)
                    ).snapshot.state == "succeeded"
                    assert calls == ["private-argument"]
                    complete = await handle.timing()
                    assert (
                        complete.state == "succeeded"
                        and complete.accepted_at_ns == start.accepted_at_ns
                    )
                    assert complete.elapsed_seconds > 0
                    for run_id in {ref.run_id, review["ref"]["run_id"]}:
                        history = await client.get_workflow_handle(run_id).fetch_history()
                        await r.replay_temporal_history(history, namespace=client.namespace)
                    assert await handle.timing() == complete
            async with r.build_temporal_worker(
                client, task_queue=queue, runtime=r.TemporalRuntime(**options)
            ):
                async with r.Runtime.from_temporal(engine) as host:
                    assert await (await host.aattach(ref)).timing() == complete
        finally:
            await engine.aclose()

    asyncio.run(asyncio.wait_for(run(), 90))


def test_legacy_local_run_timing_remains_unknown_after_drive(tmp_path):
    from relf_agent.runtime_builder import EchoProvider
    from relf_agent.types import canonical

    async def run():
        with r.LocalEngine(
            r.SQLiteStore(tmp_path / "legacy.sqlite"),
            providers={"default": EchoProvider("test")},
            tools=r.ToolRegistry(),
        ) as engine:
            accepted = engine.submit(r.AgentSpec("legacy", "Answer."), "request", command_id="one")
            # A record written before the timing schema was introduced.
            with engine.store.transaction():
                record = engine.store.run(accepted.run_id)
                record.pop("run_timing_v1")
                engine.store.conn.execute(
                    "UPDATE runs SET data=? WHERE id=?", (canonical(record), accepted.run_id)
                )
            assert engine.timing(accepted.run_id) == r.RunTiming(accepted.run_id, "queued")
            assert engine.root_capacity() is None
            assert (await engine.drive(accepted.run_id)).state == "succeeded"
            assert engine.timing(accepted.run_id) == r.RunTiming(accepted.run_id, "succeeded")

    asyncio.run(asyncio.wait_for(run(), 20))
