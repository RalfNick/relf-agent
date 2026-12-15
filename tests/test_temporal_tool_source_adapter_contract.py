"""Installed conformance checks against an explicitly supplied Temporal service."""

import asyncio
import json
import os
from dataclasses import replace

import pytest

from relf_agent import AdapterContractSuite, offline_tool_source_fixture
from relf_agent.adapter_contract_cli import main

requires_services = pytest.mark.skipif(
    not (os.getenv("RALF_TEST_TEMPORAL_ADDRESS") and os.getenv("RALF_TEST_POSTGRES_DSN")),
    reason="requires explicit Temporal and PostgreSQL services",
)


def test_temporal_profile_never_selects_an_implicit_fixture(capsys):
    args = ["--role", "tool-source", "--profile", "temporal-receipts"]
    assert main(args) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "not_run"
    assert [case["case_id"] for case in report["cases"]] == ["T05", "T06"]
    assert report["execution_authority"] == "none"
    assert main([*args, "--offline"]) == 2
    assert json.loads(capsys.readouterr().out)["status"] == "invalid"


def test_temporal_profile_closes_an_incompatible_offline_fixture(tmp_path):
    closed = []

    class Fixture:
        async def prepare(self, case_id, workspace):
            session = await offline_tool_source_fixture().prepare("T01", workspace)

            async def close():
                await session.aclose()
                closed.append(case_id)

            return replace(session, aclose=close)

    suite = AdapterContractSuite(role="tool-source", profile="temporal-receipts")
    report = asyncio.run(suite.run(Fixture(), evidence_dir=tmp_path / "evidence"))
    assert [case.code for case in report.cases] == ["invalid_fixture_session"] * 2
    assert closed == ["T05", "T06"]


@requires_services
def test_temporal_source_checks_original_receipts_and_history(tmp_path, monkeypatch):
    from temporalio.client import Client

    from relf_agent import PostgresEffectJournal, TemporalToolSourceContractSession
    from relf_agent import temporal_tool_source_adapter_contract as runtime

    replay = runtime.replay_temporal_history
    histories = []

    async def capture(history, *, namespace):
        (tmp_path / f"history-{len(histories) + 1}.json").write_text(
            history.to_json(), encoding="utf-8"
        )
        histories.append(history.workflow_id)
        await replay(history, namespace=namespace)

    monkeypatch.setattr(runtime, "replay_temporal_history", capture)

    async def run():
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        journal = await PostgresEffectJournal.connect(os.environ["RALF_TEST_POSTGRES_DSN"])
        try:
            await journal.initialize()

            class Fixture:
                async def prepare(self, case_id, workspace):
                    base_case = {"T05": "T01", "T06": "T04"}[case_id]
                    session = await offline_tool_source_fixture().prepare(base_case, workspace)
                    return TemporalToolSourceContractSession(session, client, journal)

            suite = AdapterContractSuite(role="tool-source", profile="temporal-receipts")
            try:
                return await suite.run(Fixture(), evidence_dir=tmp_path / "evidence")
            finally:
                await suite.aclose()
        finally:
            await journal.aclose()

    report = asyncio.run(run())
    assert report.status == "passed", report.to_dict()
    assert report.to_dict()["execution_authority"] == "temporal"
    assert report.to_dict()["evidence_kind"] == "real-service"
    approval, recovery = report.cases
    assert approval.observations["tool_calls"] == 1
    assert approval.observations["history_replays"] == 2
    assert recovery.observations["history_replays"] == 1
    assert recovery.observations["tool_calls"] == 1
    assert recovery.observations["effect_count"] == 1
    assert recovery.observations["reconcile_calls"] == 1
    assert all(case.observations["worker_starts"] == 2 for case in report.cases)
    assert all(case.observations["runtime_closed"] for case in report.cases)
    assert len(set(histories)) == 3


@requires_services
def test_temporal_source_cancellation_stops_worker_before_fixture_close(tmp_path, monkeypatch):
    from temporalio.client import Client

    from relf_agent import PostgresEffectJournal, TemporalToolSourceContractSession
    from relf_agent import temporal_tool_source_adapter_contract as runtime

    build = runtime.build_temporal_worker
    workers, closed = [], []

    def capture(*args, **kwargs):
        worker = build(*args, **kwargs)
        workers.append(worker)
        return worker

    monkeypatch.setattr(runtime, "build_temporal_worker", capture)

    async def run():
        client = await Client.connect(os.environ["RALF_TEST_TEMPORAL_ADDRESS"])
        journal = await PostgresEffectJournal.connect(os.environ["RALF_TEST_POSTGRES_DSN"])
        try:
            await journal.initialize()
            entered = asyncio.Event()

            class Fixture:
                async def prepare(self, case_id, workspace):
                    assert case_id == "T05"
                    session = await offline_tool_source_fixture().prepare("T01", workspace)

                    async def audit():
                        if workers:
                            entered.set()
                            await asyncio.Future()
                        return await session.audit()

                    async def close():
                        assert len(workers) == 1 and workers[0].is_shutdown
                        await session.aclose()
                        closed.append(case_id)

                    return TemporalToolSourceContractSession(
                        replace(session, audit=audit, aclose=close), client, journal
                    )

            suite = AdapterContractSuite(role="tool-source", profile="temporal-receipts")
            task = asyncio.create_task(suite.run(Fixture(), evidence_dir=tmp_path / "evidence"))
            try:
                async with asyncio.timeout(30):
                    await entered.wait()
            finally:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                await suite.aclose()
            assert not suite.pending_cleanup
        finally:
            await journal.aclose()

    asyncio.run(run())
    assert closed == ["T05"]
