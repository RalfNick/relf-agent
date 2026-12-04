import asyncio
from dataclasses import replace

import pytest

import relf_agent as r
from relf_agent.errors import DefinitionMismatch, ValidationError

from .temporal_agent_fixture import engine as legacy_temporal_engine


def test_local_progress_reads_original_release_without_building_diagnostics(tmp_path, monkeypatch):
    async def scenario():
        graph = r.GraphWorkflowSpec("copy", [r.GraphNode("copy", transform="identity")])
        raw = r.LocalEngine(
            r.SQLiteStore(tmp_path / "run.sqlite"), providers={}, tools=r.ToolRegistry()
        )
        async with r.Runtime(raw, owned=True) as host:
            handle = await host.submit(graph, "example", budget=4, command_id="go")
            await handle.wait(terminal_only=True, wait_timeout=3)
            expected = await handle.workflow_progress()

            def refuse(*args):
                raise AssertionError("progress used full diagnostics")

            with monkeypatch.context() as patch:
                patch.setattr(raw, "diagnostics", refuse)
                assert await handle.workflow_progress() == expected
                forged = replace(handle.ref, release_digest="0" * 64)
                with pytest.raises(DefinitionMismatch, match="release"):
                    await r.AgentRun(host, forged).workflow_progress()

    asyncio.run(scenario())


def test_legacy_temporal_status_falls_back_and_checks_original_release(monkeypatch):
    async def scenario():
        raw = legacy_temporal_engine(monkeypatch)
        async with r.Runtime.from_temporal(raw) as host:
            handle = await host.submit(r.AgentSpec("a", "Answer"), "sample", command_id="go")
            queries = []
            query = raw._view

            async def track(run_id, kind, **options):
                queries.append(kind)
                return await query(run_id, kind, **options)

            monkeypatch.setattr(raw, "_view", track)
            assert await handle.workflow_progress() is None
            assert queries == ["status", "diagnostics"]
            queries.clear()
            assert await raw.workflow_progress(handle.ref.run_id) is None
            assert queries == ["status", "diagnostics"]
            forged = replace(handle.ref, release_digest="0" * 64)
            with pytest.raises(DefinitionMismatch, match="release"):
                await r.AgentRun(host, forged).workflow_progress()

            async def malformed(*args, **kwargs):
                return {"workflow_progress": None}

            monkeypatch.setattr(raw, "_view", malformed)
            with pytest.raises(ValidationError):
                await handle.workflow_progress()

    asyncio.run(scenario())
