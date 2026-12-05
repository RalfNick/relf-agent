"""Report original failed Run and child History for public test fixtures."""

import asyncio
import json
import traceback

import pytest


@pytest.fixture(autouse=True)
def show_failed_run(monkeypatch):
    from relf_agent.temporal import TemporalEngine

    drive = TemporalEngine.drive

    async def inspect_failure(engine, run_id, **options):
        result = await drive(engine, run_id, **options)
        if result.state == "failed":
            print("Original failed Run", result.run_id, result.error, flush=True)
            try:
                async with asyncio.timeout(8):
                    diagnostic = await engine.diagnostics(run_id)
                    runs = [run_id]
                    for child in (diagnostic.workflow or {}).get("children", []):
                        runs.append(child["run_id"])
                    for identifier in runs:
                        view = await engine.diagnostics(identifier)
                        print("Run result", identifier, view.snapshot.error, flush=True)
                        history = await engine.client.get_workflow_handle(identifier).fetch_history()
                        for item in json.loads(history.to_json())["events"]:
                            kind = item["eventType"]
                            if kind.endswith(("Failed", "TimedOut")):
                                print("History failure", identifier, json.dumps(item), flush=True)
            except Exception:
                traceback.print_exc()
        return result

    monkeypatch.setattr(TemporalEngine, "drive", inspect_failure)


def pytest_runtest_logreport(report):
    if report.failed:
        print(report.longreprtext, flush=True)
