"""Preserve synthetic service-test evidence before the Worker is stopped."""

import asyncio
import json
from dataclasses import asdict
from datetime import timedelta


async def preserve_failure(
    client, engine, directory, run_id, *, child_id=None, activity_errors=None
):
    directory.mkdir(exist_ok=True)
    pending = [run_id] if not child_id else [child_id, run_id]
    seen = set()

    async def collect():
        for identifier in pending:
            if not identifier or identifier in seen:
                continue
            seen.add(identifier)
            evidence = {"workflow_id": identifier, "namespace": client.namespace}
            if activity_errors:
                evidence["activity_exceptions"] = activity_errors.get(identifier, [])
            try:
                history = await client.get_workflow_handle(identifier).fetch_history(
                    rpc_timeout=timedelta(seconds=2)
                )
                (directory / f"{identifier}.history.json").write_text(
                    history.to_json(), encoding="utf-8"
                )
            except Exception as exc:
                evidence["history_error"] = repr(exc)
            try:
                diagnostics = await asyncio.wait_for(engine.diagnostics(identifier), timeout=2)
                evidence["snapshot"] = asdict(diagnostics.snapshot)
                evidence["budget"] = diagnostics.budget
                workflow = diagnostics.workflow or {}
                evidence["workflow"] = workflow
                pending.extend(child["run_id"] for child in workflow.get("children", []))
                print(
                    f"Temporal failure evidence {identifier}: "
                    f"{diagnostics.snapshot.state} {diagnostics.snapshot.error!r}",
                    flush=True,
                )
            except Exception as exc:
                evidence["diagnostics_error"] = repr(exc)
            (directory / f"{identifier}.diagnostics.json").write_text(
                json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8"
            )

    try:
        async with asyncio.timeout(10):
            await collect()
    except (OSError, TimeoutError) as exc:
        print(f"Temporal failure evidence capture stopped for {run_id}: {exc!r}", flush=True)
