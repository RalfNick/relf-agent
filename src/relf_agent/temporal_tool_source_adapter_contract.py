"""ToolSource conformance against actual Temporal History and replacement Workers."""

import asyncio
import json
from uuid import uuid4

from .errors import ValidationError
from .temporal import TemporalEngine, build_temporal_worker, replay_temporal_history
from .temporal_activities import TemporalRuntime
from .tool_source_adapter_contract import _MissingProbe, _require, _tool_action, _ToolSourceProbe
from .types import AgentSpec, ModelResponse, Scope, ToolCall


class _ProbeProvider:
    identity = {"kind": "tool-source-probe-provider", "version": "1"}

    def __init__(self, tool_name):
        self.tool_name = tool_name

    async def complete(self, messages, tools):
        message = messages[-1]
        value = json.loads(message["content"])
        if message["role"] == "tool":
            return ModelResponse(output={"result": value})
        _require(message["role"] == "user")
        return ModelResponse(tool_calls=(ToolCall(self.tool_name, value, "fixture-call"),))


class _TemporalProbe(_ToolSourceProbe):
    def __init__(self, session, observations):
        super().__init__(session.tool, observations)
        self.client = session.client
        self.journal = session.journal
        self.queue = f"relf-tool-source-probe-{uuid4().hex}"
        self.scope = Scope("relf-tool-source-probe", self.queue)
        self.spec = AgentSpec(
            "tool-source-probe", "Exercise one registered tool.", (self.session.tool_name,)
        )
        self.engine = self.worker = self.worker_task = None

    async def _start(self):
        from temporalio.client import Client

        _require(isinstance(self.client, Client) and self.journal is not None)
        runtime = TemporalRuntime(
            providers={"default": _ProbeProvider(self.session.tool_name)},
            tools=self.registry,
            journal=self.journal,
        )
        starts = self.observations.get("worker_starts", 0)
        if self.engine is None:
            self.engine = TemporalEngine(
                self.client,
                task_queue=self.queue,
                scope=self.scope,
                release=runtime.manifest,
            )
        self.worker = build_temporal_worker(
            self.client,
            task_queue=self.queue,
            runtime=runtime,
            identity=f"{self.queue}:{starts + 1}",
        )
        self.worker_task = asyncio.create_task(self.worker.run())
        self.observations.update(worker_starts=starts + 1, runtime_closed=False)

    async def _stop_worker(self):
        if self.worker is not None:
            await self.worker.shutdown()
            await asyncio.wait((self.worker_task,))
            task = self.worker_task
            self.worker = self.worker_task = None
            task.result()

    async def _replace_worker(self):
        await self._stop_worker()
        await self._start()

    async def close(self):
        await self._stop_worker()
        if self.engine is not None:
            await self.engine.aclose()
            self.engine = None
            self.observations["runtime_closed"] = True

    async def _status(self, handle, state):
        while True:
            if self.worker_task.done():
                self.worker_task.result()
                raise ValidationError("Temporal ToolSource Worker stopped before observing the Run")
            result = await self.engine.status(handle.run_id)
            if result.state == state:
                return result
            _require(result.state in {"queued", "running"})
            await asyncio.sleep(0.05)

    async def _submit(self, command_id):
        handle = await self.engine.submit(
            self.spec, self.session.arguments, command_id=command_id, budget=self.policy.cost + 2
        )
        self.authority = "temporal"
        self.evidence_kind = "real-service"
        return handle

    async def _pause(self, command_id):
        handle = await self._submit(command_id)
        snapshot = await self._status(handle, "waiting_approval")
        (target,) = snapshot.pending
        budget = (await self.engine.diagnostics(handle.run_id)).budget
        _require(budget["spent"] == 1 and budget["reserved"] == budget["unknown"] == 0)
        return handle, target

    async def _approve(self, handle, target, command_id, *, approved=True):
        return await self.engine.approve(
            handle.run_id,
            target["action_id"],
            target["digest"],
            command_id=command_id,
            approved=approved,
        )

    async def _confirm(self, handle):
        snapshot = await self.engine.drive(handle.run_id)
        _require(snapshot.state == "succeeded")
        self.assert_result(snapshot.result["result"])
        budget = (await self.engine.diagnostics(handle.run_id)).budget
        _require(
            budget["spent"] == self.policy.cost + 2 and budget["reserved"] == budget["unknown"] == 0
        )
        action = _tool_action(snapshot)
        _require(action["status"] == "completed" and len(action["attempts"]) == 1)
        return action

    async def _replay(self, handle):
        original = self.client.get_workflow_handle(handle.run_id)
        # Terminal RELF state remains queryable in a live Temporal Workflow.
        await replay_temporal_history(
            await original.fetch_history(), namespace=self.client.namespace
        )
        self.observations["history_replays"] = self.observations.get("history_replays", 0) + 1

    async def _approval(self):
        denied, denial_target = await self._pause("denied")
        receipt = await self._approve(denied, denial_target, "deny", approved=False)
        _require(receipt.apply_state == "applied")
        _require((await self.engine.drive(denied.run_id)).state == "failed")
        await self.observe()
        await self._replay(denied)

        handle, target = await self._pause("original")
        await self._replace_worker()
        _require(await self._submit("original") == handle)
        _require((await self.engine.status(handle.run_id)).pending == (target,))
        receipt = await self._approve(handle, target, "approve")
        _require(receipt.apply_state == "applied")
        _require(await self._approve(handle, target, "approve") == receipt)
        confirmed = await self._confirm(handle)
        await self._replay(handle)
        await self.observe(
            calls=1,
            effects=int(self.policy.effect != "read_only"),
            effect_key=confirmed["effect_key"],
        )

    async def _recover(self):
        handle, target = await self._pause("original")
        receipt = await self._approve(handle, target, "approve")
        _require(receipt.apply_state == "applied")
        pending = await self._status(handle, "waiting_reconciliation")
        original = _tool_action(pending)
        _require(original["status"] == "outcome_unknown")
        budget = (await self.engine.diagnostics(handle.run_id)).budget
        _require(
            budget["unknown"] == self.policy.cost
            and budget["reserved"] == 0
            and budget["spent"] == 1
        )
        await self.observe(calls=1, effects=1, effect_key=original["effect_key"])

        await self._replace_worker()
        _require(await self._submit("original") == handle)
        _require((await self.engine.status(handle.run_id)).state == "waiting_reconciliation")
        confirmation = await self.engine.reconcile(
            handle.run_id, original["id"], command_id="original-effect-query", query=True
        )
        _require(confirmation.outcome["evidence_pending"])
        adopted = await self._confirm(handle)
        _require(
            adopted["id"] == original["id"] and adopted["effect_key"] == original["effect_key"]
        )
        events = await self.engine.events(handle.run_id)
        _require(any(event.kind == "effect_reconciled" for event in events))
        _require(any(event.kind == "effect_journal_acknowledged" for event in events))
        await self._replay(handle)
        await self.observe(calls=1, effects=1, reconciles=1, effect_key=original["effect_key"])

    async def run(self, case_id):
        if case_id == "T06" and (
            self.policy.effect != "queryable_write" or self.policy.effect_key_argument is None
        ):
            raise _MissingProbe()
        await self._start()
        if case_id == "T05":
            await self._approval()
        else:
            await self._recover()
