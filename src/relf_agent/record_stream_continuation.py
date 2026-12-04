"""Persist cursor handoff between Runs owned by the original execution authority."""

import asyncio
import json
from dataclasses import asdict, dataclass

from .agent import Agent
from .agent_harness import AgentHarness
from .agent_run import RunRef
from .agent_runtime import _validate_wait_options
from .errors import DefinitionMismatch, IdempotencyConflict, ValidationError
from .handoff import call_inbox, validate_inbox
from .messaging import MessageEnvelope, _integer, _text
from .orchestration_types import DynamicWorkflowSpec
from .partitioned_record_stream import PARTITIONED_NAME
from .record_stream import POLICY_NAME, _cursor, _stream_input
from .record_stream_leases import _stream_admission
from .run_supervisor import PAUSED, TERMINAL, settled_run
from .types import RunSnapshot, canonical, credits, digest

_MAX_INDEX = 2**31 - 1
_TOPIC = "record-stream-continuation"


@dataclass(frozen=True)
class RecordStreamBatch:
    index: int
    ref: RunRef
    snapshot: RunSnapshot
    next_index: int | None
    checkpointed: bool = False


@dataclass(frozen=True)
class RecordStreamPosition:
    index: int
    ref: RunRef | None
    closed: bool


class RecordStreamContinuation:
    """Borrow an Agent and durable Inbox to submit a stable sequence of root Runs."""

    def __init__(self, agent, inbox, *, series_id, input=None, budget=32):
        if not isinstance(agent, Agent) or not isinstance(agent.harness, AgentHarness):
            raise ValidationError("Continuation requires a fixed record stream Agent")
        definition = agent.harness.definition
        if (
            not isinstance(definition, DynamicWorkflowSpec)
            or definition.planner not in (POLICY_NAME, PARTITIONED_NAME)
            or definition.planner != definition.verifier
            or definition.plan_mode != "dag"
        ):
            raise ValidationError("Continuation requires a record stream definition")
        validate_inbox(inbox)
        _text(series_id, "Record stream series ID")
        credits(budget)
        self._agent, self._inbox = agent, inbox
        self._host, self._budget = agent.runtime, budget
        self._scope, self._locator = self._host.scope, self._host.authority_locator
        self._definition = agent.harness.identity
        self._release = self._host._record_stream_release(definition)
        self._members = (
            tuple(definition.member_order) if definition.planner == PARTITIONED_NAME else ()
        )
        self._input = json.loads(canonical({} if input is None else input))
        self._inputs(self._input)
        self._series = digest([asdict(self._scope), series_id])
        self._commitment = digest(
            {
                "authority": self._locator,
                "definition": self._definition,
                "release": self._release,
                "input": self._input,
                "budget": budget,
            }
        )

    def _check_binding(self):
        if (
            self._agent.runtime is not self._host
            or self._host.scope != self._scope
            or self._host.authority_locator != self._locator
            or not isinstance(self._agent.harness, AgentHarness)
            or self._agent.harness.identity != self._definition
        ):
            raise DefinitionMismatch("Record stream continuation binding changed")

    async def _require_admission(self):
        admission = _stream_admission.get()
        if admission is not None and admission[0] is self:
            await admission[1].require()
            self._check_binding()

    async def _write_inbox(self, method, *args):
        await self._require_admission()
        return await call_inbox(self._inbox, method, self._scope, *args)

    def _inputs(self, value):
        if self._members:
            if not isinstance(value, dict) or set(value) - {"partitions"}:
                raise ValidationError("Continuation input requires a partition mapping")
            inputs = value.get("partitions", {name: {} for name in self._members})
            if not isinstance(inputs, dict) or not inputs or set(inputs) - set(self._members):
                raise ValidationError("Continuation requires registered partitions")
        else:
            inputs = {"stream": value}
        return {member: _stream_input(task) for member, task in inputs.items()}

    def _next_input(self, current, result):
        entries = self._inputs(current)
        if not isinstance(result, dict):
            raise ValidationError("Record stream did not return a cursor checkpoint")
        checkpoints = result.get("partitions") if self._members else {"stream": result}
        if not isinstance(checkpoints, dict) or checkpoints.keys() != entries.keys():
            raise ValidationError("Record stream checkpoint differs from its selected partitions")
        remaining = {}
        for member, checkpoint in checkpoints.items():
            if not isinstance(checkpoint, dict) or type(checkpoint.get("closed")) is not bool:
                raise ValidationError("Invalid record stream checkpoint")
            cursor = _cursor(checkpoint.get("next_cursor"))
            if checkpoint["closed"] != (cursor is None):
                raise ValidationError("Record stream closure differs from its cursor")
            if cursor is not None:
                remaining[member] = {"cursor": cursor, "parameters": entries[member][1]}
        if not remaining:
            return None
        return {"partitions": remaining} if self._members else remaining["stream"]

    def _batch_id(self, index):
        return "record-stream-batch:" + digest([self._series, index])

    def _checkpoint_id(self, index):
        return "record-stream-checkpoint:" + digest([self._series, index])

    def _receipt(self, value):
        if not isinstance(value, dict) or set(value) != {"series", "ref", "input"}:
            raise ValidationError("Continuation requires its original batch receipt")
        if value["series"] != self._commitment:
            raise IdempotencyConflict(
                "Record stream series binding differs from its first submission"
            )
        ref = RunRef.from_dict(value["ref"])
        if (
            (ref.workspace, ref.principal) != (self._scope.workspace, self._scope.principal)
            or ref.authority_locator != self._locator
            or ref.release_digest != self._release
        ):
            raise DefinitionMismatch("Batch receipt differs from the original Scope or Release")
        return ref

    async def _reserve_cursors(self, index, current):
        expected = {"batch": index}
        for member, (cursor, _) in self._inputs(current).items():
            token = "record-stream-cursor:" + digest([self._series, member, cursor])
            intent = MessageEnvelope(token, _TOPIC, {"series": self._commitment, "index": index})
            existing = await self._write_inbox("accept", intent)
            if existing is None:
                await self._write_inbox("complete", intent, expected)
            elif existing != expected:
                raise IdempotencyConflict("Record stream cursor is already owned by another batch")

    async def _wait(self, run, wait_seconds):
        loop = asyncio.get_running_loop()
        deadline = None if wait_seconds is None else loop.time() + wait_seconds
        while True:
            remaining = None if deadline is None else max(0, deadline - loop.time())
            observed = await run.wait(wait_timeout=remaining)
            if observed.snapshot.state not in PAUSED | {"outcome_unknown"} or remaining == 0:
                return observed.snapshot
            observation_limit = asyncio.timeout_at(deadline)
            try:
                async with observation_limit:
                    if await run.pending():
                        return observed.snapshot
            except TimeoutError:
                if not observation_limit.expired():
                    raise
                return observed.snapshot
            # A just-applied control can remove the pending record before the
            # parent observes its new child state. Keep the original deadline.
            await asyncio.sleep(
                0.01 if deadline is None else min(0.01, max(0, deadline - loop.time()))
            )

    async def _checkpoint(self, index, ref, current, *, details=None):
        identity = self._checkpoint_id(index)
        stored = await call_inbox(self._inbox, "result", self._scope, identity)
        if stored is not None:
            if self._receipt(stored) != ref:
                raise DefinitionMismatch("Continuation checkpoint belongs to another Run")
            if stored["input"] is not None:
                self._inputs(stored["input"])
            return stored["input"]

        if details is None:
            run = await self._host.aattach(ref)
            details = await run.diagnostics()
        if (
            details.snapshot.state != "succeeded"
            or details.snapshot.pending
            or not settled_run(details)
        ):
            raise ValidationError("Continuation requires a settled successful preceding batch")
        next_input = self._next_input(current, details.snapshot.result)
        intent = MessageEnvelope(
            identity, _TOPIC, {"series": self._commitment, "ref": ref.to_dict()}
        )
        result = {"series": self._commitment, "ref": ref.to_dict(), "input": next_input}
        self._check_binding()
        prior = await self._write_inbox("accept", intent)
        if prior is None:
            await self._write_inbox("complete", intent, result)
        elif prior != result:
            raise IdempotencyConflict("Continuation checkpoint differs from its settled result")
        return next_input

    async def advance(self, index, *, wait_timeout=0):
        """Submit or reconnect one batch using its predecessor's settled cursor."""
        _integer(index, "Stream batch index", 0, _MAX_INDEX)
        _validate_wait_options(wait_timeout, False)
        self._check_binding()
        current = self._input
        if index:
            previous = await call_inbox(
                self._inbox, "result", self._scope, self._batch_id(index - 1)
            )
            ref = self._receipt(previous)
            current = await self._checkpoint(index - 1, ref, previous["input"])
            if current is None:
                raise ValidationError("The preceding record stream batch closed its last partition")

        intent = MessageEnvelope(
            self._batch_id(index), _TOPIC, {"series": self._commitment, "input": current}
        )
        receipt = await self._write_inbox("accept", intent)
        self._check_binding()
        if receipt is None:
            await self._reserve_cursors(index, current)
            self._check_binding()
            await self._require_admission()
            run = await self._agent.submit(
                current,
                command_id=intent.message_id,
                budget=self._budget,
                _expected_release_digest=self._release,
            )
            self._check_binding()
            receipt = {"series": self._commitment, "ref": run.ref.to_dict(), "input": current}
            ref = self._receipt(receipt)
            await self._write_inbox("complete", intent, receipt)
        else:
            ref = self._receipt(receipt)
            run = await self._host.aattach(ref)
            if (await run.status()).state not in TERMINAL:
                await self._require_admission()
                run = await run.resume()

        if receipt["input"] != current:
            raise IdempotencyConflict("Batch receipt differs from the original submitted input")
        return await self._observe_batch(index, run, current, wait_timeout)

    async def _observe_batch(self, index, run, current, wait_seconds):
        snapshot = await self._wait(run, wait_seconds)
        successor = None
        checkpointed = False
        if snapshot.state == "succeeded":
            details = await run.diagnostics()
            snapshot = details.snapshot
            if snapshot.state == "succeeded" and not snapshot.pending and settled_run(details):
                next_input = await self._checkpoint(index, run.ref, current, details=details)
                checkpointed = True
                if next_input is not None and index < _MAX_INDEX:
                    successor = index + 1
        return RecordStreamBatch(index, run.ref, snapshot, successor, checkpointed)

    async def observe(self, index, *, wait_timeout=0):
        """Observe an accepted batch and save its settled cursor without driving its Run."""
        _integer(index, "Stream batch index", 0, _MAX_INDEX)
        _validate_wait_options(wait_timeout, False)
        self._check_binding()
        receipt = await call_inbox(self._inbox, "result", self._scope, self._batch_id(index))
        ref = self._receipt(receipt)
        self._inputs(receipt["input"])
        run = await self._host.aattach(ref)
        return await self._observe_batch(index, run, receipt["input"], wait_timeout)

    async def position(self):
        """Find the active batch from contiguous immutable checkpoints in logarithmic reads."""
        self._check_binding()

        async def checkpoint(index):
            value = await call_inbox(self._inbox, "result", self._scope, self._checkpoint_id(index))
            if value is not None:
                self._receipt(value)
            return value

        low, high = 0, 1
        latest = await checkpoint(0)
        if latest is not None:
            while latest["input"] is not None and high <= _MAX_INDEX:
                found = await checkpoint(high)
                if found is None:
                    break
                low, high, latest = high, min(_MAX_INDEX + 1, high * 2), found
            while latest["input"] is not None and high - low > 1:
                middle = (low + high) // 2
                found = await checkpoint(middle)
                if found is None:
                    high = middle
                else:
                    low, latest = middle, found
            if latest["input"] is None:
                return RecordStreamPosition(low, self._receipt(latest), True)
            index = low + 1
            if index > _MAX_INDEX:
                raise ValidationError("Stream batch indexes exceed their supported range")
        else:
            index = 0
        accepted = await call_inbox(self._inbox, "result", self._scope, self._batch_id(index))
        self._check_binding()
        return RecordStreamPosition(
            index, None if accepted is None else self._receipt(accepted), False
        )

    async def run(self, *, start=0, max_batches=32, wait_timeout=0):
        """Advance settled batches until one pauses, closes, fails, or reaches the call limit."""
        _integer(start, "First stream batch", 0, _MAX_INDEX)
        _integer(max_batches, "Batches per call", 1, 32)
        if start + max_batches - 1 > _MAX_INDEX:
            raise ValidationError("Stream batch indexes exceed their supported range")
        for index in range(start, start + max_batches):
            result = await self.advance(index, wait_timeout=wait_timeout)
            if result.next_index is None:
                return result
        return result
