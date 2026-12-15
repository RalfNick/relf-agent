"""Exercise explicit ToolSource fixtures through managed Tool Actions."""

import asyncio
import json
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Protocol

from .adapter_contract_catalog import catalog_for_case
from .adapter_contract_types import AdapterContractCaseResult, AdapterContractCleanupPending
from .adapter_contracts import _wait_for_original
from .engine import LocalEngine
from .errors import ValidationError
from .handoff import _completed
from .messaging import _text
from .ports import _complete_sync_none, is_async_callable
from .schema_validation import is_valid
from .storage import SQLiteStore
from .tool_sources import ToolPolicy, _identity, register_tool_source
from .tools import ToolRegistry
from .types import canonical, digest
from .workflow import GraphNode, GraphWorkflowSpec, ValueRef, _schema

_COUNTS = ("tool_calls", "effect_count", "reconcile_calls")
_UNSET = object()


class ToolSourceAdapterFixture(Protocol):
    async def prepare(
        self, case_id: str, workspace: Path
    ) -> "ToolSourceContractSession | TemporalToolSourceContractSession | None":
        """Supply an isolated adapter and its audit port. None leaves the case unverified."""
        ...


@dataclass(frozen=True)
class ToolSourceContractSession:
    """One disposable probe, its caller payload and its independently observed result.

    Select an exact expected_result or a result_schema for generated values.
    audit() returns cumulative tool_calls, effect_count, reconcile_calls and
    last_effect_key. A supplied aclose() owns the fixture's resources and
    completes with None. An absent aclose leaves the source borrowed.
    """

    source: object
    tool_name: str
    policy: ToolPolicy
    arguments: dict
    audit: Callable
    expected_result: Any = _UNSET
    result_schema: dict | bool | None = None
    invalid_arguments: dict | None = None
    aclose: Callable | None = None

    def __post_init__(self):
        _text(self.tool_name, "ToolSource probe name")
        if (
            type(self.policy) is not ToolPolicy
            or type(self.arguments) is not dict
            or self.invalid_arguments is not None
            and type(self.invalid_arguments) is not dict
            or not is_async_callable(self.audit)
            or self.aclose is not None
            and not is_async_callable(self.aclose)
        ):
            raise ValidationError("ToolSource probe requires JSON arguments and native async hooks")
        has_result = self.expected_result is not _UNSET
        has_schema = self.result_schema is not None
        if has_result == has_schema:
            raise ValidationError("ToolSource probe requires exactly one expected result or schema")
        for name in ("arguments", "invalid_arguments"):
            object.__setattr__(self, name, json.loads(canonical(getattr(self, name))))
        if self.result_schema is None:
            object.__setattr__(self, "expected_result", json.loads(canonical(self.expected_result)))
        else:
            object.__setattr__(self, "result_schema", _schema(self.result_schema))


@dataclass(frozen=True)
class TemporalToolSourceContractSession:
    """An isolated source probe with a borrowed Temporal Client and EffectJournal.

    Use disposable services. The suite starts its own Workers on a unique
    queue and Scope. The fixture owns the Client and journal and may release
    them through the nested session's cleanup hook after Worker shutdown.
    """

    tool: ToolSourceContractSession
    client: object
    journal: object

    def __post_init__(self):
        if type(self.tool) is not ToolSourceContractSession:
            raise ValidationError(
                "Temporal ToolSource fixture requires a ToolSourceContractSession"
            )


class _MissingProbe(Exception):
    pass


def _require(predicate):
    if not predicate:
        raise ValidationError("ToolSource contract expectation failed")


async def _audit(session):
    value = await _completed(await session.audit(), "ToolSource fixture audit")
    _require(
        type(value) is dict
        and set(value) == {*_COUNTS, "last_effect_key"}
        and all(type(value[key]) is int and value[key] >= 0 for key in _COUNTS)
    )
    if value["last_effect_key"] is not None:
        _text(value["last_effect_key"], "ToolSource audited effect key")
    return dict(value)


def _tool_action(snapshot):
    (action,) = (item for item in snapshot.actions if item["kind"] == "tool")
    return action


class _ToolSourceProbe:
    authority = "none"
    evidence_kind = "fixture-observed"

    def __init__(self, session, observations):
        self.session = session
        self.observations = observations
        self.registry = ToolRegistry()
        self.policy = replace(session.policy, requires_approval=True, approval_rejection="fail")

    async def register(self):
        self.before = await _audit(self.session)
        expected = _identity(self.session.source)
        names = await register_tool_source(
            self.registry, self.session.source, policies={self.session.tool_name: self.policy}
        )
        _require(names == (self.session.tool_name,))
        registered = self.registry.get(self.session.tool_name)
        _require(canonical(registered.manifest["config"]["source"]) == canonical(expected))
        _require(registered.spec.version == self.policy.version)
        _require(registered.spec.effect == self.policy.effect and registered.spec.requires_approval)
        await self.observe()
        return registered

    async def observe(self, *, calls=0, effects=0, reconciles=0, effect_key=None):
        current = await _audit(self.session)
        delta = {key: current[key] - self.before[key] for key in _COUNTS}
        if all(value >= 0 for value in delta.values()):
            self.observations.update(delta)
        _require(tuple(delta[key] for key in _COUNTS) == (calls, effects, reconciles))
        if effect_key is not None:
            _require(current["last_effect_key"] == effect_key)

    def assert_result(self, value):
        if self.session.result_schema is None:
            _require(canonical(value) == canonical(self.session.expected_result))
        else:
            _require(is_valid(value, self.session.result_schema))


class _LocalProbe(_ToolSourceProbe):
    def __init__(self, session, workspace, observations):
        super().__init__(session, observations)
        self.workspace = workspace
        self.engine = None
        self._needs_drain = False
        self.spec = GraphWorkflowSpec(
            "tool-probe",
            [GraphNode("invoke", tool=session.tool_name)],
            output=ValueRef("invoke"),
        )

    def open(self):
        store = SQLiteStore(self.workspace / "runs.sqlite")
        try:
            self.engine = LocalEngine(store, providers={}, tools=self.registry)
        except BaseException:
            store.close()
            raise
        self.authority = "local"
        self._needs_drain = True

    async def close(self):
        if self.engine is not None:
            if self._needs_drain:
                await self.engine.wait_for_threads()
                self._needs_drain = False
            self.engine.close()
            self.engine = None
            self.observations["runtime_closed"] = True

    def submit(self, arguments, command_id):
        return self.engine.submit(
            self.spec, arguments, command_id=command_id, budget=max(1, self.policy.cost)
        )

    async def invalid_inputs(self, tool):
        values = []
        if self.session.invalid_arguments is not None:
            values.append(self.session.invalid_arguments)
        if self.policy.effect_key_argument is not None:
            values.append({**self.session.arguments, self.policy.effect_key_argument: "caller-key"})
        if not values:
            raise _MissingProbe()
        self.open()
        for index, arguments in enumerate(values):
            try:
                tool.validate(arguments)
            except ValidationError:
                pass
            else:
                raise ValidationError("ToolSource negative fixture must violate the caller Schema")
            handle = self.submit(arguments, f"invalid-{index}")
            result = await self.engine.drive(handle.run_id)
            _require(result.state == "failed" and not result.pending)
            _require(
                all(
                    event.kind != "tool_dispatch_intent"
                    for event in self.engine.events(handle.run_id)
                )
            )
            await self.observe()

    async def _pause(self, command_id):
        handle = self.submit(self.session.arguments, command_id)
        paused = await self.engine.drive(handle.run_id)
        _require(paused.state == "waiting_approval" and len(paused.pending) == 1)
        budget = self.engine.store.budget(handle.run_id)
        _require(budget["held"] == budget["spent"] == 0)
        return handle, paused.pending[0]

    def _approve(self, handle, target, command_id, *, approved=True):
        return self.engine.approve(
            handle.run_id,
            target["action_id"],
            target["digest"],
            command_id=command_id,
            approved=approved,
        )

    def _confirmed(self, handle, result):
        _require(result.state == "succeeded")
        self.assert_result(result.result)
        budget = self.engine.store.budget(handle.run_id)
        _require(budget["held"] == 0 and budget["spent"] == self.policy.cost)
        action = _tool_action(result)
        _require(action["status"] == "completed" and len(action["attempts"]) == 1)
        return action

    async def approval_and_reopen(self):
        self.open()
        denied, denial_target = await self._pause("denied")
        denied_receipt = self._approve(denied, denial_target, "deny", approved=False)
        _require(denied_receipt.apply_state == "applied")
        _require((await self.engine.drive(denied.run_id)).state == "failed")
        handle, target = await self._pause("original")
        await self.observe()
        await self.close()
        self.open()
        _require(self.submit(self.session.arguments, "original") == handle)
        _require(self.engine.status(handle.run_id).pending == (target,))
        receipt = self._approve(handle, target, "approve")
        _require(receipt.apply_state == "applied")
        _require(self._approve(handle, target, "approve") == receipt)
        result = await self.engine.drive(handle.run_id)
        action = self._confirmed(handle, result)
        _require(await self.engine.drive(handle.run_id) == result)
        await self.observe(
            calls=1, effects=int(self.policy.effect != "read_only"), effect_key=action["effect_key"]
        )

    async def recover_effect(self):
        if self.policy.effect != "queryable_write" or self.policy.effect_key_argument is None:
            raise _MissingProbe()
        self.open()
        handle, target = await self._pause("original")
        _require(self._approve(handle, target, "approve").apply_state == "applied")
        pending = await self.engine.drive(handle.run_id)
        _require(pending.state == "waiting_reconciliation")
        original = _tool_action(pending)
        _require(original["status"] == "outcome_unknown")
        budget = self.engine.store.budget(handle.run_id)
        _require(budget["held"] == self.policy.cost and budget["spent"] == 0)
        await self.observe(calls=1, effects=1, effect_key=original["effect_key"])
        await self.close()
        self.open()
        _require(self.submit(self.session.arguments, "original") == handle)
        _require(self.engine.status(handle.run_id).state == "waiting_reconciliation")
        result = await self.engine.drive(handle.run_id)
        adopted = self._confirmed(handle, result)
        _require(
            adopted["id"] == original["id"] and adopted["effect_key"] == original["effect_key"]
        )
        _require(
            any(
                event.kind == "tool_receipt_recorded" and event.data["source"] == "tool-reconciler"
                for event in self.engine.events(handle.run_id)
            )
        )
        _require(await self.engine.drive(handle.run_id) == result)
        await self.observe(calls=1, effects=1, reconciles=1, effect_key=original["effect_key"])


async def run_tool_source_case(case_id, fixture, workspace):
    catalog = catalog_for_case(case_id)
    _require(catalog.role == "tool-source")
    temporal = catalog.profile == "temporal-receipts"
    session = probe = adapter_digest = cleanup_pending = None
    observations = {}
    interrupted = False
    status, code = "failed", "fixture_prepare_failed"
    try:
        prepare = getattr(fixture, "prepare", None)
        _require(is_async_callable(prepare))
        preparing = asyncio.create_task(prepare(case_id, Path(workspace)))
        interrupted = await _wait_for_original(preparing)
        prepared = await _completed(preparing.result(), "ToolSource fixture preparation")
        if prepared is None:
            raise _MissingProbe()
        if type(prepared) is TemporalToolSourceContractSession:
            session = prepared.tool
        elif type(prepared) is ToolSourceContractSession:
            session = prepared
        expected = TemporalToolSourceContractSession if temporal else ToolSourceContractSession
        if type(prepared) is not expected:
            code = "invalid_fixture_session"
            raise ValidationError("Fixture must prepare the selected ToolSource session type")
        if not interrupted:
            code = "contract_violation"
            adapter_digest = digest(_identity(session.source))
            if temporal:
                from .temporal_tool_source_adapter_contract import _TemporalProbe

                probe = _TemporalProbe(prepared, observations)
                async with asyncio.timeout(120):
                    await probe.register()
                    await probe.run(case_id)
            else:
                probe = _LocalProbe(session, workspace, observations)
                tool = await probe.register()
                if case_id == "T02":
                    await probe.invalid_inputs(tool)
                if case_id == "T03":
                    await probe.approval_and_reopen()
                if case_id == "T04":
                    await probe.recover_effect()
            status, code = "passed", "verified"
    except _MissingProbe:
        status, code = "not_verified", "missing_fixture_capability"
    except asyncio.CancelledError:
        interrupted = True
    except Exception:
        pass
    finally:
        if session is not None:

            async def clean():
                if probe is not None:
                    await probe.close()
                if session.aclose is not None:
                    completed = await _completed(
                        await session.aclose(), "ToolSource fixture cleanup"
                    )
                    _complete_sync_none(completed, "ToolSource fixture cleanup")

            cleanup = asyncio.create_task(clean())
            try:
                interrupted |= await _wait_for_original(cleanup)
                cleanup.result()
                observations["cleanup_complete"] = True
            except (Exception, asyncio.CancelledError):
                observations["cleanup_complete"] = False
                status, code = "failed", "cleanup_failed"
                cleanup_pending = clean

    result = AdapterContractCaseResult(
        case_id,
        status,
        code,
        observations,
        adapter_digest=adapter_digest,
        execution_authority="none" if probe is None else probe.authority,
        evidence_kind="fixture-observed" if probe is None else probe.evidence_kind,
    )
    if cleanup_pending is not None:
        raise AdapterContractCleanupPending(result, cleanup_pending)
    if interrupted:
        raise asyncio.CancelledError()
    return result
