"""Select original accepted profiles without mutating an executing local engine."""

import copy
from dataclasses import fields
from functools import wraps
from pathlib import Path
from typing import Protocol

from .errors import (
    AuthorizationDenied,
    DefinitionMismatch,
    NotFound,
    ValidationError,
)
from .ports import _has_engine_close, close_engine, validate_engine
from .runtime_builder import RuntimeBuilder, _close_complete, _completed, _synchronous
from .runtime_config import RuntimeCatalog
from .storage import SQLiteStore
from .types import (
    CommandReceipt,
    RunDiagnostics,
    RunHandle,
    RunSnapshot,
    Scope,
    canonical,
    submission_request,
)
from .workflow_fork import USE_SOURCE_INPUT, fork_request
from .workflow_runtime import workflow_details


class RunReader(Protocol):
    def status(self, run_id): ...
    def events(self, run_id, *, after=0, limit=1000): ...
    def profile_identity(self, run_id): ...
    def submit_receipt(self, command_id, payload): ...


class CommandReceiptReader(Protocol):
    """Optional scoped lookup that never constructs an execution runtime."""

    def command_receipt(self, command_id, kind, payload): ...


def _reader_receipt(value, command_id, kind, run_id=None):
    value = _completed(value, "Run reader receipt")
    if value is None:
        return None
    states = {"applied", "pending"} if kind == "submit" else {"applied", "pending", "rejected"}
    if (
        not isinstance(value, CommandReceipt)
        or not isinstance(value.command_id, str)
        or not value.command_id
        or value.command_id != command_id
        or value.kind != kind
        or not isinstance(value.run_id, str)
        or not value.run_id
        or run_id is not None
        and value.run_id != run_id
        or value.record_state != "durably_recorded"
        or not isinstance(value.apply_state, str)
        or value.apply_state not in states
        or not isinstance(value.outcome, dict)
    ):
        raise ValidationError("Run reader receipt does not match the original request")
    try:
        canonical({field.name: getattr(value, field.name) for field in fields(value)})
        return copy.deepcopy(value)
    except (TypeError, ValueError, RecursionError, OverflowError) as exc:
        raise ValidationError("Run reader receipt must contain finite JSON data") from exc


class SQLiteRunReader:
    def __init__(self, db_path, *, scope=None):
        self.db_path = str(Path(db_path).resolve())
        self.scope = Scope() if scope is None else scope
        if not isinstance(self.scope, Scope):
            raise ValidationError("Read scope must be supplied by a trusted host")

    def _run(self, store, run_id):
        from dataclasses import asdict

        run = store.run(run_id)
        if run["scope"] != asdict(self.scope):
            raise AuthorizationDenied("Run belongs to another workspace or principal")
        return run

    def status(self, run_id):
        with SQLiteStore(self.db_path, readonly=True) as store:
            return RunSnapshot.from_record(self._run(store, run_id))

    def events(self, run_id, *, after=0, limit=1000):
        with SQLiteStore(self.db_path, readonly=True) as store:
            store.conn.execute("BEGIN")
            self._run(store, run_id)
            return store.events(run_id, after, limit)

    def profile_identity(self, run_id):
        with SQLiteStore(self.db_path, readonly=True) as store:
            return copy.deepcopy(self._run(store, run_id)["manifest"].get("runtime_profile"))

    def diagnostics(self, run_id):
        with SQLiteStore(self.db_path, readonly=True) as store:
            store.conn.execute("BEGIN")
            run = self._run(store, run_id)
            return RunDiagnostics(
                RunSnapshot.from_record(run),
                run["manifest"],
                run["release_digest"],
                store.budget(run_id),
                workflow_details(run, store),
            )

    def plan_revisions(self, run_id, *revisions):
        """Read requested revisions together from one authorized SQLite snapshot."""
        from .workflow_plan_revision import local_revision, validate_revision

        revisions = revisions or (None,)
        for revision in revisions:
            validate_revision(revision)
        with SQLiteStore(self.db_path, readonly=True) as store:
            store.conn.execute("BEGIN")
            run = self._run(store, run_id)
            return tuple(local_revision(run, revision) for revision in revisions)

    def node_checkpoint(self, run_id, node_id, *, plan_revision=None):
        from .workflow_node_checkpoint import read_local_node_checkpoint, validate_location

        validate_location(node_id, plan_revision)
        with SQLiteStore(self.db_path, readonly=True) as store:
            return read_local_node_checkpoint(
                run_id, self._run(store, run_id), node_id, plan_revision
            )

    def parent_run_id(self, run_id):
        with SQLiteStore(self.db_path, readonly=True) as store:
            store.conn.execute("BEGIN")
            run = self._run(store, run_id)
            parent_id = run.get("parent_id")
            if parent_id is None:
                return None
            parent = self._run(store, parent_id)
            if not any(
                call["run_id"] == run_id and call["id"] == run.get("call_id")
                for call in parent.get("orchestration", {}).get("children", [])
            ):
                raise DefinitionMismatch("Managed child has no original parent ownership")
            return parent_id

    def submit_receipt(self, command_id, payload):
        return self.command_receipt(command_id, "submit", payload)

    def command_receipt(self, command_id, kind, payload):
        if not isinstance(command_id, str) or not command_id:
            raise ValidationError("A non-empty command_id is required")
        try:
            store = SQLiteStore(self.db_path, readonly=True)
        except NotFound:
            return None
        with store:
            if kind not in {"submit", "fork_graph"}:
                self._run(store, payload["run_id"])
            return store.command_receipt(self.scope, command_id, kind, payload)


class ProfiledEngine:
    """One local runtime at a time; original profiles own continuation and control."""

    def __init__(
        self, catalog, db_path, *, builder=None, scope=None, reader=None, legacy_factory=None
    ):
        if not isinstance(catalog, RuntimeCatalog):
            raise ValidationError("ProfiledEngine requires a RuntimeCatalog")
        self.catalog = catalog
        self.db_path = str(Path(db_path).resolve())
        self.scope = Scope() if scope is None else scope
        if not isinstance(self.scope, Scope):
            raise ValidationError("Runtime scope must be supplied by a trusted host")
        self.builder = RuntimeBuilder(base_dir=catalog.base_dir) if builder is None else builder
        if not _synchronous(getattr(self.builder, "build", None)):
            raise ValidationError("Runtime builder requires build")
        self.reader = SQLiteRunReader(self.db_path, scope=self.scope) if reader is None else reader
        if any(
            not _synchronous(getattr(self.reader, name, None))
            for name in ("status", "events", "profile_identity", "submit_receipt")
        ):
            raise ValidationError("Run reader does not implement the public read contract")
        if legacy_factory is not None and not _synchronous(legacy_factory):
            raise ValidationError("legacy_factory must be an explicit trusted factory")
        self.legacy_factory = legacy_factory
        self._active = None
        self._identity = None
        self._lifecycle = "open"

    def _ensure_open(self):
        if self._lifecycle != "open":
            raise ValidationError("Profiled engine is closed; retry close only")

    def __enter__(self):
        self._ensure_open()
        return self

    def __exit__(self, *args):
        self.close()

    def _activate(self, profile):
        self._ensure_open()
        identity = profile.identity if profile is not None else {"kind": "explicit-legacy-factory"}
        if self._active is not None and self._identity == identity:
            return self._active
        if self._active is not None:
            _close_complete(self._active.close(), "Runtime close")
            self._active, self._identity = None, None
        runtime = (
            self.builder.build(profile, self.db_path, scope=self.scope)
            if profile is not None
            else self.legacy_factory(self.db_path)
        )
        try:
            validate_engine(runtime)
        except BaseException:
            # Take cleanup ownership before reading the close descriptor.
            self._active, self._lifecycle = runtime, "close_failed"
            if _has_engine_close(runtime):
                close_engine(runtime)
            self._active, self._lifecycle = None, "open"
            raise
        self._active, self._identity = runtime, identity
        return runtime

    def _for_run(self, run_id):
        self._ensure_open()
        identity = self.reader.profile_identity(run_id)
        if identity is None:
            if self.legacy_factory is None:
                raise DefinitionMismatch(
                    "An unprofiled Run requires its explicit original legacy_factory"
                )
            return self._activate(None)
        return self._activate(self.catalog.resolve(identity))

    def task_submission_receipt(self, spec, input, *, command_id, budget, session_id=None):
        self._ensure_open()
        payload = submission_request(spec, input, budget=budget, session_id=session_id)
        return _reader_receipt(
            self.reader.submit_receipt(command_id, payload), command_id, "submit"
        )

    def submit(self, spec, input, *, command_id, budget=32, session_id=None):
        receipt = self.task_submission_receipt(
            spec, input, command_id=command_id, budget=budget, session_id=session_id
        )
        if receipt is not None:
            return RunHandle(receipt.run_id, receipt)
        runtime = self._activate(self.catalog.default)
        return runtime.submit(
            spec, input, command_id=command_id, budget=budget, session_id=session_id
        )

    def fork_from_checkpoint(
        self,
        source_run_id,
        node_id,
        *,
        command_id,
        input=USE_SOURCE_INPUT,
        budget=32,
        release_digest=None,
        plan_revision=None,
        session_id=None,
    ):
        options = {
            "input": input,
            "budget": budget,
            "release_digest": release_digest,
            "plan_revision": plan_revision,
            "session_id": session_id,
        }
        payload = fork_request(source_run_id, node_id, **options)
        receipt = self._control_receipt(command_id, "fork_graph", payload)
        if receipt is not None:
            return RunHandle(receipt.run_id, receipt)
        operation = getattr(self._for_run(source_run_id), "fork_from_checkpoint", None)
        if not _synchronous(operation):
            raise ValidationError("Original authority does not support checkpoint forks")
        return operation(source_run_id, node_id, command_id=command_id, **options)

    async def drive(self, run_id):
        runtime = self._for_run(run_id)
        return await runtime.drive(run_id)

    def status(self, run_id):
        self._ensure_open()
        return self.reader.status(run_id)

    def events(self, run_id, *, after=0, limit=1000):
        self._ensure_open()
        return self.reader.events(run_id, after=after, limit=limit)

    def __getattr__(self, name):
        if name in {"diagnostics", "parent_run_id", "node_checkpoint"}:
            method = getattr(self.reader, name, None)
            if _synchronous(method):
                # The bridge pins wrapper code and this original bound reader
                # method, rather than each fresh wrapper allocation.
                @wraps(method)
                def observe(*args, **kwargs):
                    self._ensure_open()
                    return method(*args, **kwargs)

                return observe
        raise AttributeError(name)

    def _control_receipt(self, command_id, kind, payload):
        self._ensure_open()
        method = getattr(self.reader, "command_receipt", None)
        if _synchronous(method):
            return _reader_receipt(
                method(command_id, kind, payload), command_id, kind, payload.get("run_id")
            )
        return None

    def approve(self, run_id, action_id, target_digest, *, command_id, approved=True):
        receipt = self._control_receipt(
            command_id,
            "approve",
            {
                "run_id": run_id,
                "action_id": action_id,
                "digest": target_digest,
                "approved": approved,
            },
        )
        if receipt is not None:
            return receipt
        return self._for_run(run_id).approve(
            run_id, action_id, target_digest, command_id=command_id, approved=approved
        )

    def cancel(self, run_id, *, command_id):
        receipt = self._control_receipt(command_id, "cancel", {"run_id": run_id})
        if receipt is not None:
            return receipt
        return self._for_run(run_id).cancel(run_id, command_id=command_id)

    def send_input(
        self,
        run_id,
        pending_id,
        target_digest,
        value,
        *,
        command_id,
        expected_state_revision=None,
    ):
        from .user_input import input_reply_payload

        payload = input_reply_payload(
            run_id,
            pending_id,
            target_digest,
            value,
            expected_state_revision=expected_state_revision,
        )
        receipt = self._control_receipt(command_id, "send_input", payload)
        if receipt is not None:
            return receipt
        operation = getattr(self._for_run(run_id), "send_input", None)
        if not _synchronous(operation):
            raise ValidationError("Original authority does not support user input")
        return operation(
            run_id,
            pending_id,
            target_digest,
            value,
            command_id=command_id,
            expected_state_revision=expected_state_revision,
        )

    def reconcile(self, run_id, action_id, result, *, command_id):
        receipt = self._control_receipt(
            command_id, "reconcile", {"run_id": run_id, "action_id": action_id, "result": result}
        )
        if receipt is not None:
            return receipt
        return self._for_run(run_id).reconcile(run_id, action_id, result, command_id=command_id)

    async def wait_for_threads(self):
        if self._active is not None:
            await self._active.wait_for_threads()

    def close(self):
        if self._lifecycle == "closed":
            return
        self._lifecycle = "closing"
        try:
            if self._active is not None:
                close_engine(self._active)
        except BaseException:
            self._lifecycle = "close_failed"
            raise
        self._lifecycle = "closed"
