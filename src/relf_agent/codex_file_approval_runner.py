"""Opt-in Connected Codex Runner for one Local file-change decision."""

import asyncio
import time
from uuid import uuid4

from . import codex_file_approval as wire
from . import local_coding_approval as approval
from .codex_connected_profile import ConnectedCodexCodingProfile
from .codex_connected_runner import (
    ConnectedCodexCodingRunner,
    _module_group,
    connection_implementation,
)
from .codex_credentials import source_registration
from .codex_runner import CodexCodingRunner, RunnerOutcomeUnknown, RunnerUnavailable
from .errors import AuthorizationDenied, DefinitionMismatch, ValidationError
from .runner_journal import RunnerJournal
from .types import digest


def _bridge_implementation():
    return {
        "runner": _module_group(
            __import__(__name__, fromlist=["CodexFileApprovalRunner"]), (CodexFileApprovalRunner,)
        ),
        "wire": _module_group(wire, (wire.FileApprovalProtocol, wire.FileApprovalTransport)),
        "authority": _module_group(approval, ()),
        "method": wire.METHOD,
        "policy": wire.native_policy(),
        "path": wire._FILE.pattern,
    }


class CodexFileApprovalRunner(ConnectedCodexCodingRunner):
    """Preserve the delegated Action and original retirement; Local SQLite only."""

    def __init__(self, root, *, journal, **options):
        if type(journal) is not RunnerJournal:
            raise ValidationError("Codex file approval requires its original Local RunnerJournal")
        ConnectedCodexCodingRunner.__init__(self, root, journal=journal, **options)
        self._protocol = wire.FileApprovalProtocol()
        self._bridge_pin = digest(_bridge_implementation())
        self._identity.update(
            version="local-file-approval-1",
            native_file_approval=1,
            file_approval_implementation=self._bridge_pin,
        )

    def _check_root(self):
        # The base Connected class requires its exact type. Pin the same
        # dependencies here along with this distinct opt-in implementation.
        CodexCodingRunner._check_root(self)
        expected = ConnectedCodexCodingProfile(self._connection)
        if (
            type(self) is not CodexFileApprovalRunner
            or type(self._protocol) is not wire.FileApprovalProtocol
            or type(self._profile) is not ConnectedCodexCodingProfile
            or self._connection.identity != self._identity["connection"]
            or source_registration(self._credential_source) != self._source_registration
            or connection_implementation() != self._connection_implementation
            or self._identity["connection_implementation"]
            != {
                "algorithm": "fixed-native-connection-inventory-v1",
                "digest": digest(self._connection_implementation),
            }
            or self._identity["native_file_approval"] != 1
            or self._identity["file_approval_implementation"] != self._bridge_pin
            or digest(_bridge_implementation()) != self._bridge_pin
            or self._profile.identity != self._identity["profile"]
            or self._profile.config_text != expected.config_text
            or self._profile._expected_config != expected._expected_config
        ):
            raise DefinitionMismatch("Original Codex file approval dependencies changed")

    def _make_transport(self, owner, environment):
        self._check_root()
        return wire.FileApprovalTransport(
            environment.transport_argv(),
            env=environment.transport_env,
            request_timeout=self._timeout,
        )

    async def execute_history(self, envelope, authority):
        raise AuthorizationDenied("Codex file approval is Local only")

    async def _execute(self, owner):
        owner["file_approval_deadline"] = time.time() + self._timeout
        owner["file_approval_epoch"] = uuid4().hex
        return await CodexCodingRunner._execute(self, owner)

    async def _request(self, owner, method, params, *, control=False):
        result = await CodexCodingRunner._request(self, owner, method, params, control=control)
        if method == "thread/start" and (
            result["approvalPolicy"] != wire.native_policy()
            or result["approvalsReviewer"] != "user"
        ):
            raise DefinitionMismatch("Native Thread did not report the frozen file approval policy")
        return result

    @staticmethod
    def _accept_event(owner, event):
        if (
            event["method"] == wire.METHOD
            and "id" in event
            and not owner["ending"]
            and not owner["events"].full()
            and owner["transport"].is_live(event)
        ):
            owner["events"].put_nowait(event)
            return True
        return CodexCodingRunner._accept_event(owner, event)

    def _file_request_live(self, target):
        owner = self._active
        return (
            owner is not None
            and owner.get("file_approval_target") == target
            and not owner["ending"]
            and owner["native_error"] is None
            and owner["transport"].is_live(owner["file_approval_event"])
        )

    async def _approve_file(self, owner, event, thread, turn):
        transport = owner["transport"]
        preview, evidence = transport.file_request(event, thread, turn)
        root = owner["environment"].identity["root"]["path"]
        wire.verify_workspace(root, preview)
        authority = owner["authority"]
        target = approval.request(authority, owner, thread, turn, preview, evidence)
        owner["file_approval_target"] = target
        owner["file_approval_event"] = event
        try:
            while self._file_request_live(target):
                if approval.read_decision(authority, target) is not None:
                    await transport.reply_file(owner, event, target)
                    approval.note_submitted(authority, target)
                    return
                await asyncio.sleep(0.05)
            raise RunnerOutcomeUnknown("original file request ended before reply")
        finally:
            owner.pop("file_approval_target", None)
            owner.pop("file_approval_event", None)

    async def _terminal(self, owner, thread_id, turn_id):
        # Apply the original terminal/evidence checks with one additional
        # interaction allowed on this authenticated connection.
        for _ in range(1000):
            await self._cancelled_owned(owner)
            try:
                event = await asyncio.wait_for(owner["events"].get(), timeout=0.05)
            except TimeoutError:
                continue
            if event["method"] == wire.METHOD and "id" in event:
                await self._approve_file(owner, event, thread_id, turn_id)
            elif event["method"] == "turn/completed":
                params = event.get("params", {})
                turn = params.get("turn", {})
                if params.get("threadId") != thread_id or turn.get("id") != turn_id:
                    raise RunnerOutcomeUnknown("native terminal locator differs")
                status = turn.get("status")
                await self._observe_owned(
                    owner,
                    "observation",
                    {"thread_id": thread_id, "turn_id": turn_id, "native_status": status},
                )
                if status != "completed":
                    raise RunnerOutcomeUnknown("native Turn did not complete")
                return
            elif "id" in event or any(
                name in event["method"].lower() for name in ("auth", "approval", "input", "login")
            ):
                raise RunnerUnavailable("native interaction")
        raise RunnerOutcomeUnknown("native observation limit")
