"""Pinned file-change wire subset for the explicit Local approval bridge."""

import asyncio
import re
import stat
from pathlib import Path

from .codex_auth_transport import CodexAuthenticatedTransport
from .codex_protocol import CodexProtocol
from .codex_rpc import CodexRPCError, _valid_id
from .errors import AuthorizationDenied
from .types import digest

METHOD = "item/fileChange/requestApproval"
_FILE = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9_.-]{0,127}")


def native_policy():
    return {
        "granular": {
            "sandbox_approval": True,
            "rules": False,
            "mcp_elicitations": False,
            "request_permissions": False,
            "skill_approval": False,
        }
    }


class FileApprovalProtocol(CodexProtocol):
    def validate_request(self, method, params):
        if method in {"thread/start", "turn/start"} and params.get("approvalPolicy") == "never":
            params = {**params, "approvalPolicy": native_policy()}
        return CodexProtocol.validate_request(self, method, params)


def file_preview(item):
    changes = item.get("changes")
    if type(changes) is not list or not 1 <= len(changes) <= 16:
        return None
    files = {}
    for change in changes:
        if type(change) is not dict or set(change) != {"path", "kind", "diff"}:
            return None
        path, kind, patch = change["path"], change["kind"], change["diff"]
        if type(path) is not str or type(kind) is not dict or type(patch) is not str:
            return None
        path = path.removeprefix("/workspace/")
        operation = kind.get("type")
        if (
            not _FILE.fullmatch(path)
            or path in files
            or not patch
            or len(patch) > 65536
            or operation not in ("add", "update", "delete")
            or (
                kind != {"type": operation}
                and (operation != "update" or kind != {"type": operation, "move_path": None})
            )
        ):
            return None
        files[path] = {"path": path, "operation": operation}
    return [files[path] for path in sorted(files)]


def verify_workspace(root, files):
    """Admit only ordinary top-level files in this Action's private workspace."""
    try:
        root = Path(root) / "workspace"
        directory = root.lstat()
        if not stat.S_ISDIR(directory.st_mode):
            raise ValueError
        for entry in files:
            try:
                info = (root / entry["path"]).lstat()
            except FileNotFoundError:
                if entry["operation"] == "add":
                    continue
                raise
            if (
                entry["operation"] == "add"
                or not stat.S_ISREG(info.st_mode)
                or info.st_nlink != 1
                or directory.st_dev != info.st_dev
            ):
                raise ValueError
    except (OSError, ValueError):
        raise AuthorizationDenied("Original Coding file target is unavailable") from None


def _request_params(message, proposal):
    params = message.get("params", {})
    if (
        set(message) - {"jsonrpc", "id", "method", "params"}
        or not _valid_id(message.get("id"))
        or len(str(message["id"])) > 256
        or not {"threadId", "turnId", "itemId", "startedAtMs"} <= params.keys()
        or params.keys() - {"threadId", "turnId", "itemId", "startedAtMs", "reason", "grantRoot"}
        or type(params["startedAtMs"]) is not int
        or not 0 <= params["startedAtMs"] < 2**63
        or params.get("grantRoot") is not None
        or (
            params.get("reason") is not None
            and (type(params["reason"]) is not str or len(params["reason"]) > 4096)
        )
        or any(
            type(params[key]) is not str or not 0 < len(params[key]) <= 256
            for key in ("threadId", "turnId", "itemId")
        )
        or (params["threadId"], params["turnId"], params["itemId"]) != proposal[:3]
    ):
        return None
    return params


class FileApprovalTransport(CodexAuthenticatedTransport):
    """One request on this live authenticated pipe and no generic peer reply."""

    def __init__(self, *args, **kwargs):
        CodexAuthenticatedTransport.__init__(self, *args, **kwargs)
        self._file_turn = False
        self._file_finished = False
        self._file_proposal = None
        self._file_request = None
        self._file_seen = False
        self._file_send_started = False

    async def request(self, method, params):
        if method == "turn/start":
            self._file_turn = True
        return await CodexAuthenticatedTransport.request(self, method, params)

    def _route(self, message):
        CodexAuthenticatedTransport._route(self, message)
        if not self._file_turn or self._file_finished or "method" not in message:
            return
        method, params = message["method"], message.get("params", {})
        if method == "turn/completed" or (
            method != METHOD
            and any(name in method.lower() for name in ("auth", "approval", "input", "login"))
        ):
            self._file_finished = True
        if "id" in message:
            if method != METHOD or self._file_seen or self._file_proposal is None:
                self._file_finished = True
            elif _request_params(message, self._file_proposal) is not None:
                self._file_request = message
            self._file_seen = True
        elif method == "item/started":
            item = params.get("item")
            if type(item) is dict and item.get("type") == "fileChange":
                if self._file_request is not None and not self._file_send_started:
                    self._file_finished = True
                preview = file_preview(item) if item.get("status") == "inProgress" else None
                self._file_proposal = (
                    (
                        params.get("threadId"),
                        params.get("turnId"),
                        item.get("id"),
                        preview,
                        digest(item),
                    )
                    if preview is not None
                    else None
                )
        elif method in {"item/completed", "item/fileChange/patchUpdated", "serverRequest/resolved"}:
            # These events may supersede the proposal before the writer drains.
            request = self._file_request
            if request is not None and not self._file_send_started:
                target = request["params"]
                item = params.get("item")
                if (
                    (
                        method == "serverRequest/resolved"
                        and params.get("requestId") == request["id"]
                    )
                    or params.get("itemId") == target["itemId"]
                    or (type(item) is dict and item.get("id") == target["itemId"])
                ):
                    self._file_finished = True

    def is_live(self, event):
        return (
            self._state == "open"
            and self._failure is None
            and not self._file_finished
            and not self._file_send_started
            and self._file_request is event
        )

    def file_request(self, event, thread, turn):
        if not self.is_live(event) or self._file_proposal[:2] != (thread, turn):
            raise AuthorizationDenied("Original native file request is unavailable")
        _, _, _, preview, patch_digest = self._file_proposal
        return preview, digest({"request": event, "patch_digest": patch_digest})

    async def reply_file(self, owner, event, target):
        from .local_coding_approval import consume

        async with asyncio.timeout(self._request_timeout), self._write_lock:
            self._require_open()
            await self._stdin.drain()
            self._require_open()
            if not self.is_live(event):
                raise AuthorizationDenied("Original native file request is no longer live")
            # Commit the one-use original grant and write without suspending.
            approved = consume(owner, target, self, event)
            self._file_send_started = True
            result = {"decision": "accept" if approved else "decline"}
            payload = self._encode({"id": event["id"], "result": result})
            try:
                self._stdin.write(payload)
                await self._stdin.drain()
            except (OSError, RuntimeError):
                error = CodexRPCError("Native file approval delivery is unknown")
                self._fail(error)
                raise error from None
