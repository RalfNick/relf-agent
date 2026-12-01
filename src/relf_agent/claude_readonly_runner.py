"""Optional Local delegated Claude runner on the original DockerSandbox."""

import asyncio
import copy
import json

from . import claude_readonly_worker as worker
from . import local_claude_authority as rules
from .component_fingerprint import executable_digest
from .docker_sandbox import DockerSandbox
from .docker_sandbox_transport import NativeSandboxLease
from .errors import (
    AuthorizationDenied,
    CloseIncomplete,
    CoordinatorBusy,
    DefinitionMismatch,
    ValidationError,
)
from .executors import EffectObservation
from .local_delegated_coding import LocalCodingAuthority
from .sandbox import SandboxRequest, validate_sandbox_result
from .types import canonical, digest


def _stop_evidence(locator, native_id):
    return {
        "invocation_id": locator,
        "native_id": native_id,
        "stopped": True,
        "retired": True,
        "fenced": True,
    }


def _retire(sandbox, scope, locator):
    """Fence a positively identified cold container while its native lease is held."""
    sandbox._check(closing=True)
    key = locator["invocation_id"]
    lease = NativeSandboxLease(sandbox._pin["leases"], sandbox._name(scope, key))
    try:
        existing = sandbox._inspect(scope, key)
        if existing is None:
            # A remote CREATE can outlive its old client. Absence without an
            # original stopped container or durable stop receipt is ambiguous.
            return None
        if existing["Config"]["Labels"].get("ralf.sandbox.request") != locator["request_digest"]:
            raise DefinitionMismatch("Claude original Sandbox request identity changed")
        native = existing["Id"]
        stopped = sandbox._stop(scope, key, native)
        if stopped.state not in {"created", "stopped", "not_found"}:
            return None
        if stopped.state != "not_found":
            sandbox._control.request("DELETE", "containers/" + native, accepted=(204, 404))
        if sandbox._inspect(scope, key) is not None:
            return None
        return _stop_evidence(key, native)
    finally:
        lease.close()


def _implementation():
    return digest(
        {
            "entry": [
                executable_digest(getattr(ClaudeReadOnlyRunner, name))
                for name in (
                    "_current",
                    "_request",
                    "_locator",
                    "_invoke",
                    "_stop_live",
                    "execute",
                    "reconcile",
                    "stop_existing",
                    "aclose",
                )
            ],
            "rules": [
                executable_digest(item)
                for item in (
                    rules.grant,
                    rules.adopt,
                    _retire,
                    _stop_evidence,
                    worker.validate_payload,
                    worker.documents,
                    worker.validate_result,
                    worker.run_readonly,
                    worker.main,
                )
            ],
            "sdk": worker.SDK_VERSION,
            "cli_path": worker.CLI_PATH,
            "worker": worker.WORKER,
        }
    )


class ClaudeReadOnlyRunner:
    """One approved Action, one pinned SDK Worker. Recovery only inspects/stops."""

    def __init__(self, sandbox, *, documents, model, cli_version, timeout=30):
        from .claude_model_sandbox import (
            ClaudeFileSandbox,
            ClaudeModelSandbox,
            ClaudeMultiFileSandbox,
        )

        model_sandboxes = (ClaudeModelSandbox, ClaudeFileSandbox, ClaudeMultiFileSandbox)
        if type(sandbox) not in (DockerSandbox, *model_sandboxes):
            raise ValidationError("Claude requires the original opened DockerSandbox")
        if type(sandbox) in model_sandboxes and (
            sandbox.identity["claude_model_egress"]["policy"]["model"] != model
            or cli_version != "2.1.332"
        ):
            raise ValidationError("Claude Runner differs from the fixed model channel")
        self._sandbox = sandbox
        self._snapshot = worker.validate_payload(
            {
                "task": "validation",
                "documents": documents,
                "model": model,
                "cli_version": cli_version,
            }
        )
        SandboxRequest(worker.WORKER, timeout)
        self._timeout = timeout
        self._implementation = _implementation()
        self._identity = {
            "kind": rules.KIND,
            "version": "1",
            "sdk_version": worker.SDK_VERSION,
            "cli_version": cli_version,
            "model": model,
            "timeout": timeout,
            "documents_digest": digest(self._snapshot["documents"]),
            "sandbox": sandbox.identity,
            "implementation": self._implementation,
            "recovery_modes": ["none"],
            "usage_bound": "unknown",
        }
        self._active = None
        self._closing = False

    @property
    def identity(self):
        if (
            type(self) is not ClaudeReadOnlyRunner
            or self._sandbox.identity != self._identity["sandbox"]
            or digest(self._snapshot["documents"]) != self._identity["documents_digest"]
            or self._snapshot["model"] != self._identity["model"]
            or self._snapshot["cli_version"] != self._identity["cli_version"]
            or self._timeout != self._identity["timeout"]
            or _implementation() != self._implementation
            or self._identity["implementation"] != self._implementation
        ):
            raise DefinitionMismatch("Original Claude Runner dependencies changed")
        return copy.deepcopy(self._identity)

    @property
    def active_operations(self):
        return int(self._active is not None)

    def _current(self, envelope, authority):
        if type(authority) is not LocalCodingAuthority:
            raise AuthorizationDenied("Claude requires the original Local Action authority")
        request = authority.check(envelope, self.identity)
        return request

    def _request(self, envelope):
        payload = worker.validate_payload({**self._snapshot, "task": envelope.arguments["task"]})
        return SandboxRequest((*worker.WORKER, canonical(payload)), self._timeout)

    @staticmethod
    def _locator(envelope, request):
        return {
            "invocation_id": digest(["claude-readonly-v1", envelope.context.effect_key]),
            "request_digest": digest(SandboxRequest.to_dict(request)),
        }

    async def _invoke(self, envelope, authority, request, key):
        scope = envelope.context.scope
        result = validate_sandbox_result(
            await self._sandbox.run(scope, request, invocation_id=key), key
        )
        absent = await self._sandbox.observe(scope, key)
        if absent.state != "not_found":
            raise CloseIncomplete("Original Claude Sandbox retirement is incomplete")
        authority.adopt("stop", _stop_evidence(key, result.native_id))
        if authority.cancelled() or result.exit_code != 0 or result.timed_out or result.truncated:
            return None
        data = worker.validate_result(json.loads(result.stdout))
        authority.adopt("result_candidate", {"result": data})
        return EffectObservation(data, source=rules.KIND)

    async def _stop_live(self, owner, seconds):
        envelope, key, task = owner
        try:
            async with asyncio.timeout(seconds):
                if not task.done():
                    await self._sandbox.stop(envelope.context.scope, key)
                    await asyncio.wait((task,))
        except TimeoutError:
            raise CloseIncomplete("Original Claude Sandbox execution is still owned") from None
        if not task.cancelled():
            task.exception()

    async def execute(self, envelope, authority):
        intent = self._current(envelope, authority)
        if self._closing or self._active is not None:
            raise CoordinatorBusy("Original Claude Runner cannot accept a second owner")
        if authority.cancelled():
            return None
        request = self._request(envelope)
        locator = self._locator(envelope, request)
        grant = authority.authorize(
            rules.START,
            locator,
            {"request": intent, "runner": self.identity, "dispatch": intent["dispatch"]},
        )
        if not grant["execute"]:
            raise AuthorizationDenied("Claude original startup was already granted")
        key = locator["invocation_id"]
        task = asyncio.create_task(self._invoke(envelope, authority, request, key))
        owner = self._active = (envelope, key, task)
        try:
            while not task.done():
                await asyncio.wait((task,), timeout=0.05)
                if not task.done() and authority.cancelled():
                    await self._stop_live(owner, self._timeout)
            return task.result()
        except asyncio.CancelledError:
            await self._stop_live(owner, self._timeout)
            raise
        finally:
            if self._active is owner and task.done():
                self._active = None

    async def stop_existing(self, envelope, authority):
        intent = self._current(envelope, authority)
        owner = self._active
        if owner is not None:
            if owner[0] != envelope:
                raise CoordinatorBusy("Another original Claude Action holds the Runner")
            await self._stop_live(owner, self._timeout)
            if self._active is owner and owner[2].done():
                self._active = None
        _, _, state, _ = authority._current()
        if "stop" in state:
            return copy.deepcopy(state["stop"])
        record = state["grants"].get(rules.START)
        if record is None:
            return None
        locator = self._locator(envelope, self._request(envelope))
        if record["params"] != locator or record["request"] != intent:
            raise DefinitionMismatch("Original Claude startup record changed")
        return await self._sandbox._tracked(_retire, self._sandbox, envelope.context.scope, locator)

    async def reconcile(self, envelope, authority):
        stop = await self.stop_existing(envelope, authority)
        if stop is not None:
            _, _, state, _ = authority._current()
            if "stop" not in state:
                authority.adopt("stop", stop)
            if "result_candidate" in state:
                return EffectObservation(state["result_candidate"], source=rules.KIND)
        return None

    async def aclose(self, *, wait_timeout=30):
        SandboxRequest(worker.WORKER, wait_timeout)
        self._closing = True
        owner = self._active
        if owner is not None:
            await self._stop_live(owner, wait_timeout)
            if self._active is owner and owner[2].done():
                self._active = None
