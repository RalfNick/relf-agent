"""Opt-in Docker Sandbox with a single, bounded Claude model relay."""

import asyncio
import json
import threading
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from struct import Struct

from . import claude_model_channel as channel
from . import claude_readonly_worker as worker
from .claude_model_egress import MAX_REQUEST, ClaudeModelEgress
from .component_fingerprint import executable_digest
from .docker_sandbox import DockerSandbox
from .errors import DefinitionMismatch, ValidationError
from .sandbox import (
    SandboxExecutionRejected,
    SandboxRequest,
    SandboxUnavailable,
    invocation,
    native_identity,
)
from .types import canonical, digest

_COMMAND = ("/usr/local/bin/python3", "-I", "-m", "relf_agent.claude_model_channel")
_MUX_HEADER = Struct("!B3sI")


class _DockerPipe:
    def __init__(self, reader, writer):
        self.reader, self.writer = reader, writer
        self.pending = bytearray()

    async def read(self, size):
        while len(self.pending) < size:
            try:
                header = await self.reader.readexactly(_MUX_HEADER.size)
            except asyncio.IncompleteReadError as exc:
                if not exc.partial and not self.pending:
                    return None
                raise SandboxUnavailable("Incomplete Docker model channel frame") from None
            kind, reserved, count = _MUX_HEADER.unpack(header)
            if reserved != b"\0\0\0" or kind != 1 or not 0 < count <= MAX_REQUEST:
                raise SandboxUnavailable("Unexpected Docker model channel frame")
            self.pending.extend(await self.reader.readexactly(count))
        value = bytes(self.pending[:size])
        del self.pending[:size]
        return value

    async def send(self, data):
        self.writer.write(data)
        await self.writer.drain()


@asynccontextmanager
async def _attach(path, api, exec_id, seconds):
    native_identity(exec_id)
    writer = None
    try:
        async with asyncio.timeout(seconds):
            reader, writer = await asyncio.open_unix_connection(path, limit=16384)
            body = b'{"Detach":false,"Tty":false}'
            header = (
                f"POST /v{api}/exec/{exec_id}/start HTTP/1.1\r\nHost: localhost\r\n"
                "Connection: Upgrade\r\nUpgrade: tcp\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\n\r\n"
            )
            writer.write(header.encode("ascii") + body)
            await writer.drain()
            response = await reader.readuntil(b"\r\n\r\n")
            if not response.startswith(b"HTTP/1.1 101 "):
                raise SandboxUnavailable("Docker refused the original model channel")
        yield _DockerPipe(reader, writer)
    finally:
        if writer is not None:
            writer.close()
            with suppress(OSError, TimeoutError):
                async with asyncio.timeout(seconds):
                    await writer.wait_closed()


def _implementation():
    return [
        executable_digest(function)
        for function in (
            _attach,
            _DockerPipe.read,
            _DockerPipe.send,
            ClaudeModelSandbox._create_model_channel,
            ClaudeModelSandbox._relay,
            ClaudeModelSandbox._settle_model_channel,
            ClaudeModelSandbox._run_with_channel,
            channel._serve,
            channel._pipe,
            channel._Messages.do_POST,
            channel._frame,
        )
    ]


class ClaudeModelSandbox(DockerSandbox):
    """Keep network=none and attach an egress channel solely to the original Claude job."""

    def __init__(self, socket_path, image, *, egress, **sandbox_options):
        if type(egress) is not ClaudeModelEgress:
            raise ValidationError("ClaudeModelSandbox requires a fixed model egress policy")
        super().__init__(socket_path, image, **sandbox_options)
        self._egress = egress
        self._relay_slots = {}
        self._native_thread = threading.local()
        self._config["claude_model_egress"] = {
            "policy": egress.identity,
            "channel": "docker-exec-stdio-v1",
            "implementation": _implementation(),
        }
        self._config_json = canonical(self._config)
        self._config_digest = digest(self._config)

    def _container_config(self, scope, invocation_id, request):
        config = super()._container_config(scope, invocation_id, request)
        if request.argv[:-1] != worker.WORKER:
            raise ValidationError("Model channel only serves its fixed Claude Worker")
        try:
            payload = worker.validate_payload(json.loads(request.argv[-1]))
        except (ValueError, RecursionError):
            raise ValidationError("Model channel requires its fixed Claude payload") from None
        if (
            payload["model"] != self._config["claude_model_egress"]["policy"]["model"]
            or payload["cli_version"] != "2.1.332"
        ):
            raise ValidationError("Model channel only serves its fixed Claude CLI and model")
        config["Entrypoint"] = [_COMMAND[0]]
        config["Cmd"] = [*_COMMAND[1:], request.argv[-1]]
        slot = getattr(self._native_thread, "slot", None)
        if slot is not None:
            # The inherited native owner calls this only after acquiring the
            # lease. A pre-existing container belongs to recovery, not startup.
            if slot["stopping"].is_set() or self._inspect(scope, invocation_id) is not None:
                raise SandboxExecutionRejected(handler_not_started=True)
            slot["admitted"].set()
        return config

    def _execute(self, scope, invocation_id, request, job):
        with self._lock:
            self._native_thread.slot = self._relay_slots[self._name(scope, invocation_id)]
        try:
            return super()._execute(scope, invocation_id, request, job)
        finally:
            del self._native_thread.slot

    def _create_model_channel(self, scope, invocation_id, request, native):
        inspected = self._inspect(scope, invocation_id, native)
        if inspected is None or inspected["Config"]["Labels"].get("ralf.sandbox.request") != digest(
            SandboxRequest.to_dict(request)
        ):
            raise DefinitionMismatch("Original Claude model container changed")
        result = self._control.json(
            "POST",
            f"containers/{native}/exec",
            accepted=(201,),
            body={
                "AttachStdin": True,
                "AttachStdout": True,
                "AttachStderr": False,
                "Tty": False,
                "User": "65534:65534",
                "Cmd": [*_COMMAND, "--pipe"],
            },
        )
        return native_identity(result["Id"])

    async def _relay(self, scope, invocation_id, request, slot):
        while not slot["stopping"].is_set():
            if slot["admitted"].is_set():
                observed = await self.observe(scope, invocation_id)
                if observed.state == "running":
                    break
            await asyncio.sleep(0.05)
        else:
            return
        policy = self._egress
        configured = self._config["claude_model_egress"]
        if (
            type(policy) is not ClaudeModelEgress
            or policy.identity != configured["policy"]
            or _implementation() != configured["implementation"]
        ):
            raise DefinitionMismatch("Original Claude model channel changed")
        handle = await self._tracked(
            self._create_model_channel, scope, invocation_id, request, observed.native_id
        )
        async with _attach(
            self._pin["socket"]["path"],
            self._config["api_version"],
            handle,
            self._config["control_timeout"],
        ) as pipe:
            # Pin the socket again after the separate upgraded connection,
            # before any sandbox-supplied bytes can authorize a model request.
            self._check()
            if not slot["stopping"].is_set():
                await policy._serve(pipe)

    async def _settle_model_channel(self, scope, invocation_id, actual, relay):
        if not relay.cancelling():
            relay.cancel()
        if not actual.done():
            with suppress(Exception):
                await self.stop(scope, invocation_id)
        await asyncio.gather(actual, relay, return_exceptions=True)

    async def run(self, scope, request, *, invocation_id):
        self._container_config(scope, invocation_id, request)
        key = self._name(scope, invocation_id)
        slot = {"admitted": threading.Event(), "stopping": threading.Event()}
        with self._lock:
            if self._closing or key in self._relay_slots:
                raise SandboxExecutionRejected(handler_not_started=True)
            self._relay_slots[key] = slot
        try:
            return await self._run_with_channel(scope, request, invocation_id, slot)
        finally:
            with self._lock:
                self._relay_slots.pop(key)

    async def stop(self, scope, invocation_id):
        self._scope(scope)
        invocation(invocation_id)
        key = self._name(scope, invocation_id)
        with self._lock:
            slot = self._relay_slots.get(key)
            if slot is not None:
                slot["stopping"].set()
                relay = slot.get("relay")
                if relay is not None and not relay.cancelling():
                    relay.cancel()
            job = self._jobs.get(key)
            if job is not None:
                job["stop"].set()
        if slot is not None and slot["admitted"].is_set():
            return await super().stop(scope, invocation_id)
        return await self.observe(scope, invocation_id)

    async def _run_with_channel(self, scope, request, invocation_id, slot):
        actual = asyncio.create_task(super().run(scope, request, invocation_id=invocation_id))
        relay = asyncio.create_task(self._relay(scope, invocation_id, request, slot))
        slot["relay"] = relay
        try:
            done, _ = await asyncio.wait((actual, relay), return_when=asyncio.FIRST_COMPLETED)
            failed = False
            if relay in done and not relay.cancelled():
                try:
                    await relay
                except Exception:
                    failed = True
                    if not actual.done():
                        with suppress(Exception):
                            await self.stop(scope, invocation_id)
            result = await asyncio.shield(actual)
            # An egress failure invalidates output but retains the actual native
            # exit proof for the outer Action's stop and recovery obligations.
            return replace(result, stdout="", stderr="", truncated=True) if failed else result
        finally:
            cleanup = asyncio.create_task(
                self._settle_model_channel(scope, invocation_id, actual, relay)
            )
            cancelled = False
            while not cleanup.done():
                try:
                    await asyncio.shield(cleanup)
                except asyncio.CancelledError:
                    cancelled = True
            cleanup.result()
            if cancelled:
                raise asyncio.CancelledError


def _file_profile():
    from . import claude_file_worker as edit

    return {
        "version": "1",
        "file": edit.FILE,
        "max_bytes": edit.MAX_FILE_BYTES,
        "implementation": [
            executable_digest(function)
            for function in (
                edit.main,
                edit._stage,
                edit._invoke,
                edit.original_file,
                edit.replacement,
                edit.file_text,
                edit._object,
            )
        ],
    }


class ClaudeFileSandbox(ClaudeModelSandbox):
    """Variant that materializes one replacement after the original Claude session exits."""

    def __init__(self, socket_path, image, *, egress, **sandbox_options):
        super().__init__(socket_path, image, egress=egress, **sandbox_options)
        self._config["claude_file_edit"] = _file_profile()
        self._config_json = canonical(self._config)
        self._config_digest = digest(self._config)

    def _container_config(self, scope, invocation_id, request):
        from .claude_file_worker import original_file

        config = super()._container_config(scope, invocation_id, request)
        if self._config["claude_file_edit"] != _file_profile():
            raise DefinitionMismatch("Original Claude file staging profile changed")
        original_file(json.loads(request.argv[-1]))
        config["Cmd"] = ["-I", "-m", "relf_agent.claude_file_worker", request.argv[-1]]
        return config


def _multi_file_profile():
    from . import claude_file_worker as single
    from . import claude_multi_file_worker as batch

    return {
        "version": "1",
        "files": [batch.MIN_FILES, batch.MAX_FILES],
        "max_file_bytes": batch.MAX_FILE_BYTES,
        "implementation": [
            executable_digest(function)
            for function in (
                batch.main,
                batch._stage,
                batch.originals,
                batch.file_bytes,
                batch.replacements,
                batch.slot_name,
                single._invoke,
                single.file_text,
                single._object,
            )
        ],
    }


class ClaudeMultiFileSandbox(ClaudeModelSandbox):
    """Stage an ordered batch with the same native lease and model egress."""

    def __init__(self, socket_path, image, *, egress, **sandbox_options):
        super().__init__(socket_path, image, egress=egress, **sandbox_options)
        self._config["claude_multi_file_edit"] = _multi_file_profile()
        self._config_json = canonical(self._config)
        self._config_digest = digest(self._config)

    def _container_config(self, scope, invocation_id, request):
        from .claude_multi_file_worker import originals

        config = super()._container_config(scope, invocation_id, request)
        if self._config["claude_multi_file_edit"] != _multi_file_profile():
            raise DefinitionMismatch("Original Claude batch staging profile changed")
        originals(json.loads(request.argv[-1]))
        config["Cmd"] = ["-I", "-m", "relf_agent.claude_multi_file_worker", request.argv[-1]]
        return config
