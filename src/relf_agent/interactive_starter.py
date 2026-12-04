"""Installed offline example of the original AgentRun observation and controls."""

INTERACTIVE_FILES = {
    "agent_app/__init__.py": "",
    "agent_app/runtime.py": r'''"""Fixed demo Provider, read-only workspace and a separate registration ledger."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path

from relf_agent import (
    AgentSpec,
    ComponentRegistry,
    FileSystemWorkspace,
    ModelResponse,
    RuntimeBuilder,
    RuntimeProfile,
    ToolCall,
    ToolRegistry,
    ToolSpec,
    UserInputPolicy,
    register_user_input,
)
from relf_agent.errors import DefinitionMismatch

ENVIRONMENTS = ("staging", "development")
TASK = {"ticket": "CACHE-001"}
SPEC = AgentSpec(
    "diagnosis",
    "Read the project status, ask for the test environment and register the diagnosis.",
    tools=("read_project", "request_input", "register_diagnosis"),
)


class OfflineDiagnosis:
    identity = {"kind": "offline-interactive-starter", "version": "1"}

    async def complete(self, messages, tools):
        results = [
            json.loads(message["content"]) for message in messages if message["role"] == "tool"
        ]
        if not results:
            call = ToolCall("read_project", {}, "diagnosis")
        elif len(results) == 1:
            call = ToolCall(
                "request_input",
                {"prompt": "Which test environment? (staging/development)"},
                "environment",
            )
        elif len(results) == 2:
            task = json.loads(
                next(message["content"] for message in messages if message["role"] == "user")
            )
            call = ToolCall(
                "register_diagnosis",
                {
                    "ticket": task["ticket"],
                    "environment": results[1],
                    "diagnostic_sha256": results[0]["sha256"],
                },
                "registration",
            )
        else:
            return ModelResponse(output={**results[2], "diagnosis": results[0]["text"].strip()})
        return ModelResponse(tool_calls=(call,))


def _lookup(ledger, effect_key):
    if not ledger.is_file():
        return None
    with closing(sqlite3.connect(ledger.as_uri() + "?mode=ro", uri=True)) as connection:
        # A process can die before its first schema and registration commit.
        if (
            connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='registrations'"
            ).fetchone()
            is None
        ):
            return None
        row = connection.execute(
            "SELECT result FROM registrations WHERE effect_key=?", (effect_key,)
        ).fetchone()
        return None if row is None else json.loads(row[0])


def _register(ledger, arguments, effect_key):
    result = {"registration_id": effect_key, **arguments}
    encoded = json.dumps(result, sort_keys=True, allow_nan=False)
    with closing(sqlite3.connect(ledger)) as connection, connection:
        connection.execute("BEGIN IMMEDIATE")
        connection.execute(
            "CREATE TABLE IF NOT EXISTS registrations (effect_key TEXT PRIMARY KEY, result TEXT NOT NULL)"
        )
        connection.execute(
            "INSERT INTO registrations VALUES (?, ?) ON CONFLICT(effect_key) DO NOTHING",
            (effect_key, encoded),
        )
        (stored,) = connection.execute(
            "SELECT result FROM registrations WHERE effect_key=?", (effect_key,)
        ).fetchone()
        if stored != encoded:
            raise DefinitionMismatch("Registration differs from the original effect")
    return result


def create_engine(db_path=".ralf/runs.sqlite"):
    root = Path(__file__).resolve().parents[1] / "project"
    ledger = Path(str(Path(db_path).resolve()) + ".registrations.sqlite")
    registry = ComponentRegistry()
    registry.register("provider", "offline-diagnosis", lambda config, context: OfflineDiagnosis())

    def tools_for_project(config, context):
        workspace = context.own(FileSystemWorkspace(root, version="interactive-project-1"))
        tools = ToolRegistry()

        def read_project(arguments, invocation):
            return workspace.read_text(invocation.scope, "cache.status", max_bytes=256)

        def register_diagnosis(arguments, invocation):
            return _register(ledger, arguments, invocation.effect_key)

        def reconcile(arguments, invocation):
            result = _lookup(ledger, invocation.effect_key)
            if result is not None and result != {
                "registration_id": invocation.effect_key,
                **arguments,
            }:
                raise DefinitionMismatch("Registration differs from the original effect")
            return result

        tools.register(
            ToolSpec(
                "read_project",
                "Read the bounded fixture cache status",
                {"type": "object", "additionalProperties": False},
                config={"workspace": workspace.identity},
            ),
            read_project,
        )
        register_user_input(
            tools,
            policy=UserInputPolicy(
                reply_schema={"type": "string", "enum": list(ENVIRONMENTS)},
                max_requests=1,
            ),
        )
        tools.register(
            ToolSpec(
                "register_diagnosis",
                "Register one test diagnosis in the local fixture ledger",
                {
                    "type": "object",
                    "properties": {
                        "ticket": {"const": TASK["ticket"]},
                        "environment": {"type": "string", "enum": list(ENVIRONMENTS)},
                        "diagnostic_sha256": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
                    },
                    "required": ["ticket", "environment", "diagnostic_sha256"],
                    "additionalProperties": False,
                },
                effect="queryable_write",
                requires_approval=True,
                config={"ledger": str(ledger)},
            ),
            register_diagnosis,
            reconciler=reconcile,
        )
        return tools

    registry.register("tools", "interactive-project", tools_for_project)
    profile = RuntimeProfile(
        "interactive",
        "1",
        {"default": {"adapter": "offline-diagnosis"}},
        {"tools": {"adapter": "interactive-project"}},
    )
    return RuntimeBuilder(registry).build(profile, db_path)
''',
    "agent_app/__main__.py": r'''"""Operate the offline diagnosis with one Local owner per invocation."""

import argparse
import asyncio
import json
from contextlib import aclosing
from dataclasses import asdict

from relf_agent import EventCursor, Runtime
from relf_agent.errors import RalfError

from .runtime import ENVIRONMENTS, SPEC, TASK, create_engine


def _report(run, snapshot, pending):
    return {
        "ref": run.ref.to_dict(),
        "state": snapshot.state,
        "result": snapshot.result,
        "error": snapshot.error,
        "pending": list(pending),
    }


async def _next_report(run):
    progress = await run.wait_for_control()
    return _report(run, progress.snapshot, progress.controls)


async def _execute(args):
    async with Runtime(create_engine(args.db), owned=True) as runtime:
        if args.command == "start":
            run = await runtime.create_agent(SPEC).submit(TASK, command_id=args.command_id)
            report = await _next_report(run)
            return {**report, "receipt": asdict(run.receipt)}

        ref = await runtime.areference(args.run_id)
        run = await runtime.aattach(ref)
        if args.command == "inspect":
            return _report(run, await run.status(), await run.pending())
        if args.command == "events":
            after = (
                EventCursor.from_token(args.after_cursor) if args.after_cursor is not None else 0
            )
            async with aclosing(
                run.subscribe_events(
                    after=after,
                    follow=False,
                    max_events=args.limit,
                )
            ) as events:
                async for event in events:
                    print(
                        json.dumps(event.to_dict(), ensure_ascii=False, allow_nan=False), flush=True
                    )
            return None
        if args.command == "resume":
            await run.resume()
            return await _next_report(run)
        if args.command == "reply":
            receipt = await run.send_input(
                args.pending_id,
                args.digest,
                args.environment,
                command_id=args.command_id,
            )
        elif args.command == "approve":
            receipt = await run.approve(args.action_id, args.digest, command_id=args.command_id)
        else:
            receipt = await run.cancel(command_id=args.command_id)
        # The owned Runtime drains the finite attempt before releasing its Coordinator.
        return asdict(receipt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default=".ralf/runs.sqlite")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("start").add_argument("--command-id", required=True)
    for name in ("inspect", "resume", "events", "reply", "approve", "cancel"):
        command = commands.add_parser(name)
        command.add_argument("run_id")
        if name in ("reply", "approve", "cancel"):
            command.add_argument("--command-id", required=True)
        if name in ("reply", "approve"):
            command.add_argument("--digest", required=True)
        if name == "reply":
            command.add_argument("pending_id")
            command.add_argument("environment", choices=ENVIRONMENTS)
        elif name == "approve":
            command.add_argument("action_id")
        elif name == "events":
            command.add_argument("--after-cursor")
            command.add_argument("--limit", type=int, default=100)
    try:
        result = asyncio.run(_execute(parser.parse_args()))
        if result is not None:
            print(json.dumps(result, ensure_ascii=False, allow_nan=False))
    except RalfError as error:
        parser.exit(2, json.dumps({"code": error.code, "message": str(error)}) + "\n")
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
''',
    "project/cache.status": "cache=stale\n",
    ".gitignore": ".ralf/\n__pycache__/\n",
    "README.md": """# Offline interactive diagnosis

Start from this directory with the installed RELF SDK on POSIX. Each command
starts a separate process. The offline fixture reads `project/cache.status`,
asks for the target test environment, then proposes a local registration.

```sh
python -m agent_app start --command-id diagnose-1
python -m agent_app inspect RUN_ID
python -m agent_app events RUN_ID
python -m agent_app reply RUN_ID PENDING_ID staging --digest INPUT_DIGEST --command-id answer-1
python -m agent_app inspect RUN_ID
python -m agent_app approve RUN_ID ACTION_ID --digest APPROVAL_DIGEST --command-id approval-1
python -m agent_app inspect RUN_ID
python -m agent_app events RUN_ID --after-cursor LAST_CURSOR_TOKEN
```

Use `ref.run_id` from the first response. Copy `pending_id` and
`target_digest` from the input request. After replying, inspect the approval,
including its environment and diagnosis SHA256, and copy its `action_id`
and `digest`. Save the last consumed `cursor_token` from the newline-delimited
event records. Inspection and event reads leave the original execution parked.

Retry a command with the same ID and original arguments to retrieve its
receipt. An explicit `python -m agent_app resume RUN_ID` advances the original
Run after process interruption. To cancel before registration, use
`python -m agent_app cancel RUN_ID --command-id cancel-1`. Cancellation
fences new work and follows the normal effect recovery contract.

Keep the same directory, generated runtime and database when reconnecting. The
Local Coordinator permits one application owner at a time. The registration
ledger is `.ralf/runs.sqlite.registrations.sqlite`. There is no model connection.
Replace `OfflineDiagnosis` and the tools in `agent_app/runtime.py` for a new
application. Version the changed bindings before accepting new work.
""",
}
