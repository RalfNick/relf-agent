"""Installed, editable local HTTP service with explicit single-owner credentials."""

A2A_FILES = {
    ".gitignore": ".ralf/\n__pycache__/\n.env\n",
    "agent_app/__init__.py": "",
    "agent_app/__main__.py": "from .runtime import main\n\nmain()\n",
    "agent_app/runtime.py": r'''"""Run the offline echo service or the approval workflow on loopback HTTP."""

import argparse
import asyncio
import json
import os
import secrets
from contextlib import aclosing
from pathlib import Path

from relf_agent import (
    A2AClient, AgentSpec, LocalA2AService, LocalEngine, ModelResponse,
    Scope, SQLiteInbox, SQLiteStore, ToolRegistry,
)
from relf_agent.errors import AuthorizationDenied, ValidationError
from relf_agent.a2a import A2AError


class OfflineProvider:
    identity = {"kind": "a2a-starter-offline", "version": "1"}

    async def complete(self, messages, tools):
        wire = json.loads(messages[1]["content"])["a2a"]["message"]
        parts = wire["parts"]
        if len(parts) == 1 and parts[0]["kind"] == "data":
            value = parts[0]["data"]["input"]
        else:
            value = "\n".join(part["text"] for part in parts if part["kind"] == "text")
        return ModelResponse(output={"echo": value})


def create_engine(db_path):
    return LocalEngine(SQLiteStore(db_path), providers={"default": OfflineProvider()},
                       tools=ToolRegistry(), scope=Scope())


def token():
    value = os.environ.get("RALF_A2A_TOKEN")
    if not value or not value.strip():
        raise ValidationError("Set RALF_A2A_TOKEN locally before serving or calling")
    return value


def create_service(db_path, url, *, task_streaming=False, approval_demo=False, rest_url=None):
    credential = token()

    async def authenticate(headers):
        actual = headers.get("authorization", "")
        if not secrets.compare_digest(actual.encode(), ("Bearer " + credential).encode()):
            raise AuthorizationDenied("Rejected")
        return Scope()

    spec = AgentSpec("a2a-starter", "Echo the provided input")
    factory = create_engine
    options = {}
    if approval_demo:
        from .approval import ORDER_WORKFLOW, create_engine as create_approval_engine

        spec = ORDER_WORKFLOW
        factory = create_approval_engine
        options = {"enable_run_controls": True, "enable_node_checkpoints": True}
    engine = factory(db_path)
    inbox = None
    try:
        inbox = SQLiteInbox(str(Path(db_path).resolve()) + ".inbox.sqlite")
        return LocalA2AService(
            engine=engine,
            inbox=inbox,
            spec=spec,
            authenticate=authenticate,
            url=url,
            rest_url=rest_url,
            enable_task_listing=rest_url is not None,
            enable_task_streaming=task_streaming,
            **options,
        )
    except BaseException:
        engine.close()
        if inbox is not None:
            inbox.close()
        raise


async def request(args):
    client = A2AClient(args.url, headers={"Authorization": "Bearer " + token()})
    try:
        if args.stream:
            subscription = (
                client.resubscribe_task(args.task) if args.task
                else client.stream_message(args.command_id or "first", args.input)
            )
            async with aclosing(subscription):
                async for event in subscription:
                    print(json.dumps(event, ensure_ascii=False), flush=True)
            return None
        if args.controls:
            return await client.get_pending_controls(args.task)
        if args.checkpoint:
            point = await client.get_node_checkpoint(args.task, args.checkpoint)
            return point.to_dict()
        if args.decision:
            return await client.approve_task(
                args.task,
                args.action,
                args.digest,
                command_id=args.command_id,
                approved=args.decision == "approve",
            )
        if args.task:
            return await client.get_task(args.task)
        return await client.send_message(args.command_id or "first", args.input)
    finally:
        await client.aclose()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve")
    serve.add_argument("--db", default=".ralf/runs.sqlite")
    serve.add_argument("--port", type=int, default=8000)
    serve.add_argument("--task-streaming", action="store_true")
    serve.add_argument("--rest", action="store_true", help="Expose A2A 1.0 HTTP+JSON at /a2a")
    serve.add_argument("--approval-demo", action="store_true", help="Serve the order workflow")
    client = commands.add_parser("client")
    client.add_argument("--url", default="http://127.0.0.1:8000/rpc")
    client.add_argument("--input", default="hello")
    client.add_argument("--command-id")
    client.add_argument("--task")
    action = client.add_mutually_exclusive_group()
    action.add_argument("--stream", action="store_true")
    action.add_argument("--controls", action="store_true", help="Find original pending controls")
    action.add_argument("--checkpoint", metavar="NODE", help="Read a retained node checkpoint")
    action.add_argument("--decision", choices=("approve", "reject"), help="Record a reviewed decision")
    client.add_argument("--action")
    client.add_argument("--digest")
    args = parser.parse_args()
    try:
        if args.command == "serve":
            if not 1 <= args.port <= 65535:
                parser.error("Port must be 1..65535")
            try:
                import uvicorn
            except ImportError:
                parser.error("Install relf-agent[server] to serve HTTP")
            origin = f"http://127.0.0.1:{args.port}"
            service = create_service(
                args.db, origin + "/rpc",
                task_streaming=args.task_streaming,
                approval_demo=args.approval_demo,
                rest_url=origin + "/a2a" if args.rest else None,
            )
            # This local authority is a single-worker application instance.
            uvicorn.run(service, host="127.0.0.1", port=args.port, lifespan="on", access_log=False)
        else:
            if (args.controls or args.checkpoint or args.decision) and not args.task:
                client.error("--controls, --checkpoint and --decision require --task")
            if args.decision and not (args.action and args.digest and args.command_id):
                client.error("--decision requires --action, --digest and --command-id")
            if (args.action is not None or args.digest is not None) and not args.decision:
                client.error("--action and --digest require --decision")
            result = asyncio.run(request(args))
            if result is not None:
                print(json.dumps(result, ensure_ascii=False))
    except (ValidationError, A2AError) as exc:
        parser.error(str(exc))
''',
    "agent_app/approval.py": '''"""Model-free order workflow and an independent SQLite business ledger."""

import sqlite3
from contextlib import closing
from pathlib import Path

from relf_agent import GraphNode, GraphWorkflowSpec, InputMap, LocalEngine, SQLiteStore
from relf_agent import ToolRegistry, ValueRef
from relf_agent.errors import ValidationError


ORDER_WORKFLOW = GraphWorkflowSpec(
    "order-approval",
    [
        GraphNode(
            "prepare",
            transform="identity",
            input=ValueRef(path=("a2a", "message", "parts", 0, "data", "input")),
        ),
        GraphNode(
            "record",
            tool="record_order",
            depends_on=("prepare",),
            input=InputMap({"order_id": ValueRef("prepare")}),
        ),
    ],
    output=ValueRef("record"),
)


def create_engine(db_path):
    run_db = Path(db_path).resolve()
    order_db = run_db.with_name(run_db.name + ".orders.sqlite")
    tools = ToolRegistry()

    @tools.tool(
        effect="idempotent_write",
        requires_approval=True,
        context_parameter="context",
        config={"database": str(order_db)},
    )
    def record_order(order_id: str, *, context):
        with closing(sqlite3.connect(order_db)) as ledger, ledger:
            ledger.execute(
                "CREATE TABLE IF NOT EXISTS orders (effect_key TEXT PRIMARY KEY, order_id TEXT NOT NULL)"
            )
            ledger.execute(
                "INSERT INTO orders VALUES (?, ?) ON CONFLICT(effect_key) DO NOTHING",
                (context.effect_key, order_id),
            )
            stored = ledger.execute(
                "SELECT order_id FROM orders WHERE effect_key = ?", (context.effect_key,)
            ).fetchone()
            if stored != (order_id,):
                raise ValidationError("The original effect key belongs to another order")
        return {"order_id": order_id}

    return LocalEngine(SQLiteStore(run_db), providers={}, tools=tools)
''',
    "README.md": """# Local A2A service starter

Install relf-agent[server]. Set RALF_A2A_TOKEN locally to a fresh owner credential
in both terminals; no token is generated or printed by this application.
Run from this directory:

```shell
python -m agent_app serve --port 8000
```

In another terminal from the same directory:

```shell
python -m agent_app client --input hello --command-id first
python -m agent_app client --input hello --command-id first
python -m agent_app client --task TASK_ID
relf --db .ralf/runs.sqlite --format text inspect TASK_ID
```

The Provider is offline Echo; HTTP and durable Run/Inbox are real, with no paid
model calls. Keep the generated definitions and identities for restart recovery.
The same message retains its original Run. Task acceptance and completion differ;
poll the original Task to observe completion. Change command IDs for new input.

For A2A Task streaming, start the service with `serve --task-streaming`. Then use
`client --stream --input hello --command-id stream-first` to submit and follow
the Task, or `client --stream --task TASK_ID` to reconnect. The client prints
one JSON object per Task snapshot or update.

Use `serve --rest` to publish A2A 1.0 HTTP+JSON at `/a2a`. Add
`--task-streaming` for REST streams. External clients send
`A2A-Version: 1.0` and the same bearer token during discovery and requests.

## Review and resume an order workflow

Choose the approval workflow and give it a separate database from the echo demo.

```shell
python -m agent_app serve --approval-demo --db .ralf/approval.sqlite --port 8000
```

Submit an order from a second terminal. Copy the returned `id` to `TASK_ID`.
If the Task is still working, retry the read commands after it reaches approval.

```shell
python -m agent_app client --input ORDER-7 --command-id submit-order-7
python -m agent_app client --task "$TASK_ID" --checkpoint prepare
python -m agent_app client --task "$TASK_ID" --controls
```

Copy `ownerTaskId`, `actionId`, and `targetDigest` from the approval control.
Read that owner Task and verify its pending operation before deciding.
Stop and restart the server using the same command and database to try
reconnection. Repeat the checkpoint and controls reads using the original ID.

```shell
python -m agent_app client --task "$OWNER_TASK_ID"
python -m agent_app client --task "$OWNER_TASK_ID" --decision approve \\
  --action "$ACTION_ID" --digest "$TARGET_DIGEST" --command-id approve-order-7
python -m agent_app client --task "$TASK_ID"
```

Use `--decision reject` to decline instead. Retry a submitted decision with
the same arguments and command ID to retrieve its receipt. Poll the Task until
completion before checking `.ralf/approval.sqlite.orders.sqlite` for the order.
The demo uses a separate SQLite business ledger keyed by the original tool's
effect identity. Edit `agent_app/approval.py` to replace the example workflow.

LocalA2AService owns the local Engine/Inbox, tracks drives and drains real handlers
before closing. This default has one HTTP worker/one local coordinator. For shared
multi-worker deployment, compose A2AApplication with TemporalEngine and PostgresInbox
as documented in the async handoff guide. Host authentication is a single trusted
owner mapping, not an enterprise identity/ACL service. Extend it explicitly.
""",
}
