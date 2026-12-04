"""Exercise two independent Worker failure windows against a real record sink."""

import asyncio
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path

import relf_agent as r

from .temporal_workflow_nodes_worker import audit, close_runtime
from .test_record_stream_operator_graph import Format, Normalize, operator_graph


class TracedSource(r.RedisRecordSource):
    async def execute(self, input, config, context):
        audit(self.fixture_root, "source", cursor=input["cursor"])
        page = await super().execute(input, config, context)
        audit(self.fixture_root, "source-receipt", cursor=page["next_cursor"])
        return page


class StageLog:
    def __init__(self, root):
        self.root = root

    def append(self, row):
        stage, record_id, effect_key = row
        audit(self.root, "stage", stage=stage, record_id=record_id, effect_key=effect_key)


class TracedSink(r.PostgresRecordSink):
    async def execute(self, input, config, context):
        audit(self.fixture_root, "insert", record_id=input["id"], effect_key=context.effect_key)
        result = await super().execute(input, config, context)
        if self.cut_after_commit:
            audit(self.fixture_root, "cut", detail="committed-before-handler-end")
            os._exit(77)
        return result

    async def reconcile(self, input, config, context):
        audit(self.fixture_root, "query", record_id=input["id"], effect_key=context.effect_key)
        return await super().reconcile(input, config, context)


class TracedRuntime(r.TemporalRuntime):
    async def execute_tool(self, request, **options):
        response = await super().execute_tool(request, **options)
        if self.cut_after_receipt and request["tool"] == "__relf_node__:sink" and response["ok"]:
            assert await self.wait_context_executions(wait_timeout=10)
            audit(self.fixture_root, "cut", detail="handler-ended-before-activity-reply")
            os._exit(77)
        return response


@asynccontextmanager
async def make_runtime(root, mode, label, dsn):
    from redis.asyncio import Redis

    value = json.loads((root / "connect.json").read_text())
    scope = r.Scope(**value["scope"])
    policy = r.RecordStreamPolicy(page_size=1, max_pages=1, max_windows=2, operator_graphs=True)
    async with (
        Redis.from_url(value["redis"]) as redis,
        await TracedSink.connect(
            dsn, backend_id="record-operator-sink", projection=scope.principal
        ) as sink,
        await r.PostgresEffectJournal.connect(dsn, backend_id="record-operator-journal") as journal,
    ):
        await sink.initialize(create=label == "controller")
        await journal.initialize()
        sink.fixture_root = root
        sink.cut_after_commit = label == "initial" and mode == "commit-crash"
        source = TracedSource(
            redis,
            backend_id="record-operator-source",
            stream_key="orders",
            end_id="2-0",
            scope=scope,
        )
        source.fixture_root = root
        observed = StageLog(root)
        nodes = r.NodeExecutorRegistry()
        for name, component in (
            ("source", source),
            ("normalize", Normalize(observed)),
            ("format", Format(observed)),
        ):
            nodes.register(r.NodeExecutorSpec(name, name, "read_only"), component)
        nodes.register(
            r.NodeExecutorSpec("sink", "Persist record", "queryable_write", requires_approval=True),
            sink,
        )
        execution = TracedRuntime(
            providers={},
            tools=r.ToolRegistry(),
            workflow_executors=nodes,
            journal=journal,
            planners={"record-stream": policy},
            plan_verifiers={"record-stream": policy},
        )
        execution.fixture_root = root
        execution.cut_after_receipt = label == "initial" and mode == "receipt-crash"
        try:
            yield (
                execution,
                policy.workflow(
                    "stream", nodes, source="source", operator=operator_graph(), sink="sink"
                ),
                sink,
            )
        finally:
            await close_runtime(execution)


async def main():
    from temporalio.client import Client

    root = Path(os.environ["RALF_NODE_SERVICE_ROOT"])
    mode = os.environ["RALF_NODE_SERVICE_MODE"]
    label = os.environ["RALF_NODE_SERVICE_LABEL"]
    dsn = os.environ["RALF_NODE_SERVICE_DSN"]
    client = await Client.connect(
        os.environ["RALF_TEST_TEMPORAL_ADDRESS"],
        namespace=os.environ["RALF_TEST_TEMPORAL_NAMESPACE"],
    )
    async with make_runtime(root, mode, label, dsn) as (execution, _, _):
        async with r.build_temporal_worker(
            client, task_queue=os.environ["RALF_NODE_SERVICE_QUEUE"], runtime=execution
        ):
            (root / ("ready-" + label + ".json")).write_text(
                json.dumps({"package": r.__file__, "release": execution.orchestration_release})
            )
            while not (root / ("stop-" + label)).exists():  # noqa: ASYNC110 -- fixture shutdown marker
                await asyncio.sleep(0.02)


if __name__ == "__main__":
    from tests.temporal_record_operator_worker import main as imported_main

    asyncio.run(imported_main())
