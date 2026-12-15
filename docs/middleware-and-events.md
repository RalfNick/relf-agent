# Invocation middleware and durable events — dev23

This is the first A2 increment from the [ordered roadmap](agentscope-alignment.md).
It adds opt-in middleware and resumable committed-event observation. Existing
native definitions and default execution authority retain their identities.
Input continuation, workspace tools, container Sandbox and live HTTP/WebSocket
services remain separate increments.

## Observe model and tool calls

```python
from relf_agent import (
    LoggingMiddleware,
    MiddlewareProvider,
    MiddlewareToolExecutor,
    PythonToolExecutor,
)

provider = MiddlewareProvider(my_provider, [LoggingMiddleware()])
executor = MiddlewareToolExecutor(PythonToolExecutor(tools), [LoggingMiddleware()])
# Inject provider/executor into LocalEngine or TemporalRuntime as usual.
```

InvocationMiddleware has explicit JSON identity and synchronous before(record) /
after(record) methods returning exactly None. NoopMiddleware is the minimal default;
empty pipelines are also supported. LoggingMiddleware writes only operation, phase
and payload SHA256. InvocationRecord exposes detached JSON views, so mutations
cannot rewrite requests, approved arguments, envelopes or observations.

Custom hooks are ordinary host objects:

```python
class AuditObserver:
    identity = {"kind": "my-audit", "version": "1"}

    def before(self, record):
        observe_metadata(record.operation, record.phase, record.payload_digest)

    def after(self, record):
        observe_metadata(record.operation, record.phase, record.payload_digest)
```

Operations are model/tool/reconcile; phases are before/after. Model before payload
contains messages/tools, and model after contains response. Tool/reconcile payloads
contain the original envelope and, after completion, an observation or unknown None.
Before order is declaration order; after order is reversed. Hooks observe every real
attempt, not once per business effect: an audit sink needs its own deduplication.
Tool contexts include original run/action/attempt/effect key; Provider ports do not
provide run context. Middleware is trusted host Python, with no isolation.

Before failures stop delegate invocation. The Engine has already recorded its
intent, so credits/outcome can remain conservatively unknown; this is not billing
proof. Authorizations use the existing host policy and approval contracts. After
observers cannot veto results: their exceptions, lazy/non-None returns or diagnostic
logging failures leave the completed receipt available for Engine adoption. Errors
are logged with fixed codes, without exception strings, traceback or raw data.
This diagnostic channel is not a durable audit log; async telemetry belongs in an
external event consumer rather than between effect receipt and adoption.

Wrappers snapshot declared identities and normalized Python entry code, verify
before dispatch and expose current identity drift for Engine post-receipt checks.
Optional stream/preflight presence, mode and entry code are included. The whole
after dispatcher is protected so its replacement cannot erase a known receipt.
Identity drift never grants approval. Captured/global/owner dependencies still need
explicit configuration/version identities; this is not a sandbox. Current wrapper
registrations are immutable deployments: construct a new release for changed code.
Wrappers borrow providers/executors/hooks, and never close their clients. Factory
owners must close actual resources explicitly.

Preflight validates the underlying request without running hooks. Optional model
stream forwarding closes the delegated iterator; it holds a final ModelResponse
until source exhaustion and rejects extra events. Early consumer close has no after
response callback and does not fabricate usage/decision. Text fragments remain
presentation data. Async/lazy hooks and non-Python entry points are refused.

## Trace live invocations with OpenTelemetry

Install the optional API and a host-owned SDK. The base package requires neither.

```sh
pip install 'relf-agent[telemetry]' 'opentelemetry-sdk>=1.32,<2'
```

```python
import asyncio

from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter

from relf_agent import AgentSpec, OpenTelemetryTracing, RuntimeBuilder, RuntimeProfile

provider = TracerProvider()
provider.add_span_processor(BatchSpanProcessor(ConsoleSpanExporter()))
tracing = OpenTelemetryTracing(provider.get_tracer("orders"))
profile = RuntimeProfile("orders", "1", {"default": {"adapter": "offline-echo"}})

async def main():
    with RuntimeBuilder().build(profile, "orders.sqlite", telemetry=tracing) as engine:
        spec = AgentSpec("orders", "Answer questions about orders.")
        run = engine.submit(spec, "Show open orders.", command_id="orders-demo")
        print((await engine.drive(run.run_id)).state)

try:
    asyncio.run(main())
finally:
    provider.shutdown()
```

Pass the same `telemetry=` option to `RuntimeBuilder.abuild`, `LocalEngine`,
`TemporalRuntime`, or the Worker-side `TemporalRuntimeBuilder.abuild` /
`abuild_catalog`. Configure the exporter in application code and shut down the
provider after the execution host drains. Prefer a batch processor for remote
export because synchronous processor callbacks run in the invocation path.
Tracing is independent of the versioned Profile and Release, so a replacement
Worker can enable it when resuming an existing Run.
[OpenTelemetry Python TracerProvider and processors](https://opentelemetry-python.readthedocs.io/en/stable/sdk/trace.html)

RELF adds spans for actual calls to the business model, tool executor, and
query-only tool reconciliation. Span attributes carry the backend, operation,
outcome and available hashed Run, Action and attempt keys. Use
`OpenTelemetryTracing.run_key(handle.ref, backend="local")` (or `"temporal"`) to
correlate a Run with its authorized event stream. The adapter emits metadata
only. It excludes raw IDs, Scope values, prompts, arguments, outputs, and
exception text. The hashes are correlation keys, so treat them as pseudonymous
data when exporting.

`returned` describes an adapter call returning. The original events and receipts
record whether RELF accepted its result. `error` records a raised error and
`cancelled` records an interrupted invocation. A failure to annotate or end a
span leaves the business result or exception intact. Approval waiting,
journal evidence reuse, and History replay emit no invocation spans by
themselves.

### Follow traces across approval and recovery

Set `propagate_runs=True` on the host adapter to group several execution
periods in one trace.

```python
tracing = OpenTelemetryTracing(provider.get_tracer("orders"), propagate_runs=True)
```

For Local, pass this adapter to the engine or its builder. The first command
acceptance persists the submission span's `traceparent` with the Run. Each
later drive, including after closing and reopening SQLite, starts a
`relf.run.drive` span in the original trace. A duplicate submit returns the
existing receipt under its original trace. Managed child submissions inherit
the parent's active trace. Runs created before propagation was enabled can
still emit invocation and drive spans.

For Temporal, use an SDK Client with the submission interceptor and enable
propagation on every Worker serving the target task queue. The clients and
Workers can use separate providers and exporters with their own service names.

```python
from temporalio.client import Client

client = await Client.connect(
    address, interceptors=[tracing.temporal_client_interceptor()]
)
# Use this client to construct TemporalEngine.
# Supply tracing as telemetry= on the Worker-side TemporalRuntime or builder.
```

`relf.run.submit` records the Workflow start RPC. The accepted Workflow
Header carries its `traceparent` to Activities and child Workflows. A
replacement Worker restores that Header from History. The Workflow performs
only deterministic Header forwarding. An approval or query from another
request keeps the original execution context. Runs accepted without the
Header can still emit independent invocation spans. For this integration
only the W3C `traceparent` is persisted in SQLite or Temporal History. Vendor
`tracestate` and baggage stay in the originating process.
[Temporal Workflow Interceptor API](https://python.temporal.io/temporalio.worker.WorkflowOutboundInterceptor.html)
[W3C Trace Context](https://www.w3.org/TR/trace-context/)

Submission and drive spans measure those operations. Run state and
completion come from the existing events and receipts. Delegated Coding Runner
calls and auxiliary context, retrieval or memory calls are outside these spans.

## Export runtime metrics

Metrics can be enabled independently of tracing. Use the same `telemetry`
package extra and a host-owned OpenTelemetry SDK.

```python
import asyncio

from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import ConsoleMetricExporter, PeriodicExportingMetricReader

from relf_agent import AgentSpec, OpenTelemetryMetrics, Runtime, RuntimeProfile

reader = PeriodicExportingMetricReader(ConsoleMetricExporter())
provider = MeterProvider(metric_readers=[reader])
metrics = OpenTelemetryMetrics(provider.get_meter("orders"))
profile = RuntimeProfile("orders", "1", {"default": {"adapter": "offline-echo"}})

async def main():
    async with Runtime.from_profile(profile, "orders.sqlite", metrics=metrics) as runtime:
        agent = runtime.create_agent(AgentSpec("orders", "Answer questions about orders."))
        answer = await agent.run("Show open orders.", command_id="orders-metrics-demo")
        print(answer.snapshot.state)

try:
    asyncio.run(main())
finally:
    provider.shutdown()
```

For existing Local engines, pass `metrics=` to `LocalEngine` or
`RuntimeBuilder.build` / `abuild`. The Local facade inherits the engine's meter.
For Temporal, pass `metrics=` to `TemporalRuntime` or `TemporalRuntimeBuilder`
on each Worker for invocation and token meters. Pass `metrics=` to
`Runtime.from_temporal` on the client for wait meters. Each process owns its
provider, exporter and shutdown. [OpenTelemetry Metrics API](https://opentelemetry.io/docs/specs/otel/metrics/api/)

| Meter | Measures | Dimensions in addition to backend |
| --- | --- | --- |
| `relf.invocation.count`, `relf.invocation.duration` | Completed model, tool and query-only reconciliation calls, with duration in seconds | Operation and returned, error or cancelled |
| `relf.model.tokens` | Provider-reported input and output tokens from physical model calls when each count is present | Input or output |
| `relf.run.wait.count`, `relf.run.wait.duration` | SDK observation attempts and their elapsed seconds | Wait reason or error/cancelled, and observed Run state when a snapshot returns |

Metrics labels use a fixed set of values. They exclude prompts, Run and
Action IDs, model names, tool arguments, errors and other provider metadata.
The host SDK can associate standard OpenTelemetry exemplars according to its
configuration.

Polling, approval delays, durable receipt adoption and History replay do not
produce physical invocation measurements. A later physical retry or a
query-only reconciliation call contributes its own measurement. Wait metrics
count each SDK waiter, so two observers can report the same Run state.
Cancelling a waiter leaves the original Run under its execution authority.
Missing provider token counts are omitted. Metrics are best effort. Durable events and usage receipts supply authoritative business and
accounting evidence.

### Sample Run timing and admission capacity

Read one Run with `await run.timing()`. The result includes its current state
and known acceptance and first business terminal timestamps in Unix
nanoseconds. On Local, SQLite writes these times with the Run record. On
Temporal, the Worker uses the deterministic clock at initialization and at the
first terminal transition. Replacement Workers recover the same values from
History. Elapsed time includes approval pauses in both backends. The elapsed
value is unavailable for active Runs, Local records written before the timing
fields existed, Stores without timing evidence, and backwards clock readings.
[Temporal Workflow context API](https://python.temporal.io/temporalio.workflow.html)

A custom Local ExecutionStore can persist the optional `run_timing_v1`
object with the Run. Write integer Unix nanoseconds to `accepted_at_ns`
on acceptance and to `terminal_at_ns` on the first successful terminal
state commit. Use `None` before completion and preserve both fields when
saving the same Run again.

```python
timing = await run.timing()
print(timing.state, timing.elapsed_seconds)

timings = await runtime.sample_run_metrics([run.ref])
capacity = await runtime.root_capacity()
if capacity is not None:
    print(capacity.held_root_runs, capacity.configured_limit)
```

`sample_run_metrics` reads the supplied, authorized RunRefs once each. When
the runtime has a meter, it exports the current size by state, timed terminal
count by state, and maximum completed duration by state as
`relf.run.cohort.count`, `relf.run.cohort.timed_count`, and
`relf.run.cohort.completed_duration.max`. A zero timed count means there is
no measured completed duration for that state. Successive samples replace the
values for this cohort. Use distinct meter-provider resources for independently monitored cohorts. Scope the sample by supplying the Runs to
monitor. Reads across several Runs can observe different revisions.

`root_capacity` reports held root slots for the runtime's Scope and its upper
bound under the original admission policy. The bound is the per-Scope limit
when configured and the deployment's limit otherwise. Available slots can
also depend on total deployment occupancy. Capacity holds can remain after
business completion while physical work settles. The values produce
`relf.run.root_capacity.held` and `relf.run.root_capacity.limit` when a meter
is configured. Unconfigured admission or a Temporal registry that has yet to
be created yields `None`. Both reads leave execution and admission as governed
by the original authorities. [OpenTelemetry Gauge API](https://opentelemetry.io/docs/specs/otel/metrics/api/#gauge)

## Default profile assembly

```python
from relf_agent import RuntimeBuilder, RuntimeProfile

profile = RuntimeProfile(
    "observable",
    "1",
    {
        "default": {
            "adapter": "middleware",
            "config": {
                "provider": {"adapter": "offline-echo"},
                "logging": True,
                "max_bytes": 4_000_000,
            },
        }
    },
    components={
        "tool_executor": {
            "adapter": "middleware-python",
            "config": {"logging": True},
        }
    },
)
with RuntimeBuilder().build(profile, ".ralf/runs.sqlite") as engine:
    pass
```

Middleware profiles wrap one registered synchronous Provider factory. Nested
middleware and nested async factories are refused before database construction.
Other registered synchronous adapters, including model adapters with api_key_env,
can be selected. Custom/async middleware assembly uses explicit registered host
factories with abuild and owned-resource registration. No plugin code is imported
from a profile. Limits allow at most16hooks and256–4000000observation bytes; oversized
after observations produce a diagnostic and preserve the original result.

## Subscribe to persisted events

High-level Agent users can use [`handle.subscribe_events()`](agent-api.md#subscribe-without-assembling-another-engine-adapter)
in maintenance source after `2f1b5b5`, without exposing their underlying Engine.
Local and Temporal handles preserve their original authority checks. This is an
additive convenience over the subscription below, not a new event protocol or
model-delta stream. Original a8 archives retain their earlier API.

Event pages and status data are validated before copying/serializing native
objects. Malformed state values, cyclic data and nested coroutines/locks produce
`ValidationError`; rejected pages do not move the delivered cursor. Invalid nested
objects remain their producer's responsibility. Control and event adoption share
the same finite dataclass JSON traversal, preserving valid nested DTO wire values.

With `follow=True`, `waiting_input` is a valid nonterminal status. A subscription
can remain open while the original Run waits for an answer. Closing the observer
leaves the question and Run unchanged; reconnect with its last consumed cursor to
read the persisted answer and subsequent events, including after an Engine restart.
Submitting the answer and driving the Run remain separate authority operations.

```python
from contextlib import aclosing
from relf_agent import EventCursor, RunEventSubscription, SQLiteRunReader

reader = SQLiteRunReader(".ralf/runs.sqlite", scope=host_scope)
saved_cursor = EventCursor.from_token(saved_token) if saved_token else 0
async with aclosing(
    RunEventSubscription(reader, run_id, after=saved_cursor, page_size=100)
) as events:
    async for record in events:
        consume(record.event)
        save_cursor(record.cursor.token)
```

Use after=0 initially, or EventCursor.from_token(saved_token) when reconnecting.
LocalEngine/SQLiteRunReader/ProfiledEngine supply synchronous reader ports;
TemporalEngine supplies native async ports. The adapter pins Scope, mode and method
bindings before/after reads and before buffered delivery. Scope-bound cursor tokens
encode version/Run/sequence; they are not authentication, encryption or permissions.
Authorized events can contain private business data. Do not publish arbitrary
streams to unauthenticated clients.

This is a pull async iterator with bounded page storage and no producer queue.
Pages cap at1000records/4MiB. Sequence gaps/foreign Runs/malformed pages are refused
before any record from that page is delivered. Cursor advances as records return;
applications persist only successfully consumed cursor tokens. Reusing an older
cursor can redeliver events; delivery and application acknowledgment are separate.
There is no retention/compaction or exactly-once delivery guarantee.

Follow mode continues through approval/reconciliation pauses and drains terminal
Runs, including a second read after terminal status. follow=False reads a snapshot
until an empty page. max_events bounds emissions. poll_interval is0.01–60seconds;
read_timeout is0.001–300seconds per read, not total subscription lifetime. Reader
code is trusted: synchronous ports must finish promptly, and native async ports
must cooperate with cancellation. Timeout does not prove server-side query stop.

Use one consumer/event loop. aclose cancels and joins private reads/wakes idle waits
without cancelling or closing the Engine. If close itself is cancelled, read cleanup
continues shielded and a close retry joins it. Cancelling consumption drains the
outstanding read; timeout and repeated cancellation do not discard its task handle.
Observation never drives a Run; the application owns its drive
Task, execution lease and resource lifecycle.

EventEnvelope.to_sse serializes a fixed ralf.run event name, encoded cursor ID and
one JSON data line. Kind/run ID/data cannot inject extra SSE fields. This is a wire
encoder, not a server or model-token stream.

## Installed CLI and observable starter

```sh
relf init my-observable --template observable
cd my-observable
python -m agent_app
relf-watch-events --db .ralf/runs.sqlite --run-id RUN_ID
relf-watch-events --db .ralf/runs.sqlite --run-id RUN_ID \
  --after-cursor CURSOR_TOKEN --follow --max-events 1000 --sse
```

The twentieth packaged starter uses a deterministic Provider, typed read-only tool,
profile middleware and committed-event NDJSON. It owns/joins its finite drive and
reports paused Runs after draining their already committed events. Repeated command
IDs reuse receipts. model_quality=null; no credentials or paid calls. Existing19
starter files are unchanged. The CLI is read-only, snapshot by default and never
creates a missing database. workspace/principal values come from the trusted host;
CLI errors contain stable codes, while stdout is reserved for authorized events.

Full service/install/upgrade evidence is recorded in the
[review](../architecture/reviews/2026-10-08-middleware-events.md).
