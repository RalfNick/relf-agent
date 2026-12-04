# Local Agent API

Use Agent for a standalone model/tool application, or share one Runtime between
Agents. AgentHarness fixes capability declarations and delegates execution to
LocalEngine; Harness remains a pure decision policy. Waiting observes committed
state, and closing retains the existing execution/resource ownership rules.

Start with the example below, then add [durable Sessions](session-api.md) or
existing Workflow definitions when needed. Temporal has its own [entry guide](temporal-agent-api.md).
Current implementation and acceptance boundaries are listed [separately](implementation-status.md).

## Standalone Agent

Provide an explicit model and trusted tools; no credential discovery or paid calls
occur during construction. Native Providers follow the [model guide](model-adapters.md).

Only `definition=None` selects the convenience default from `name`, `instructions`
and the registered tool names. An explicitly supplied invalid definition, including
an empty string, container, number or boolean, raises `ValidationError`; it is not
replaced by a default Agent. Valid specification objects retain their declared
identity even if their Python boolean value is false. The standalone constructor
validates this before creating its database, and a rejected shared entry leaves
the existing Runtime open. These checks are a8 maintenance source changes; the
original a8 archives retain their original behavior.

For nonempty tools, pass a `ToolRegistry` and declare each function's `effect`
through `register_function` or `registry.tool`. A bare function list has no effect
metadata and is refused before database creation; decorating a function does not
attach its Registry's declaration to a separate list. Omitted tools or an empty
list/tuple create an empty Registry. The Agent never infers that a function is read-only.

```python
from relf_agent import Agent, ToolRegistry

tools = ToolRegistry()


def lookup(order_id: str) -> dict:
    return {"order_id": order_id, "status": "ready"}


tools.register_function(lookup, effect="read_only")

# model is your explicitly configured Provider; db_path is your execution database.
async with Agent(model=model, tools=tools, db_path=".ralf/runs.sqlite") as agent:
    observed = await agent.run("Look up order 123", command_id="order-123")
    print(observed.snapshot.state, observed.snapshot.result)
```

`command_id` is required. `run` is submit+wait; result is a WaitResult, whose
snapshot remains authoritative business state. Waiting approvals/reconciliation
are successful observations, not successful business outcomes.

## Shared Runtime and existing definitions

```python
from relf_agent import AgentHarness, AgentSpec, Runtime

async with Runtime(local_engine, owned=False) as runtime:
    agent = runtime.create_agent(AgentHarness(AgentSpec("research", "Research the task")))
    handle = await agent.submit("Question", command_id="research-1")
    observed = await handle.wait(wait_timeout=5)
    await agent.aclose()  # Only closes this entry; Runtime and handle remain usable.
    print(await handle.status())
```

`owned=False` is the default for injected LocalEngine/RuntimeInstance. Runtime owns
its hosted tasks, drains them, and leaves borrowed Engine/resources open. Explicit
owned=True closes the injected authority after draining. Standalone Agent owns
its created Runtime. Keep a shared Runtime open for all its borrowed Agents.

Existing AgentDefinition/BoundDefinition, sequence, Graph/parallel, Team and
Dynamic/nested specifications are accepted without rewriting legacy requests.
Per-Agent bindings and actual limits remain with the authority. Runtime supports
`from_profile(profile, path, builder=..., scope=trusted_scope)` and `await afrom_profile(...)`; the latter
preserves existing loop-bound async factories and owned cleanup.
Scope comes from the trusted host; omitting it preserves the builder's local default.

`runtime.capabilities` describes optional hosting and Session extensions without
creating resources. A basic custom ExecutionStore can host Runs without durable
Sessions: `shared_sessions`/`durable_turns` are false, Session definition lists are
empty, and `session_storage` is None. A synchronous admission factory enables the
base Session declaration; advanced combinations still require their existing
version gates. Capability discovery does not replace admission-time validation.

### Validate Agent input

Set `AgentSpec(input_schema=...)` to check the task as JSON before Model or Tool
dispatch. The same field is available in JSON and TOML Agent declarations.

```python
spec = AgentSpec(
    "ticket_triage",
    "Classify the supplied ticket.",
    input_schema={
        "type": "object",
        "properties": {"ticket_id": {"type": "string"}},
        "required": ["ticket_id"],
        "additionalProperties": False,
    },
)

handle = await runtime.create_agent(spec).submit(
    {"ticket_id": "INC-42"}, command_id="triage-42"
)
```

Local and Temporal validate an Agent's root submission and each Session Turn. A
rejected submission raises `ValidationError` before creating a Run or Turn.
Submit a corrected input using the same command ID. The first step of a sequential
Workflow checks the submitted input. Later steps check the previous result before
the next step dispatches. Static graph Agents check the resolved input alongside
any `GraphNode(input_schema=...)`. In a Team or dynamic plan, the declared Agent
validates the input provided by orchestration.

Schema validation supports local JSON Schema references and checks the original
business value. With `VisionInput`, this is the prompt string. Omitting the
schema keeps the legacy definition encoding. Use `spec.to_dict()` to export the
canonical Agent fields for configuration or comparison.

## Wait, controls and reconnect

- Runtime `close_timeout`, close overrides and handle `wait_timeout` use the
  same finite, non-negative seconds contract. Booleans, non-numbers, NaN/inf,
  negative values and integers too large for finite seconds raise ValidationError,
  including the Temporal client facade. Invalid waits do not cancel the Run;
  invalid close overrides do not start cleanup. This correction belongs to the
  [current local candidate](current-delivery.md), not the original a8 archives.
- `Agent.run` and both Local/Temporal Session `run` entries validate
  `wait_timeout` and `terminal_only` before submission. An invalid observation
  option creates no Run/Turn, command receipt or budget reservation and dispatches
  no model or tool. A valid retry may reuse that unaccepted command ID. This does
  not change observation cancellation for already accepted work.
- wait/status/attach only read committed facts. Timeout returns
  observation_timeout; cancelling their await propagates CancelledError and does
  not cancel business execution. terminal_only=True waits through human pauses.
- submit/resume and explicit controls wake the hosted authority. A failed host
  reports ExecutionHostFailed on both root and child waits, retaining the original Run; fix the original
  component and explicitly resume. Queries never choose a new model/release.
  Failed hosts take precedence over nonterminal pause/control wait results; a
  committed terminal snapshot remains observable. Restoring a transient storage
  fault alone does not restart a failed deadline observer: explicitly resume.
- status/events/diagnostics expose durable evidence; they do not create new work.
- `await handle.pending()` discovers original approval/reconciliation owners,
  including nested children. Attach that returned RunRef to apply the control;
  the original root is then woken, without independently dispatching its child.
- `await handle.wait_for_control(wait_timeout=30)` waits for an actionable
  approval, user input, or tool reconciliation, or for a terminal snapshot.
  Its `ControlWaitResult.controls` carries the same control dictionaries and
  original owner references as `pending()`. A parked parent can briefly retain
  an older pause after the child accepts a command. This wait keeps observing
  until it sees a control on its original owner or reaches the observation
  deadline. A running parent can already have an actionable child control.
  During an active Local Run, a pending effect stays visible through `pending()`.
  The control wait keeps observing while the original Run checks that effect and
  reports reconciliation if it reaches a pause that needs operator evidence.
- approve/cancel/reconcile require stable command_id and return original receipts.

```python
observed = await handle.wait_for_control(wait_timeout=30)
for item in observed.controls:
    if item["kind"] == "approval":
        owner = await runtime.aattach(RunRef.from_dict(item["ref"]))
        # Pass this original action ID and digest to your approval UI.
        await present_approval(owner, item["action_id"], item["digest"])
```

`wait_reason` is `control_available`, `state_reached` for a terminal snapshot,
or `observation_timeout`. Controls are empty for terminal and timeout results.
Local observes immediately with a zero timeout. Temporal uses the latest
validated snapshot with zero timeout and needs a positive timeout to query
control owners. Controls can be resolved by another client after observation;
commands still validate the original control and use a stable command ID.
Discovery hides approvals and input requests beneath a stopping or terminal Run
in the observed tree. The Actions remain in diagnostics, and `pending()` can
still report auxiliary or late tool reconciliation evidence. Cancelling this
wait or timing out only stops observation.

Owned Agent close arguments and cleanup origin are checked before detaching its
entry. A preflight rejection leaves it open; after actual shutdown begins, the
entry stops accepting work even if the close wait fails or is cancelled. Retry
the original close to finish retained work/resources. A borrowed Agent still only
detaches its own entry, and an already-closed Runtime keeps its idempotent close
behavior. Context exit preserves an original application error when close
preflight also fails. These boundaries belong to the current maintenance
candidate; historical wheels retain their original behavior.

### Inspect a failed Run after reconnecting

`await handle.failure_trace()` returns immutable `RunFailure` records from the
original Local or Temporal authority. The first record is the failed Run.
For child failures, descendant records include the member alias, call ID,
RunRef and Run ID path. A refused approval records the original action IDs.
For node input validation errors, `node_id` identifies the node and `stage`
identifies the failure as `binding` or `schema`. These fields are optional
in both the object and its `to_dict()` representation.

```python
handle = await runtime.aattach(saved_ref)
for failure in await handle.failure_trace():
    print(failure.path, failure.member, failure.node_id, failure.stage, failure.code)
    # failure.ref can be attached in the same Runtime for full diagnostics.
```

A Run in any other state returns an empty tuple. When the parent recorded
the triggering child identity, the trace follows that child. Older Local
records with only a grouped error show the recorded failed children, or
cancelled children when there are no failed ones. The view reads up to 4,096
Run references across 16 levels and checks original child ownership. It exposes
error codes and identifiers. Payloads, tool results and full Action evidence
are available through the original authorized diagnostic endpoints.

The same node input detail appears in the Run's `snapshot.error["node_input"]`,
the terminal failure event, and the Local CLI `inspect` report. The error
contains only the node ID and stage. A failure recorded before this feature
may only have a code.

For HTTP clients, a host can enable the optional
[A2A failure trace](http-run-controls.md#read-the-original-failure-trace).

### Inspect a parent's verification revisions

After attaching the original Run, call `await handle.parent_completion()`.
The Local and Temporal handles return the same `ParentCompletionInspection`
type with a Run state revision, policy, phase, adopted decision, evidence IDs,
and the original verifier Run identity when present. A Run without a parent
completion policy returns `None`. Temporal Workers serving the new query
can read original histories. [Parent completion guide](parent-completion.md#查看验证阶段和裁决)

### Inspect graph progress after reconnecting

Use `await handle.workflow_progress()` to read the adopted nodes of a static graph
or dynamic DAG. The typed view includes original node owners, selected dependencies
and the parent revision. It uses the attached Run's Scope and release. See the
[workflow progress guide](static-workflows.md#重连后查看图节点进度) for node and control semantics.

### Subscribe without assembling another Engine adapter

The maintenance source after `2f1b5b5` adds `handle.subscribe_events()`, also
available on Temporal handles. Original a8 archives do not contain this method.
It returns the existing closable `RunEventSubscription` over this fixed RunRef:

```python
from contextlib import aclosing
from relf_agent import EventCursor

# handle is the result of await agent.submit(...), or an attached original RunRef.
async with aclosing(handle.subscribe_events(page_size=100)) as events:
    async for record in events:
        print(record.event.kind, record.event.data)
        last_delivered_cursor = record.cursor.token

# Reconnect in the original Runtime, or attach the RunRef after reopening it.
async with aclosing(handle.subscribe_events(
    after=EventCursor.from_token(last_delivered_cursor), follow=False
)) as remaining:
    records = [record async for record in remaining]
```

`follow=True` waits for future committed events, including through approval/input
pauses, until terminal state and its final page. Use `follow=False` to read only
available history, or `max_events` for a bounded number of delivered records.
Options `after`, `page_size`, `poll_interval`, `read_timeout` and `max_events` have
the same limits as [the original subscription](middleware-and-events.md#subscribe-to-persisted-events).
For an overall observation deadline, wrap consumption in `asyncio.timeout(...)`
and keep `aclosing`: `read_timeout` limits an individual source read.

Only delivered records advance the cursor; prefetched records can be replayed
after reconnection. Closing or cancelling the subscription stops observation,
leaves the Runtime/Engine/Worker borrowed and does not cancel business work.
`attach` and subscriptions do not resume a parked Run: use the original explicit
resume/approval/input controls when needed. Runtime closure also refuses buffered
delivery. Cursors from another Scope or Run are rejected. Event-source malformed
states or non-finite/native/cyclic data raise `ValidationError` without advancing
the delivered cursor; repair the source and create a new subscription from it.

These are persisted Run events. Model token/reasoning deltas, live tool-output
chunks and streaming Workflow channels remain separate capabilities.

维护源码新增 [`handle.stream_updates()`](agent-stream-updates.md)：在显式选择
StreamUpdatePolicy／StreamedModelProvider 后统一投影模型文本、异步工具 JSON 进度和原事实。
它复用上述订阅、游标和取消边界；原 a8 包没有此入口，reasoning／stdout／节点数据流仍未交付。

从同一个订阅观察根 Run 和已登记子 Run 时，使用 `handle.stream_tree_updates()`。
每条事件包含来源路径和可持久化的运行树游标。[用法与重连规则](agent-stream-updates.md#观察运行树)

```python
from relf_agent import RunRef
from relf_agent.types import digest

# Apply only decisions that the caller has explicitly reviewed and approved.
for item in await handle.pending():
    owner = runtime.attach(RunRef.from_dict(item["ref"]))
    if item["kind"] == "approval":
        approval_id = "approve:" + digest(
            {
                "run_id": owner.ref.run_id,
                "action_id": item["action_id"],
                "target_digest": item["digest"],
                "approved": True,
            }
        )
        await owner.approve(item["action_id"], item["digest"], command_id=approval_id)
```

Control command IDs are deduplicated across the trusted Scope. Use a distinct,
stable ID for each decision; retrying that same decision uses the same ID.
A fixed ID such as `approve-1` cannot approve different actions or later Turns:
the original receipt belongs to its original Run/action/digest/decision.

RunRef.to_dict/from_dict serializes Scope, original release digest, run_id and an
opaque authority locator, without clients or credentials. The default locator
hashes the execution Store's stable backend identity; custom stores need a trusted
stable opaque locator. File/authority movement is an explicit migration, not a
silent alias change. Reference validation is routing/access checking, not identity
authentication; trusted host Scope remains the current security boundary.

After closing, live handles raise RuntimeClosed. Open a new Runtime using the
original code/components/database, attach(ref), then explicitly resume or apply a
control. attach alone does not restart old queued/paused work.

## Patch pending DAG nodes after reconnecting

Read `await run.plan_revision()` and submit a typed `DAGProposal` with
`await run.patch_plan(proposal, expected_plan_revision=revision.revision, command_id=...)`.
The attached Run keeps its original Scope and Release. A stale revision or a
change to an already dispatched node raises `ValidationError`. Repeat an accepted
command with the same proposal and original expected revision to retrieve its
receipt, including after the Run completes. [Working example](dynamic-dag.md#在动态-dag-中接收人工回答并修订计划)

## Closing and limitations

Default drain blocks new accepts, waits hosted tasks and real managed threads,
and parks stable approval/unknown-effect responsibilities with their RunRefs.
When a Local Team or nested Workflow reports `outcome_unknown`, drain can
park its original root if an actual child is waiting for an actionable tool
reconciliation and the tree has stopped executing. Reopen the same store and
attach the returned root to inspect or resume it. The original effect, held
credits, and child control remain in the authority.
The CloseReport is available as runtime.close_report or returned by aclose.
Terminal Run state alone does not imply unknown writes have been resolved.

close_timeout defaults30 seconds; timeout raises CloseIncomplete with a report,
keeping the shutdown task/resources and necessary ownership. A cancelled close
wait also leaves cleanup running. Retry await runtime.aclose; store/client closing
failures remain retryable. Body errors remain primary, with closing failure noted
and chained. Pending approval is not automatically rejected. Explicit
close_policy='cancel' applies stable cancellation only to managed Runs, waiting
actual completion before releasing resources. Cancellation is not remote rollback.

One Runtime uses one hosting event loop. Existing async resource creation-loop affinity is checked before accepting intent or binding the facade; a wrong-loop call leaves owner-loop recovery available. Close it before stopping that loop.
Actual process/loop exit does not promise continuing Local work; durable accepted
intent can be explicitly recovered. Runtime task indexes contain active/paused/
failed-host responsibilities, not an unbounded completed-Run history.

The Local stateless submit entry refuses shared `session_id`, queue and handoff.
It accepts caller `deadline_at` when the Store declares the required capability;
see [Local execution policy](local-execution-policy.md). A wait timeout ends
observation only. [Local Session Turns](session-api.md#set-a-business-deadline-for-a-turn)
accept `deadline_at` through `session.submit()` and `session.run()`. Scoped
Temporal Agent, sequence and registered composite Runs support
[the same caller input](temporal-agent-api.md#set-an-absolute-business-deadline).

Use explicit [Sessions](session-api.md) for durable Turn coordination; private
per-Run legacy Session storage does not provide it. Selected remote data and
[Temporal Sessions](temporal-sessions.md), recommended Local context/memory/RAG
combinations and environment bindings have shipped within their declared scopes.
See the [current capability list](remaining-work.md) for the remaining H2–H4
work. Default polling and Run events do not provide node streaming dataflow or
hosted SSE; CLI retains its documented command entry.
