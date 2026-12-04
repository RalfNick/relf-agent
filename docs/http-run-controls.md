# HTTP Run controls

The optional RALF extension `urn:ralf:a2a:run-controls:v1` adds approval,
manual reconciliation and a recovery wakeup to the existing A2A JSON-RPC endpoint.
The original Engine owns Run/Action state, command identity and receipts. The HTTP
layer does not introduce another execution authority or durable command database.
Existing applications keep the extension disabled by default.

## Enable and use

```python
service = LocalA2AService(
    engine=engine,
    inbox=inbox,
    spec=spec,
    authenticate=authenticate,
    url="http://127.0.0.1:8000/rpc",
    enable_run_controls=True,
    enable_run_events=True,
)
```

Use trusted host authentication as in the existing service. Each request checks
the original Scope and Run before calling a control. This does not provide
enterprise identity, resource ACL or a new authorization policy.

```python
task = await client.get_task(task_id)
pending = task["metadata"]["ralf"]["pending"][0]
receipt = await client.approve_task(
    task_id,
    pending["action_id"],
    pending["digest"],
    command_id=saved_approval_command_id,
    approved=True,
)
```

Inspect the original pending Action and digest before approving. Save a stable
command ID with the caller's intended control. A lost HTTP response or host wakeup
failure can occur after the authority accepted that command: retry the same
request and command ID to retrieve the original receipt. Changing its payload is
an idempotency conflict. Poll the original Task for business completion; an applied
control receipt does not mean the Run or external operation has succeeded.
For a Local Task, the status response withdraws ordinary pending approvals
during cancellation. A repeated late approval still returns its original
closed-target receipt.

Manual reconciliation uses an externally verified result:

```python
receipt = await client.reconcile_task(
    task_id,
    original_action_id,
    verified_business_result,
    command_id=saved_reconciliation_command_id,
)
```

The trusted caller must establish that result against the business system. An
HTTP receipt is not evidence of an external write. This route does not expose the
SDK's `query=True` option. A recovery wakeup can let the original Engine invoke an
already registered reconciler; an unqueryable unknown effect remains unresolved
until the existing reconciliation contract is satisfied. It is never blindly
replayed. For a direct Agent, the Action ID can be recovered from the original
`effect_unknown` event (Local) or `action_outcome_unknown` event (Temporal) via
[event pages](http-events.md), or trusted SDK inspection.

### Find the owner of a nested control

On servers that advertise `urn:ralf:a2a:run-control-targets:v1` with
`enable_run_controls=True`, query the root Task after reconnecting and use
the returned `ownerTaskId` for the original command.

```python
pending = await client.get_pending_controls(root_task_id)
approval = next((row for row in pending["controls"] if row["kind"] == "approval"), None)
if approval is not None:
    owner_task = await client.get_task(approval["ownerTaskId"])
    # Present the matching action ID and digest from owner_task in your approval UI.
```

After review, submit `approve_task(approval["ownerTaskId"], approval["actionId"],
approval["targetDigest"], command_id=saved_decision_id, approved=decision)`.
For reconciliation, use `reconcile_task` on the returned owner and Action with
the independently verified business result.

The response contains the root Task ID and an array of targets with `kind`,
`ownerTaskId`, `actionId` and `targetDigest`. The query reads original owned
descendants under the authenticated Scope. A stopping branch withdraws its
approval targets. Unresolved tool effects remain discoverable for manual
reconciliation. Use the owner's original Task for approval details and the
existing user-input extension for clarifications. Native file approvals keep
their live Runtime path. The query is bounded by original tree and response
limits and has no execution or wakeup side effect.

### Inspect parent verification

Set `enable_parent_completion=True` on `A2AApplication` or
`LocalA2AService` to advertise `urn:ralf:a2a:parent-completion:v1` in the
Agent Card. This read extension can be enabled independently of the write
controls. The client uses the same typed inspection as the Local and Temporal SDK.

```python
view = await client.get_parent_completion(task_id)
if view is not None:
    for item in view.revisions:
        print(item.revision, item.phase, item.decision)
```

The `tasks/parentCompletion` method takes `{"id": task_id}` and returns
`{"taskId": task_id, "inspection": summary}`. The caller's authenticated
Scope applies to the original Run. The summary exposes digests and original
Run and evidence IDs. It omits task and candidate payloads, tool arguments
and results, and verifier feedback. For Runs without a policy,
`inspection` is `null`. Configured service audit records the operation
and outcome with the existing hashed task reference. Custom authorities use
the optional `parent_completion(run_id)` reader of the same sync or async mode.
The host's configured response limit still applies to the inspection.

### Read the original failure trace

Set `enable_failure_trace=True` on `A2AApplication` or `LocalA2AService`
to advertise `urn:ralf:a2a:failure-trace:v1` in the Agent Card. The option
is independent of write controls and event streaming. Use the saved Task ID
after reconnecting.

```python
trace = await client.get_failure_trace(task_id)
for failure in trace["failures"]:
    print(failure["path"], failure["code"], failure.get("nodeId"), failure.get("stage"))
```

`tasks/failureTrace` accepts `{"id": task_id}` and returns `taskId` and a
`failures` array. A failed root appears first. Its recorded failed branches
follow with their original Task ID, parent path, member and call ID. An approval
refusal includes the original rejected Action IDs. A node input failure includes
`nodeId` and `stage`. A Task that has not failed returns an empty array.

The authenticated Scope applies to every observed Run. The host verifies original
parent ownership before reading a child and returns a metadata-only projection.
The route does not resume execution or consume a command identity. It applies
the host's response byte limit and the native trace bounds of 4,096 Runs and
16 levels. For replaceable authorities, `diagnostics(run_id)` must use the
registered control mode. A custom authority with child Runs needs an original
`parent_run_id(run_id)` reader unless it provides validated Temporal child
evidence. Audit uses the existing hashed Task reference.

### Read Workflow progress

Set `enable_workflow_progress=True` on `A2AApplication` or `LocalA2AService`.
The Agent Card advertises the optional RELF extension
`urn:ralf:a2a:workflow-progress:v1`.

```python
progress = await client.get_workflow_progress(saved_task_id)
if progress is not None:
    for node in progress.nodes:
        print(node.node_id, node.state, node.selected_dependencies, node.owner_run_id)
```

The view matches [SDK Workflow progress](static-workflows.md#重连后查看图节点进度)
for static graphs and the current adopted dynamic DAG. Use the Task ID of a
nested graph to observe that graph. The response contains node and dependency
metadata. Tool arguments, model messages, raw results and receipts remain in the
original diagnostics path. A valid Task without an adopted graph returns
`null`.

The host reads the original Run under the authenticated Scope, applies its
response byte limit and uses the same redacted audit as other read operations.
Local and Temporal use their compact progress reader. A replaceable authority
can implement `workflow_progress(run_id)` in its registered control mode.
Continue to use the original control endpoints for approvals and replies.

### Read the checkpoint for a node adoption

Set `enable_node_checkpoints=True` on `A2AApplication` or `LocalA2AService`.
The Agent Card advertises the optional RELF extension
`urn:ralf:a2a:node-checkpoint:v1`.

```python
checkpoint = await client.get_node_checkpoint(task_id, "validate")
dynamic = await client.get_node_checkpoint(task_id, "step-0", plan_revision=0)
```

Use the ID of the Run that owns the graph. For a dynamic DAG, pass the plan
revision from the original node transition, including when it was superseded.
Omit the revision for static graphs. The client validates the response against
the requested Task, node and revision, and returns a
[`WorkflowNodeCheckpoint`](static-workflows.md#读取节点当时的状态).

The response contains the adopted transitions, dependency choices, result
digests and any declared shared graph state at that adoption. Enable the route
only for Scopes allowed to see that state. The service applies its existing
response byte limit to the entire checkpoint. A node without a retained
adoption returns RPC code `-32001`. Local and Temporal read their original
authority. A replaceable authority can implement
`node_checkpoint(run_id, node_id, *, plan_revision)` in its registered control
mode. Reads do not wake the Run or change its budget or history.

### Inspect and patch an adopted dynamic DAG

Configure `A2AApplication` or `LocalA2AService` with `enable_plan_revision=True`
for plan reads and `enable_plan_patches=True` for edits. Both default to `False`
and can be enabled independently. The Agent Card advertises the selections as
`read` and `patch` under the RELF extension `urn:ralf:a2a:workflow-plan:v1`.

```python
revision = await client.get_plan_revision(task_id)
receipt = await client.patch_plan(
    task_id,
    proposal,  # A DAGProposal with the full proposed plan
    expected_plan_revision=revision.revision,
    command_id="edit-order-1",
)
```

Omit `revision` to read the current adopted plan. That call returns `None` until
adoption. Pass a non-negative integer to read a specific retained revision. The
response carries original node IDs, dependencies and digests. Use the Task ID
of the dynamic DAG owner, including for a DAG nested under another Run.

Edits use the original Run and the same expected-revision check as
[`AgentRun.patch_plan`](dynamic-dag.md#在动态-dag-中接收人工回答并修订计划).
The existing authority verifies the plan and preserves dispatched nodes, pending
controls and committed effects. If the response is lost, resend the same Task ID,
proposal, expected revision and command ID to recover the original durable receipt.
A fresh command with a stale revision or a reused command ID with different
parameters is rejected. The host authenticates each request and routes it to the
original Scope. Audit records use hashed Task and command references.

## Wire contract and recovery responsibility

| JSON-RPC method | Exact parameters | Result |
| --- | --- | --- |
| `tasks/approve` | `id`, `actionId`, `targetDigest`, `commandId`; optional boolean `approved` (default true) | Original durable command receipt envelope |
| `tasks/reconcile` | `id`, `actionId`, `result`, `commandId` | Original durable command receipt envelope |
| `tasks/resume` | `id` | Original Task snapshot with a non-durable recovery hint |
| `tasks/pendingControls` | `id` | Read-only `ralf.control-targets` envelope with `taskId` and `controls` |
| `tasks/parentCompletion` | `id` | Scoped `taskId` and a read-only `inspection` or `null` |
| `tasks/workflowProgress` | `id` | Scoped `taskId` and a read-only `progress` or `null` |
| `tasks/nodeCheckpoint` | `id`, `nodeId` and optional non-negative integer `planRevision` | Scoped `taskId` and the retained adoption checkpoint |
| `tasks/planRevision` | `id`; optional integer `revision` | Scoped `taskId` and a typed plan `revision` or `null` for no current plan |
| `tasks/patchPlan` | `id`, `commandId`, `expectedPlanRevision`, `proposal` | Original durable plan patch receipt envelope |

Receipt envelopes contain `kind="ralf.control-receipt"`, `taskId` and `receipt`.
The latter retains the original `command_id`, `run_id`, `kind`, `record_state`,
`apply_state` and `outcome`. The client validates their identities and durable
recording before returning. A pending or rejected receipt retains its authority's
meaning. These methods are a RALF extension, not additional standard A2A methods.

```python
task = await client.resume_task(task_id)
assert task["metadata"]["ralf"]["recoveryHint"] == {
    "accepted": True, "durable": False,
}
```

Resume has no command ID or durable acceptance guarantee. It asks the trusted host
to wake the existing Run; the original execution authority determines what can
progress. It does not itself clear an unknown effect, prove handler termination or
confirm business success. Repeated hints may be coalesced by the host.

`LocalA2AService` wires this hint to its existing managed root dispatcher, including
paused recovery states and cancellation cleanup. It tracks the actual drives and
retains its existing owned shutdown responsibility. A borrowed `A2AApplication`
requires an explicit native async `recovery_wakeup(scope, run_id)` callback that
finishes to `None`; without one, resume returns unsupported (`-32004`). Such a host
must retain its Engine/Worker lifecycle. For example, a Temporal host can await its
existing `engine.drive(run_id, wait_seconds=0)` inside this callback and return
`None`; this is an integration contract, not a new live Temporal acceptance result.
The original optional approval/reconciliation ports must match the authority's
sync or native async mode. Legacy required ports remain unchanged.

An owned Local service rejects requests once shutdown starts (503), joins its
managed work and closes owned resources according to its existing contract.
A borrowed application does not close the host's Engine or clients. HTTP disconnect
or observation timeout must not be interpreted as a business cancellation or
proof that a submitted control did not apply. Recover the original receipt using
the same identity; use explicit existing cancellation for business cancellation.

## Verified scope and remaining work

The local candidate is
`dist/p3-controls-20261016/ralf_agent-0.1.0.dev120-py3-none-any.whl`, with
`verification.json` and `SHA256SUMS` alongside it. The original basic SDK artifact
and the earlier event-only candidate remain unchanged. See the
[acceptance record](../architecture/reviews/2026-10-16-http-run-controls.md).

Local SQLite evidence covers concurrent duplicates, lost wakeup replies, an
unknown write, original query-based recovery, restart, real HTTP processes and
owned shutdown with no active drives or handler threads. Native async adapter
tests use a real Local authority, not a live Temporal service. These controls do
not consume Inbox entries, so an Inbox at capacity does not block them. The
execution authority's full cumulative command-capacity requirement remains open.
Later candidates added original public Temporal recovery protection and replaced
only synchronous root reservation transport with original Registry Signal/Query.
The original raw Update2000 failure remains historical evidence; the new selected
ordinary public2 probe reached4096 records and completed original tree cancellation
and retirement. The [manual protection increment](../architecture/reviews/2026-10-16-temporal-manual-recovery.md)
also verified one root Tool's manual evidence while actual thread end and effect
ACK independently retained quota. These are narrow SDK service cases, with their
own immutable packages and declared concurrency; they do not guarantee every
Update/History lifecycle, native or default scoped capacity recovery.

A later [default scoped cancellation repair](../architecture/reviews/2026-10-16-temporal-scoped-cancellation.md)
verified first cancellation after4096 normal reservations and exact old Worker
compatibility. It covers a zero-dispatch SDK case. The subsequent
[scoped mechanical recovery increment](../architecture/reviews/2026-10-16-temporal-scoped-drive.md)
also verified one repeatable drive identity recovering an original Session graph
save after two inspection failures at capacity. The [scoped manual increment](../architecture/reviews/2026-10-16-temporal-scoped-manual-recovery.md)
verifies one original graph-child ordinary Tool confirmation at4096 records,
repeated epoch-bound receipt and independent end-debt retention across Worker
restart. Old unsafe no-marker unknowns gain no allowance; native/other
Update/History lifecycle gates remain open. These SDK cases do not extend the
HTTP/PG case matrix below.

The [original Run transport repair](../architecture/reviews/2026-10-16-temporal-run-command-capacity.md)
subsequently verified necessary SDK cancel/drive/manual reconciliation transport
through the same Run's Signal/Query. Native and graph parent/child retain cancel
after2,000 distinct Updates; full handlers, immutable receipts and original History
remain authoritative. Old Worker compatibility uses positively discovered Updates
and retains that old limit. Other command/native/Registry/Session/History gates
remain open. These are separate SDK tests, not a renewed HTTP/PG matrix.

The subsequent [scoped manual proof transport](../architecture/reviews/2026-10-16-temporal-scoped-manual-transport.md)
verified the original Registry's async proof after4,096 identities and2,000 SDK
Updates. It reuses the full original verifier/commit and keeps actual handler end
independent. Old manual-capable Worker compatibility uses exact original
configuration and its old Update path. End ACK/native/Session/other Registry and
History lifecycle gates remain open; these SDK cases do not renew HTTP/PG coverage.

The current installation evidence for the borrowed Temporal HTTP host is recorded
in [HTTP/Temporal/PG acceptance](../architecture/reviews/2026-10-16-http-temporal-acceptance.md).
It uses existing `A2AApplication`, `TemporalEngine`, PostgreSQL EffectJournal and
a persistent SQLite Inbox. The host owns its HTTP server, borrowed facade and
Inbox lifecycle; the original Worker owns all business progression. Close host
resources **inside lifespan shutdown before acknowledging it**. Uvicorn can
re-raise a captured termination signal before `serve()` returns; a finalizer only
after that call does not establish graceful resource closure.

Existing native async assembly can be exposed without another execution engine:

```python
async def wake_original(scope, run_id):
    # engine is the original facade, bound to this trusted Scope and release.
    await engine.drive(run_id, wait_seconds=0)

application = A2AApplication(
    engine_for_scope=lambda scope: engine,
    spec=spec,
    inbox=persistent_inbox,
    authenticate=authenticate,
    url="http://127.0.0.1:8000/rpc",
    enable_run_controls=True,
    enable_run_events=True,
    recovery_wakeup=wake_original,
)
```

`A2AApplication` borrows these objects; its default lifespan does not close them.
Use the original host's shutdown ownership; stopping this observer facade must
not stop an independently owned Temporal Worker or cancel its business Run.
Restart with the same authority/release/Scope, persistent Inbox and original
command IDs. Keep matching immutable Workers for selected historical Histories.

Standard `tasks/cancel` returns a Task, while the approval/reconciliation extension
returns command receipts. Cancelling an already terminal Task keeps the existing
`-32002` refusal; its native original command receipt remains available through
the SDK. No new cancellation retry semantics are implied by the HTTP extension.

Full P3-3 still requires remaining cumulative-capacity and selected service gates.
P3-2/S2 and its original360-second gate remain open; this acceptance adds no new
Engine, Temporal execution protocol or enterprise identity.


The [original execution-end transport repair](../architecture/reviews/2026-10-16-temporal-execution-end-capacity.md)
protects four existing end handlers independently of the Run's Update count.
An accepted cancel or recorded physical end still does not prove deployment
closure: a later effect-ACK Activity may be blocked on its original begin record
at the same capacity limit. Keep its Owner and original evidence; do not treat
HTTP success, Run quiescence or server shutdown as a retirement acknowledgement.


The subsequent [public begin/seal repair](../architecture/reviews/2026-10-16-temporal-deployment-lifecycle-capacity.md)
closes the reproduced ordinary-public2 effect-ACK/retirement path at2,000 original
Run Updates. Original exclusive calls, end evidence, seal and Registry retirement
are still independently required. Invalid accepted ACKs retain the original Owner;
HTTP success or observer timeout cannot clear them. Other service/capacity
combinations remain governed by the frozen matrix and are not implied by this SDK
subgate.

## Discover human controls across a Run tree

Enable both `enable_user_input=True` and `enable_run_controls=True` on
`LocalA2AService` or `A2AApplication`. The Agent Card then advertises
`urn:ralf:a2a:run-interaction:v1`. A client can discover questions,
approvals and tool reconciliations from the original root Task in one request.

```python
observation = await client.wait_for_control(
    root_task_id, scope=authenticated_scope, wait_timeout=15
)
for target in observation.interaction["controls"]:
    if target["kind"] == "input":
        request = target["request"]
        value, command_id = await ask_user(request["prompt"], request["reply_schema"])
        await client.send_input(
            target["ownerTaskId"], request["pending_id"], request["target_digest"],
            value, command_id=command_id,
            expected_state_revision=target["ownerStateRevision"],
        )
    else:
        show_for_review(target)
```

Dispatch explicit approvals and reconciliations through `approve_task()` and
`reconcile_task()` with each item's `ownerTaskId` and original Action identity.
An approval target contains its Action ID and digest. Owners can be the root
Task or a child Task. Use the displayed input revision only with its matching
owner. Preserve the intended control and its command ID for replay after reconnect.

Call `get_interaction(root_task_id, scope=authenticated_scope)` for one read.
The client polls that endpoint for `wait_for_control()`. It returns
`control_available`, `state_reached`, or `observation_timeout` alongside the
last available view. A zero wait performs one observation. The first observation
uses the configured per-request timeout. Subsequent polls share the remaining
wait time. Cancelling the wait stops polling. Explicit Task commands control
business execution.

On the wire, `tasks/interaction` accepts only `{"id": task_id}`. The result
contains `kind="ralf.run-interaction"`, `taskId`, `scope`, the native `state`,
`stateRevision`, and at most 4096 `controls`. Action targets carry
`kind`, `ownerTaskId`, `actionId`, and `targetDigest`. An input target carries
`kind="input"`, `ownerTaskId`, `ownerStateRevision`, and the original
`PendingInput` under `request`. The host verifies child ownership and the
client validates every target before returning the view.

The view reads each owner in turn. A concurrent decision can make a target stale.
The command receipt determines what the original authority applied. The service
withdraws pending questions and approvals after root cancellation starts, and
continues to report unresolved tool effects that can require reconciliation.
Existing HTTP size limits, authentication and redacted audit apply. The route
covers ordinary Run input, approval and reconciliation. Use the existing
Coding-specific contract for native file approvals.
