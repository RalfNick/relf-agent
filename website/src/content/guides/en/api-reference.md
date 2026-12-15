---
title: API & CLI reference
description: Look up Agent, Session and CLI calls and compare how Local and Temporal handle waits, controls and shutdown.
locale: en
slug: api-reference
sources: [docs/api-reference.md, docs/agent-api.md, docs/session-api.md, docs/user-input.md, docs/sdk-model-tools.md, docs/recovery-guide.md, docs/runtime-assembly.md, docs/getting-started.md, docs/agent-stream-updates.md, docs/managed-async-nodes.md, docs/temporal-managed-nodes.md, docs/node-adapter-contracts.md, docs/http-tools.md, docs/fan-out-workflows.md, docs/bounded-loop-workflows.md, docs/close-diagnostics.md, docs/static-workflows.md, docs/http-run-controls.md, docs/temporal-agent-api.md]
---

These are the common SDK and CLI entry points in a22. Start with the [application tutorial](/en/docs/app-tutorial/) for a complete program, or [models and tools](/en/docs/models-tools/) for provider setup. Backend-specific contracts are linked in [operations](/en/docs/operations/).

## Definitions and runnable entries

Import these names from `relf_agent`.

| Entry | Common signature or defaults | Meaning |
| --- | --- | --- |
| `AgentSpec` | `AgentSpec(name, instructions, tools=(), provider="default", version="1", max_decisions=8, max_context_chars=32000, model_credits=1, output_schema=None)` | Immutable declaration. Tool names must be registered with the host. It has no `run` or `open_session` method. |
| `Agent` | `Agent(*, model, tools=(), name="assistant", instructions="Answer the request", db_path=".ralf/runs.sqlite", definition=None, stream_updates=None)` | Standalone async facade, with an explicitly supplied Provider. Creates and owns its Runtime. |
| `Agent` with shared host | `Agent(runtime=runtime, definition=spec)` or `runtime.create_agent(spec)` | Borrows an existing Runtime and its fixed components. Do not also supply `model` or `tools`. |
| `Runtime` | `Runtime(engine, *, owned=False, authority_locator=None, close_timeout=30, close_policy="drain")` | Hosts Local execution on one event loop. Injected engine is borrowed by default. |
| `LocalEngine` | `LocalEngine(store, providers=..., tools=..., ...)` | Lower level execution authority. Its `submit` records intent; the caller explicitly drives it. |
| `ToolRegistry` | `tools.tool(effect="read_only", ...)` / `tools.register_function(function, effect=..., ...)` | Registers a Python function and supported inferred argument schema. Explicit effect and host authorization still apply. |
| `ModelProvider` | finite `identity` dict; `async complete(messages, tools) -> ModelResponse` | A structural protocol: no inheritance is required. Provider proposes output or `ToolCall`; the engine authorizes and executes tools. |

Keep declarations named `spec` and runnable facades named `agent`. Changing the submitted declaration, such as `output_schema`, changes the request digest. Tool and Provider registration identities are fixed in the accepted release; use changed components for new tasks and retain original components to recover old Runs.

`Runtime.from_profile(profile, db_path, *, builder=None, scope=None, ...)` owns the built assembly. `await Runtime.afrom_profile(...)` supports asynchronous factories. [Runtime assembly details (Chinese)](repo:docs/runtime-assembly.md) describe component registration; the [English Local Agent contract](repo:docs/agent-api.md) covers hosting and shutdown.

Nonempty standalone Agent tools must be a `ToolRegistry` with explicit effect declarations. `tools=[function]` carries no registry metadata and is refused before database creation. Only `definition=None` selects the convenience definition; invalid explicit strings, containers or booleans are rejected rather than silently replaced with a default Agent.

## Submit, run and wait

All facade calls below are awaited. `command_id` is required for submitting business intent.

| Method | Returns | Defaults and behavior |
| --- | --- | --- |
| `agent.submit(input, *, command_id, budget=32)` | `AgentRun` | Durably submits and wakes hosted execution. Keep `.ref` and `.receipt`. |
| `agent.run(input, *, command_id, wait_timeout=None, terminal_only=False, budget=32)` | `WaitResult` | Submit followed by wait. It does not return the business output directly. |
| `run.wait(*, wait_timeout=None, terminal_only=False)` | `WaitResult` | Observes committed facts. Default timeout is unbounded; default returns on terminal state or a human/recovery pause. |
| `run.wait_for_control(*, wait_timeout=None)` | `ControlWaitResult` | Wait for actionable requests, terminal state or observation timeout. Read the available requests from `.controls`. |
| `run.status()` | `RunSnapshot` | Pure observation: `state`, `result`, `error`, `pending`, `actions`, `state_revision`. |
| `run.events(*, after=0, limit=1000)` | list of `RunEvent` | Ordered events. Page with the last `seq`; `event_id` is `run_id:seq`. |
| `run.diagnostics()` | `RunDiagnostics` | Snapshot plus original manifest, release digest, budget and optional workflow details. |

`WaitResult` contains `ref`, `snapshot`, `wait_reason` and `observed_at`. Reasons are `state_reached`, `control_available` and `observation_timeout`. Always check `observed.snapshot.state` before using `observed.snapshot.result`. A pause or observation timeout is not business success. `terminal_only=True` waits through pauses and can need a finite observation timeout.

Wait and Runtime close timeouts accept finite nonnegative seconds; booleans, NaN/inf, negatives and integers too large for finite seconds are rejected. `terminal_only` must be boolean. `Agent.run` and Local/Temporal Session.run validate these observation options before submission: rejection creates no Run/Turn, command receipt or credit reservation, so a valid retry can reuse the unaccepted ID.

Cancelling an awaited wait does not cancel business execution. Use `await run.cancel(command_id=...)` for an explicit cancellation decision; cancellation does not roll back remote effects.

The raw engine has different return types and driving semantics:

```python
# Inside an async function; engine and spec are already assembled.
handle = engine.submit(spec, "Check INC-001", command_id="request-001", budget=32)
snapshot = await engine.drive(handle.run_id)
print(snapshot.state, snapshot.result)
```

`engine.submit(...)` is synchronous and returns `RunHandle(run_id, receipt)` without starting execution. `await engine.drive(...)` returns `RunSnapshot` at completion or a pause. Do not interchange `RunHandle`, `AgentRun` and `WaitResult`. Stateless facade submission rejects shared `session_id` and `queue=True`; use an explicit Session.

## Resumable events and display updates

These methods **return closable async subscriptions directly; do not await the call itself**. Use `contextlib.aclosing` to close observation when iteration ends early.

| Method/type | Usage and contract |
| --- | --- |
| `run.subscribe_events(*, after=0, page_size=100, follow=True, poll_interval=0.1, read_timeout=30, max_events=None)` | Durable events for the original Run. Records have `.event` and `.cursor`; retain a successfully delivered `.cursor.token` for reconnect. |
| `run.stream_updates(**options)` | Same subscription options, yielding `AgentStreamEvent` with `.kind`, `.authoritative`, `.data` and `.cursor`. |
| `EventCursor.from_token(token)` | Restore a cursor for the same Scope/Run, never another task or Scope. |
| `StreamedModelProvider(base_provider, chunk_chars=128)` | Wrap a Provider that actually supports `stream`; it does not call complete before dispatching a second streaming request. |
| `StreamUpdatePolicy()` | Explicit text/tool-progress display; defaults per Attempt: 64 deltas, 64 KiB total payload, 4 KiB per delta. |
| `await emit_tool_delta(json_value)` | Explicit progress from the original async Tool Attempt. False does not prove no business effect and cannot authorize repeating a write. |
| `handle.stream_tree_updates(after=cursor, follow=False)` | Read the root and registered child Runs. Each row contains `.path`, `.event` and `.cursor`. Deserialize a saved cursor with `RunTreeCursor.from_dict()`. |
| `await handle.workflow_progress()` | Read current node progress and plan revision from the original Workflow. |

`follow=True` waits for future events through approval/input pauses. Use `follow=False` or `max_events` for bounded history. `read_timeout` limits one source read; use `asyncio.timeout(...)` for an overall observation deadline. Only delivered records advance the cursor. Early close, timeout or cancellation stops observation without implicitly cancelling/resuming business work or closing the borrowed Runtime.

Display is off by default. Select `StreamUpdatePolicy` in the **new Run's fixed components**, wrap the model with `StreamedModelProvider`, and explicitly call `emit_tool_delta` in async tools. Shared Agents use the Runtime's fixed policy. Configure the bounded policy with `components.stream_updates` in JSON or TOML. To emit model deltas, supply a streaming wrapper or a registered Provider factory that does so. `model_delta`/`tool_delta`/`gap` are nonauthoritative. `model_end`/`tool_end` mean the original response, receipt or unknown-result fact was recorded; inspect the Snapshot and original effect evidence for final outcomes. Reasoning, arbitrary stdout and record-by-record Workflow dataflow are outside this capability.

See [runtime and deployment](/en/docs/operations/) for offline examples, reconnect and replay.

## Durable Sessions

| Awaited method | Returns / contract |
| --- | --- |
| `agent.open_session(session_id, *, command_id)` | `AgentSession` with `.ref` (`SessionRef`) and opening `.receipt`. Omit namespace for the ordinary native Agent path; explicit namespace selection has a separate composite contract. |
| `session.submit(input, *, command_id, budget=32)` | `AgentRun` with `.turn` (`TurnAdmission`), including original Turn/Run identity. |
| `session.run(input, *, command_id, wait_timeout=None, terminal_only=False, budget=32)` | `WaitResult`, with the same observation semantics as Agent. |
| `session.status()` | `SessionSnapshot`; check `.busy` before submitting a new Turn. |
| `session.turns(*, after=0, limit=100)` | Ordered Turn records; the supported limit is at most 1000. |
| `session.rebind(definition, *, expected_binding_revision, command_id)` | New `AgentSession` entry after an idle compare-and-swap; use its returned reference for future Turns. |
| `session.aclose()` | Detaches this entry; does not close the shared Runtime. |

A Session retains one unfinished Turn, including approval, input and unknown effects. A terminal snapshot alone does not establish that the lane is idle. Answer an old question on its original Run, then confirm the Session is idle before a new Turn. See [Sessions and memory](/en/docs/sessions-memory/), [user input](/en/docs/user-input/) and the [English Session contract](repo:docs/session-api.md).

## Pending work and controls

`await run.pending()` returns current pending records. It can be empty or include child tasks. Check `kind` first. An `auxiliary` record can describe context, memory or save work and cannot be approved directly. To wait for actionable work, use `observed = await run.wait_for_control(wait_timeout=10)`.

- For `control_available`, read `observed.controls`. Use each item's `ref` to reach the requesting task with `owner = await runtime.aattach(RunRef.from_dict(item["ref"]))`. The root may still be `running`.
- `state_reached` indicates a terminal state here. `observation_timeout` means the wait expired. In both cases `controls` is an empty tuple. Inspect `observed.snapshot.state`. Ordinary `wait()` returns a `WaitResult` without `controls`.

### Stale state after a Temporal approval

In the [pinned source](/en/docs/installation/#install-the-pinned-source), live handles for one RunRef on the same Runtime share validated snapshots. `wait(wait_timeout=0)` reads only the cache. `status()` and `diagnostics()` return their own query results. A lower `state_revision` cannot replace a newer cached snapshot or update its `observed_at`.

Once a control takes effect, a delayed old approval cannot become actionable again. `pending()` refreshes a stale result once, returning an empty list if still stale. `wait_for_control()` keeps polling within the original deadline. At expiry you may receive the pre-control snapshot with its original timestamp. Avoid approving again based on that snapshot. A transport `TimeoutError` propagates directly. [Temporal observation contract](repo:docs/temporal-agent-api.md#observation-and-explicit-controls)

### Apply controls to the original owner

| Awaited method on the original owner | Returns / contract |
| --- | --- |
| `run.approve(action_id, target_digest, *, command_id, approved=True)` | `CommandReceipt`; bind the reviewed decision to the original action and digest. `approved=False` rejects. |
| `run.send_input(pending_id, target_digest, value, *, command_id, expected_state_revision=None)` | `CommandReceipt`; value must satisfy the original question schema. Optional revision adds a state check. |
| `run.reconcile(action_id, result, *, command_id)` | `CommandReceipt`; confirm an unknown effect using verified business evidence. Do not invent success to unblock a Run. |
| `run.cancel(*, command_id)` | `CommandReceipt`; records an explicit stop decision. |
| `run.resume()` | `AgentRun`; wakes original hosted execution. No new submission or control receipt is created. |

For approvals use the item's `action_id` and `digest`; for input use `pending_id` and `target_digest`. Hosted facade controls wake the original root; an applied input reply continues its original Run. Raw Local `engine.approve` / `engine.send_input` and CLI controls only record the decision: explicitly drive/resume afterward. See the complete [input reply sequence](/en/docs/user-input/) and [approval/recovery path](/en/docs/recovery/).

## Identity, receipts and reconnect

| Identity / record | Keep it for |
| --- | --- |
| `command_id` | One immutable request or decision within the trusted Scope. Same ID + same request replays the original receipt; changed input, definition, budget or decision conflicts. Use a fresh ID for new intent. |
| Run ID / `RunRef` | One execution on its original authority, Scope and release. Serialize `run.ref.to_dict()`; rebuild with `RunRef.from_dict(...)`. |
| `SessionRef` / Turn | Original conversation address, binding revision, Turn sequence and its Run. A reply/control is not a new Turn. |
| `action_id` / digest | The exact proposed action reviewed or reconciled. |
| `InvocationContext.effect_key` | Stable downstream effect identity for a tool; the host injects it. A downstream idempotency/query contract must actually honor it. |
| `CommandReceipt` | `command_id`, `run_id`, `kind`, `record_state`, `apply_state`, `outcome`. Durable recording/application is not a successful business outcome. |

Use distinct, stable control IDs per Run/action/digest/decision. Repeating a decision retries that same ID. A fixed ID such as `approve-1` cannot approve every later action. `Scope(workspace="default", principal="local-owner")` comes from the trusted host; it is not enterprise authentication.

Rebuild the matching Runtime and reconnect with `await runtime.aattach(saved_ref)`. Local also supports synchronous `runtime.attach(saved_ref)`. Temporal clients require async attachment. Connecting and querying only observe the run. Use `await run.resume()` or an appropriate control when the run needs to advance. Preserve the original database or Temporal service and matching workers. `RunRef` stores addressing and identity information only.

## Ownership and errors

Use `async with` for Agent/Runtime. Standalone Agent closes its created Runtime. Closing a borrowed Agent only detaches it. A Local Runtime drains its hosted work and closes the engine only with `owned=True`; `LocalEngine` owns its Store/Coordinator. Directly injected Providers, clients and other borrowed components remain their owner's responsibility. Profile builders can explicitly own resources.

Temporal clients support only `close_policy="detach"`. Workers can continue after the client closes. Cancellation requires a separate control.

The default Local close policy is `drain`, with a 30-second close timeout. `aclose()` returns `CloseReport(state, parked, owned)`. `CloseIncomplete` retains the report and shutdown responsibility: keep resources and retry `aclose()`. `close_policy="cancel"` requests cancellation and waits for actual managed work to settle; neither policy establishes rollback of remote writes.

An owned Agent validates close options and call origin before detaching; a rejected preflight leaves it usable. Once shutdown actually starts, new work is refused even if the close wait times out or is cancelled, while retained cleanup remains retryable. Use and close async resources on their creation loop; reentrant closure from a resource callback differs from external concurrent close observation. A context-body error stays primary when close preflight also fails.

| Signal | Next step |
| --- | --- |
| `ValidationError` | Fix schema, options or unsupported combination before retrying. |
| `IdempotencyConflict` | Replay the original request or choose a new command ID for genuinely new intent. |
| `DefinitionMismatch` | Restore the original component/configuration release and authority. |
| `BudgetExceeded` / `AgentLimitExceeded` / `CapacityExceeded` | Inspect the original ledger and configured execution/admission limits. Execution credits do not represent currency. |
| `AuthorizationDenied` / `NotFound` | Check trusted Scope and original Run/reference; do not bypass the authority. |
| `SessionBusy` | Follow `.run_ref`; the rejection has `.receipt`. Resolve the original Turn, confirm idle, then submit a new attempt with a new ID. |
| `SessionBindingMismatch` | Restore the original binding or explicitly rebind while idle. |
| `RuntimeClosed` / `ExecutionHostFailed` | Reconnect, or repair the original host and explicitly resume. Queries do not restart execution. |
| `snapshot.error` / paused state | Read durable failure/pending evidence. A returned observation can describe a failed business task without raising an SDK exception. |

Typed exceptions derive from `RalfError` and expose `.code`. CLI errors print a structured error (JSON by default) to stderr and return exit code 2. Business outcome is still in the snapshot; a successful CLI invocation alone does not prove task success.

## CLI lookup and control

Global options precede the subcommand: `--db` defaults to `.ralf/runs.sqlite`, `--format` to `json`; `--format text` gives a readable view. `--config runtime.toml` and `--factory module:callable` are mutually exclusive trusted assembly choices. Keep the same database and original assembly for mutation/recovery commands.

```bash
relf --version
relf --help
relf run --help
relf send-input --help
```

| Command after `relf [global options]` | Result / driving behavior |
| --- | --- |
| `init my-agent --template config` | Writes an offline starter to a new directory. Follow its README. |
| `run --spec agent.toml --input hello --command-id hello-1 --budget 32` | Requires `--config` or `--factory`; submits and drives to completion/pause. `--input-json` selects JSON input instead. |
| `run ... --submit-only` | Returns serialized `RunHandle`; does not drive. |
| `preview --spec graph.json` / `preview --run RUN_ID --compare 0` | Read a declaration's topology or compare adopted dynamic DAG plans from Local SQLite. |
| `status RUN_ID` | JSON snapshot; read-only. Text format uses the inspection summary. |
| `inspect RUN_ID` | Read-only release, budget, pending evidence and command hints. |
| `events RUN_ID --after 0 --limit 1000` | Read-only ordered event page. Resume pagination after the last `seq`. |
| `approve RUN_ID ACTION_ID --digest DIGEST --command-id DECISION_ID` | Records approval receipt; `--reject` records rejection. Then explicitly `resume RUN_ID`. |
| `send-input RUN_ID PENDING_ID --digest DIGEST --value-json '"answer"' --command-id REPLY_ID` | Records a schema-valid input reply. Optional `--expected-state-revision N`; then explicitly resume. |
| `resume RUN_ID` | Drives that original Run using its original assembly. |
| `cancel RUN_ID --command-id CANCEL_ID` | Records a stop decision; does not roll back effects. |

`status`/`inspect`/`events` read the local SQLite authority without importing a factory. They do not provide generic Temporal inspection. For an end-to-end CLI exercise use [user input](/en/docs/user-input/) or [quickstart](/en/docs/quickstart/). For regression and protocol commands use [testing and evaluation](/en/docs/testing/). The broader [repository API index (Chinese)](repo:docs/api-reference.md) is optional deeper reading.

## New node, HTTP and adapter-check entry points

| Entry point | Contract and usage |
| --- | --- |
| `GraphNode(executor=..., config=...)` | Explicit component selection, mutually exclusive with Agent, ordinary tool and transform declarations. See the [complete offline flow](/en/docs/workflows/) |
| `NodeExecutorSpec` / `NodeExecutorRegistry.register(spec, component)` | Explicit effect, input/config/output schemas, version, approval and cost; component supplies a nonempty finite JSON object identity and async execute; async reconcile is required for queryable_write and optional for other effects |
| `execute(input, config, context)` | Complete finite JSON input, separate object config and original InvocationContext; reconcile returns EffectObservation or None, with `EffectObservation(None)` confirming JSON null |
| `workflow_executors` | SDK argument on LocalEngine/TemporalRuntime and a component role in Local/Temporal Profiles; default adapter `identity` |
| `HTTPToolSource(method=..., query_parameters=..., allow_empty_204=False)` | Fixed POST/PUT/PATCH JSON or GET queries. Empty 204 responses are opt-in and still pass output schema validation. See the [integration examples](/en/docs/integrations/) |
| `FanOutDAGPlanner` | Initial DAG with stable index keys and an optional reducer member. See the [workflow examples](/en/docs/workflows/) |
| `BoundedLoopPolicy` | Select it as both Planner and PlanVerifier. Each round consumes adopted results only. See the [workflow examples](/en/docs/workflows/) |
| `CloseIncomplete.diagnostics` | Inspect fields including `schema_version`, `stage`, `ownership`, `blockers` and `retry_action`. See [shutdown and retry](/en/docs/operations/) |
| `components.stream_updates` | Four bounded settings on adapter `bounded`; [configuration and observation](/en/docs/operations/) |
| `AdapterContractSuite(role="node-executor")` | core N01–N10; no default execution or certification for missing controls; [CLI and fixture](/en/docs/testing/) |

The node registry borrows components; actual resources retain their original owned/borrowed lifecycle. Temporal managed nodes are limited to explicitly enabled stateless combinations. Shared SDK port names do not imply complete backend parity. Full signatures and boundaries are in the [Local node](repo:docs/managed-async-nodes.md), [Temporal node](repo:docs/temporal-managed-nodes.md) and [contract-port](repo:docs/node-adapter-contracts.md) guides (Chinese).
