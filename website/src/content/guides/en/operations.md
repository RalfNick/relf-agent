---
title: Runtime & deployment
description: Choose Local or Temporal and manage versioned configuration, execution allowances, observation and resource lifetimes.
locale: en
slug: operations
sources: [docs/runtime-assembly.md, docs/agent-api.md, docs/agent-limits.md, docs/temporal-execution.md, docs/recovery-guide.md, docs/agent-stream-updates.md, docs/temporal-managed-nodes.md, docs/close-diagnostics.md, docs/current-delivery.md, docs/http-events.md, docs/http-run-controls.md, docs/extending.md, docs/temporal-agent-api.md, docs/temporal-sessions.md, docs/temporal-session-data-reads.md, docs/temporal-session-data-writes.md, docs/temporal-session-trees.md]
---

## Choose an execution backend

| Dimension | Local | Temporal |
| --- | --- | --- |
| Execution authority | Original local execution store and coordinator | Original workflow history |
| Starting dependencies | Python, local SQLite and the application factory | Explicit Temporal service, workers, task queue and release configuration |
| Progress | `drive` or a hosted runtime advances the original run | Service/workers execute; the facade sends controls and observes progress |
| Recovery | Original database, factory, component versions and business evidence | Original history, matching release, queue and effect evidence |
| Starting use | Local assistants, development pilots and low-dependency flows | Selected distributed combinations needing independent workers |

Local does not automatically become a distributed scheduler. Temporal does not wrap LocalEngine in an activity. They share concepts without complete parity for sessions, tool nodes or nested combinations. Temporal is explicitly configured within its experimental Alpha scope. Read the [Temporal guide](repo:docs/temporal-execution.md) and [current support status (Chinese)](repo:docs/implementation-status.md) before choosing it.

This website is static and can be hosted on Cloudflare. A Python agent application needs its own Python execution environment or worker. Hosting the website does not run an agent or provide a Temporal service.

## Choose Temporal session storage

Decide which conversation data workers need to read or save. Configure the worker's `TemporalRuntime` as follows. The original Workflow History still controls execution order, Turn admission and recovery.

| Goal | Configuration and limits |
| --- | --- |
| [Share a session](repo:docs/temporal-sessions.md) | Set `enable_sessions=True` for History-managed conversations. |
| [Read external records](repo:docs/temporal-session-data-reads.md) | Supply `session_store` or register a session resource for a native Agent or sequential Workflow. With `session_writes` off, reads are bounded and existing sessions stay in place. |
| [Save native or sequential sessions](repo:docs/temporal-session-data-writes.md) | With an external resource, set `enable_sessions=True` and `session_writes=True`. For save-v1 every sequential step must use the same actual data source and namespace. |
| [Keep root and member conversations separate](repo:docs/temporal-session-trees.md) | Supported composite workflows also require the orchestration release and `session_topology=CompositeSessionTopology()` for tree-v1 and save-v2. |

In the [pinned source](/en/docs/installation/#install-the-pinned-source), an admitted context read that times out keeps its Turn busy until History receives evidence of actual completion. Check the original run and worker before submitting another turn. See [recovery](/en/docs/recovery/).

## Check scope and registered policies

In the [pinned source](/en/docs/installation/#install-the-pinned-source), an optional `scope=None` selects `Scope("default", "local-owner")`. Have the trusted host construct `Scope(workspace, principal)` from authenticated identity. Empty dictionaries, empty strings and extra identity fields are rejected. Profile builders, Temporal context builders, tool executors and recall policies also default only on `None`. Custom objects are validated as supplied even if they evaluate to false. [Extension contracts](repo:docs/extending.md)

Temporal authorization policies are synchronous. Return `None` on success or raise a typed denial. Explicit `policy_identity` requires a callable policy. Otherwise a custom policy must keep its own `identity` stable. Before dispatch, including for user input, the worker checks its registered object, callable and release identity. Register replacements separately and retain matching workers for old runs. These checks cover in-process registration. Deployments still need to ensure consistent code and dependencies across workers.

## Manage components with a profile

With the SDK installed, generate a new offline configuration project.

```bash
relf init my-config-agent --template config
cd my-config-agent
python -m agent_app --input hello --command-id hello-1
python -m agent_app --input pending --command-id pending-1 --submit-only
relf --config runtime.toml --format text inspect RUN_ID
relf --config runtime.toml resume RUN_ID
```

Replace `RUN_ID` with the second submission's ID. `runtime.toml` defines runtime components; `agent.toml` defines the agent. The template's `offline-echo` provider verifies assembly and execution.

A basic profile has the following shape. The template already contains editable, complete configuration:

```toml
schema_version = 1
[default]
name = "assistant"
version = "1"

[[profiles]]
name = "assistant"
version = "1"
[profiles.providers.default]
adapter = "offline-echo"
[profiles.providers.default.config]
label = "example"
```

Configuration selects registered components without executing Python or dynamically importing arbitrary plugins. Relative resource paths resolve from the configuration directory. Across directories, retain the same absolute database and configuration paths and keep the original factory importable. Asynchronously constructed resources use the corresponding async assembly entry point.

## Change configuration and recover old tasks

A profile's `name/version` identifies configuration that cannot be overwritten. Moving a default affects new tasks; old runs resolve their original profiles. Retain declarations, adapter implementations and data. The catalog does not archive code or migrate databases for you.

The same command ID and request retrieve the original task. Changed input with the same ID conflicts. Use a new command ID for a new task under new configuration. Resolve `definition_mismatch` by restoring the original version, rather than changing aliases or relaxing defaults.

## Allowances, limits and completion checks

| Mechanism | What it controls | What it does not establish |
| --- | --- | --- |
| Run `budget` | Integer execution credits reserved and settled for attempts | Currency, exact tokens or a hard provider spending cap |
| Agent limits | Decisions, context characters and distinct tool-action counts | Host-wide CPU, concurrency, rate or actual remote termination |
| Graph/plan limits | Steps, revisions, concurrency and child budgets | Arbitrary scale or correct planning |
| Output schema / verifier | Output structure and explicit completion conditions | Truthful model text or automatic business success from a tool response |

Effective agent limits combine the spec, host and selected policy constraints. Pure limit policies perform no I/O and cannot expand permissions. Recovering an existing action does not allocate a new distinct tool-action slot. Limits are pinned with the original task.

## Observe, control and shut down

`status`, `events`, `inspect` and `attach` observe execution. A wait can end at a pause or observation timeout; inspect the snapshot's actual state. Resume explicitly when needed and submit a separate cancellation command to cancel.

At shutdown, stop new admission, finish or cancel and await your execution tasks, then close owned clients and data connections. Directly injected borrowed components remain their owner's responsibility. A cancelled Python await does not prove that a tool thread, subprocess or uncertain remote write has finished.

Backups need execution records, selected session/fact/knowledge/artifact stores and business-effect evidence. Copying one idle database file does not establish complete application recovery. See the [recovery guide (Chinese)](repo:docs/recovery-guide.md) for concrete procedures.

### Inspect shutdown and retry

When catching `CloseIncomplete`, read `exc.diagnostics`. It reports `authority`, `stage`, `ownership` and counts by blocker kind. Stages include `handler_drain`, `end_ack` and `resource_close`. The `retry_action` says to retain the original instance and retry close. Once the actual blocker clears, retry `aclose()` on that instance and event loop. An `unknown` value means the source did not supply that stage.

CLI JSON stderr can include the same `diagnostics`. Text mode shows the stage and retry instruction. After exit code 2, inspect the original Run and receipt before taking another step. Use the original Snapshot and receipts to determine the business outcome. See [close diagnostics (Chinese)](repo:docs/close-diagnostics.md).

## Observe events and reconnect with Agent

In a separate directory with the a22 SDK installed, save `observe_agent.py` and run `python observe_agent.py`. This complete offline example submits and waits, reads one durable event, continues from its delivered cursor, then closes and reopens the same database to reconnect.

```python
import asyncio
import json
from contextlib import aclosing
from relf_agent import Agent, EventCursor, ModelResponse, RunRef

class OfflineObservation:
    identity = {"kind": "website-observation", "version": "1"}

    async def complete(self, messages, tools):
        return ModelResponse(output={"ok": True})

async def main():
    async with Agent(model=OfflineObservation(), name="observer",
                     db_path=".ralf/observe.sqlite") as agent:
        run = await agent.submit("Check locally", command_id="observe-1")
        observed = await run.wait(wait_timeout=10)
        assert observed.snapshot.state == "succeeded"
        saved_ref = run.ref.to_dict()
        async with aclosing(run.subscribe_events(
            follow=False, max_events=1
        )) as events:
            first = [record async for record in events]
        last = first[-1].cursor.token
        async with aclosing(run.subscribe_events(
            after=EventCursor.from_token(last), follow=False, page_size=2
        )) as events:
            remaining = [record async for record in events]
        assert remaining and remaining[0].event.seq > first[-1].event.seq
        print(json.dumps({"run_id": run.ref.run_id, "state": observed.snapshot.state,
                          "cursor_resumed": True, "events": len(first + remaining)}))

    async with Agent(model=OfflineObservation(), name="observer",
                     db_path=".ralf/observe.sqlite") as reopened:
        attached = reopened.runtime.attach(RunRef.from_dict(saved_ref))
        snapshot = await attached.status()
        print(json.dumps({"run_id": attached.ref.run_id, "state": snapshot.state,
                          "reconnected": True}))

asyncio.run(main())
```

Both outputs should be `succeeded` with the same `run_id`; the first includes `cursor_resumed=true`, the second `reconnected=true`. Repeating the script retrieves the original request. Saving a `RunRef` does not back up the database or provide authentication. This example reattaches a completed Run; queued or paused work needs explicit resume/approval/input with the original configuration. Attach itself does not execute it.

`subscribe_events()` returns a subscription directly; use `aclosing`. `follow=True` continues through human pauses; use `follow=False` for finite history. Retain only successfully delivered `.cursor.token` values, not bare sequence numbers in place of Scope/Run-bound reconnect tokens. `read_timeout` limits one read; wrap consumption in `asyncio.timeout` for an overall deadline. Closing, cancelling or timing out observation does not cancel business work or close the borrowed Runtime.

## Follow a Run tree and reconnect

On an attached Run, `handle.stream_tree_updates()` reads the root and its registered children under the same execution authority. Each `row.path` identifies the source from root to leaf. Use `row.event.workflow_nodes` for node changes. Persist `row.cursor.to_dict()` after processing that row, then restore it with `RunTreeCursor.from_dict(saved)` on reconnect.

Use `follow=False` for currently committed events and `max_events` for pages. With `stop_on_control=True`, the observer drains currently readable rows and pauses at an input, approval or reconciliation. Read the iterator's `.control` after iteration, apply the decision to the original owner Run, then continue from the saved cursor. With the remote extension enabled, A2A can follow a tree under the same authority. Observe cross-service handoffs at their respective services. [SDK examples (Chinese)](repo:docs/agent-stream-updates.md#观察运行树) · [A2A tree events](repo:docs/http-events.md#follow-a-managed-run-tree)

## Explicit model text and async-tool progress

From the [pinned source](/en/docs/installation/#install-the-pinned-source) repository root, keep its environment active and choose a new `../stream-app` directory:

```bash
mkdir ../stream-app
git show 79a1d7911b6f7ddca08f99794e688ef53ea04bc8:examples/stream_updates.py > ../stream-app/stream_updates.py
cd ../stream-app
python stream_updates.py --db .ralf/stream-example.sqlite --command-id stream-1
python stream_updates.py --db .ralf/stream-example.sqlite --command-id stream-1
```

The first final JSON should be `succeeded`, `model_calls=2`, `tool_calls=1`. The second retrieves the same Run and original events with both actual call counts at 0. The example is entirely offline; select adapters and credentials separately for real models. Copying this pinned application does not require importing the repository's `examples` package.

It explicitly selects `StreamUpdatePolicy()` for a new Run, wraps the model as `StreamedModelProvider(base, chunk_chars=8)`, and calls `emit_tool_delta(...)` from its async tool. A standalone Agent accepts `stream_updates` in its constructor; a shared Agent retains the Runtime policy. Display is off by default; changed policy needs new configuration and request identity.

| Event | Interpretation |
| --- | --- |
| `model_delta` / `tool_delta` | Nonauthoritative text/JSON progress for display |
| `gap` | Nonauthoritative truncation or transport-gap notice; display may be incomplete |
| `model_end` / `tool_end` | Original response, receipt or unknown-result fact recorded; not proof of Run success or all remote handlers stopping |
| `run` | Other original durable Run facts; inspect `handle.status()`, Actions and effect evidence for outcomes |

Defaults per Attempt are 64 deltas, 64 KiB total and 4 KiB per delta. A limit records one gap and stops further display while the full response still proceeds through original validation/adoption. This is not unlimited event retention, model reasoning, arbitrary stdout capture or Workflow node dataflow. Cancelling a subscription stops only observation; explicitly call the original handle's `cancel(command_id=...)` to cancel business work.

The complete response returns only after EOF and validation; partial text cannot dispatch tools. The wrapper borrows its underlying Provider. Drain active work using the original Runtime rules; for failed custom-iterator closes, inspect `pending_stream_closes` and explicitly `await model.retry_stream_closes()`, retaining the cleanup obligation. A subscription has one consumer; create separate subscriptions and cursors for multiple observers.

Temporal signals are accepted by the original History/Worker. Service evidence covers only selected native-text Agent cases; these offline examples add no qualification for advanced Temporal streams, real writes, hosted models or platforms. See the [streaming contract (Chinese)](repo:docs/agent-stream-updates.md).

## Select bounded display policy in configuration

Add this component to an existing Local or Temporal TOML Profile under `[[profiles]]`. JSON uses an equivalent `components.stream_updates` object. This is an addition to a Profile, not a standalone catalog:

```toml
[profiles.components.stream_updates]
adapter = "bounded"
[profiles.components.stream_updates.config]
max_deltas = 64
max_bytes = 65536
max_payload_bytes = 4096
publish_timeout = 0.25
```

Omitting the component keeps display off; config can be omitted or partially overridden. Integer ranges are 1–1024 for `max_deltas`, 256–1048576 for `max_bytes`, and 256–min(65536, max_bytes) for `max_payload_bytes`. `publish_timeout` is finite seconds in (0, 2]. Booleans, unknown fields and out-of-range settings are rejected before resource allocation.

Configuration enables display reception without converting ordinary Provider.complete calls into streaming calls. Model text still needs an explicit `StreamedModelProvider` or registered streaming factory; async tools still call `emit_tool_delta`. Ordinary Providers can complete without text deltas. Local sync/async assembly and Temporal async assembly reuse this policy, which creates no new client.

A changed policy needs a new Profile version and request. Preserve the original policy, components and cursor for old Runs. The wrapper owner still retries iterator cleanup with `retry_stream_closes()`; configuration does not assume that responsibility. See the [stream/configuration guide (Chinese)](repo:docs/agent-stream-updates.md) and [workflows](/en/docs/workflows/) for managed nodes and Temporal capacity boundaries.

## Continue from a local pilot

Validate an offline task, a real tool and approval/recovery first. Add dependencies and services for your chosen models, remote data, MCP or Temporal. From the source repository root, install the Temporal extra with `python -m pip install -e '.[temporal]'`, then provide the service, workers and matching release. This guide starts no services implicitly.

APIs and some combinations remain Alpha. Evaluate deployment using evidence from your actual components and failure scenarios; current qualification is in the [implementation status (Chinese)](repo:docs/implementation-status.md). Use [approval and recovery](/en/docs/recovery/) to diagnose execution by state.

## Verified baseline and support boundaries

The quickstart uses public SDK **0.1.0a22 Alpha**. Use the [pinned source](/en/docs/installation/#install-the-pinned-source) to reproduce repository tests. See the [release record](current-delivery:docs/current-delivery.md) for published artifact checks.

| Combination | Documentation status | Your next verification |
| --- | --- | --- |
| Local + SQLite + offline models/tools | Tutorial baseline | Run quickstart and the application test |
| Local Sessions, durable input, lexical/hybrid retrieval and explicit Facts | Offline recipes provided | Run the application and input tutorials with your own cases |
| Real models, embeddings and external tools | Explicit adapters and configuration | Check the exact endpoint, permissions, errors, cleanup and business outcomes |
| Remote storage or Temporal workers/releases | Experimental supported subsets | Follow the selected backend guide; these website tutorials do not verify those service combinations |

Use [API & CLI reference](/en/docs/api-reference/) for signatures, [durable user input](/en/docs/user-input/) for pauses, and [testing and evaluation](/en/docs/testing/) before changing providers or deploying. The pinned technical sources describe that snapshot; newer repository development does not change old-run recovery requirements.
