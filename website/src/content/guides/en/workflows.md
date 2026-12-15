---
title: Workflows & teams
description: Choose static graphs, bounded plans or teams to match the structure of your task.
locale: en
slug: workflows
sources: [docs/static-workflows.md, docs/orchestration.md, docs/parallel-workflows.md, docs/dynamic-dag.md, docs/concepts.md, docs/user-input.md, docs/managed-tools.md, docs/runtime-assembly.md, docs/managed-async-nodes.md, docs/temporal-managed-nodes.md, docs/schema-validation.md, docs/fan-out-workflows.md, docs/bounded-loop-workflows.md, docs/record-streams.md]
---

## Choose the task structure

| Structure | Suitable work |
| --- | --- |
| One `AgentSpec` | A single model-and-tool loop |
| `WorkflowSpec` / static graph | Known steps, dependencies, branches and input mapping |
| `TeamSpec` | Sequential, routed or supervised collaboration among registered members |
| `DynamicWorkflowSpec` | Planning, execution, verification and replanning within explicit limits |

Start with the smallest useful structure. Child runs retain the existing tool, approval, budget and effect-recovery protocols.

## Preview a workflow before submitting it

Generate a graph in a new directory and inspect its topology before running it:

```bash
relf init preview-graph --template graph
cd preview-graph
relf --config runtime.toml --format text preview --spec graph.json
relf preview --spec graph.json --mermaid > graph.mmd
```

Expect the `triage` graph with conditional `urgent` and `routine` nodes. The Mermaid file shows dependencies. Run `python -m agent_app --input urgent --command-id previewed-task` to check that the result uses the urgent branch. Preview reads declarations without submitting a Run or connecting to a model. Supply `--config` to check the default Profile declarations. Runtime assembly still checks credentials and actual components.

Once a Local SQLite dynamic DAG has adopted a plan, use `relf --db PATH preview --run RUN_ID --compare 0` to compare its current plan against revision zero. Read progress and approvals from the original Run. See [declaration preview (Chinese)](repo:docs/static-workflows.md#提交前预览编排) and [adopted plans (Chinese)](repo:docs/dynamic-dag.md#查看已采纳的计划版本).

## Run a static graph

After installing the SDK, choose a directory that does not yet exist:

```bash
relf init my-graph --template graph
cd my-graph
python -m agent_app --input urgent --command-id urgent-task
```

Edit dependencies, branches and result mapping in `graph.json`. Configure providers and versions in `runtime.toml`. The template uses an offline echo provider. It demonstrates execution and assembly, not model task quality.

To submit first and continue later:

```bash
python -m agent_app --input urgent --command-id queued-task --submit-only
relf --config runtime.toml resume RUN_ID
relf --config runtime.toml --format text inspect RUN_ID
```

Static graphs support explicit dependencies, conditions, input mapping and joins. Bounded parallel execution requires an explicit `max_concurrency`. Pure transforms compute JSON data; external I/O belongs in managed tools. See the [static graph guide (Chinese)](repo:docs/static-workflows.md).

## Run async Tool flows without a model

The a21 SDK's graph template also generates a separate order/stock Tool application. Start from a writable working directory and choose a new target:

```bash
relf --format text init ../my-tool-flow --template graph
cd ../my-tool-flow
python -m agent_app.tool_graph --order-id ORD-1 --command-id order-1
python -m agent_app.tool_graph --order-id ORD-1 --command-id order-1
```

Both commands should return the same `run_id` and result, with `model_actions=0`, `tool_actions=2` and `credits_spent=2`. `lookup → stock` invokes two read-only async Python tools; results contain the order, SKU and availability. New orders use new command IDs. These fixtures make no real network calls or business writes.

Submit another order without driving it:

```bash
python -m agent_app.tool_graph --order-id ORD-2 --command-id order-2 --submit-only
```

Replace `RUN_ID` with that submission's actual ID, inspect, resume and confirm `succeeded`:

```bash
relf --db .ralf/tool-graph.sqlite --factory agent_app.tool_runtime:create_engine --format text inspect RUN_ID
relf --db .ralf/tool-graph.sqlite --factory agent_app.tool_runtime:create_engine resume RUN_ID
relf --db .ralf/tool-graph.sqlite --format text inspect RUN_ID
```

`tool-runtime.toml` explicitly declares `providers = {}`, `tool-graph.json` defines nodes/mappings, and `agent_app/tool_runtime.py` registers `order-fixture` and the original recovery factory. Replace its two async functions for your business. The synchronous registration factory only assembles tools; manage async clients through [async assembly (Chinese)](repo:docs/async-assembly.md), never by returning an unawaited coroutine.

The ordinary Tool/Transform recipe above uses a finite Local graph, with explicit `providers={}`. Ordinary Agent/mixed graphs need a resolvable Provider; the Temporal model-free executor registration requirements are listed below. Tool nodes retain original Actions, budgets, authorization, approvals, receipts and unknown-effect reconciliation. They are not arbitrary nodes/reducers or record-by-record dataflow.

### Add approval to a new Tool flow

Run from `my-tool-flow` above. Change configuration only before the new project's first submission; retain old Profiles for existing Runs:

```bash
relf --format text init ../approved-tool-flow --template graph
cd ../approved-tool-flow
python -c 'from pathlib import Path; p=Path("tool-runtime.toml"); p.write_text(p.read_text().replace("requires_approval = false", "requires_approval = true"))'
python -m agent_app.tool_graph --order-id ORD-3 --command-id order-3
```

The first call pauses at `waiting_approval`: the first Tool Action exists (`tool_actions=1`), but dispatch has not happened and `credits_spent=0`. Action counts differ from actual handler call counts. Inspect the returned Run ID, take `ACTION_ID`/`OPERATION_DIGEST` from pending, and choose a distinct stable `DECISION_ID` for each decision:

```bash
relf --db .ralf/tool-graph.sqlite --factory agent_app.tool_runtime:create_engine --format text inspect RUN_ID
relf --db .ralf/tool-graph.sqlite --factory agent_app.tool_runtime:create_engine approve RUN_ID ACTION_ID --digest OPERATION_DIGEST --command-id DECISION_ID
relf --db .ralf/tool-graph.sqlite --factory agent_app.tool_runtime:create_engine resume RUN_ID
relf --db .ralf/tool-graph.sqlite --format text inspect RUN_ID
```

After approving the first node, resume may pause for the second. Inspect its new Action/digest, use a new decision ID and repeat the controls until the Snapshot is `succeeded`. Retrying the same approval uses its original ID and receipt without extra dispatch. Final counts remain two Tool Actions, zero Model Actions and two credits. This example approves read-only fixtures; writes need their real effect class and downstream idempotency/query/reconciliation contract.

## Use managed async component nodes

For an existing async business component, complete array input or separate configuration, use `GraphNode(executor="receipt", config={...})`. The component supplies a nonempty, finite JSON object `identity` and a real `async execute(input, config, context)` method; register it explicitly with `NodeExecutorRegistry.register(NodeExecutorSpec(..., effect="..."), component)`. `input` is the complete finite JSON value and `config` is a separate object. A synchronous function returning a coroutine does not satisfy the port. No framework base class is required. `effect="queryable_write"` additionally requires a real async `reconcile(input, config, context)`; it is optional for other effect categories.

From the [pinned source](/en/docs/installation/#install-the-pinned-source) repository root, keep the environment active, and choose a nonexistent `../managed-node-app`:

```bash
mkdir ../managed-node-app
git show 074b4ade19dc907d5b108e0c8e872b4e50fdc71d:examples/managed_async_nodes.py > ../managed-node-app/managed_async_nodes.py
cd ../managed-node-app
python managed_async_nodes.py --db .ralf/receipts.sqlite --command-id receipt-1 --pause-before-approval
python managed_async_nodes.py --db .ralf/receipts.sqlite --command-id receipt-1
python managed_async_nodes.py --db .ralf/receipts.sqlite --command-id receipt-1
```

The script writes only two local example SQLite databases, without calling a model or real inventory service. The first execution pauses at `waiting_approval` with zero business requests. The second reopens the original database, approves the original Action and completes with `requests_total=effects_total=1` and `spent=2`. The third retrieves the same Run, Action and effect key, with `requests_this_process=0` and `receipt_replay_matches=true`. Automatic approval here applies only to this known local fixture; real applications must review the original tool, complete arguments and operation digest.

Keep both `.ralf/receipts.sqlite` and its adjacent business ledger `.ralf/receipts.sqlite.business.sqlite`. The example actually deduplicates by effect key and matching arguments; that guarantee comes from the business implementation. New operations need new command IDs; preserve code, configuration, paths and IDs for original operations.

### Select the default identity node through a Profile

The default `identity` adapter only copies input and accepts empty config. In another writable application directory with the SDK installed, save this as `copy_node.py` and run `python copy_node.py` twice:

```python
import asyncio
import json
from relf_agent import GraphNode, GraphWorkflowSpec, RuntimeBuilder, RuntimeProfile, ValueRef

profile = RuntimeProfile(
    "nodes", "1", {},
    {"workflow_executors": {"adapter": "identity", "config": {}}},
)
flow = GraphWorkflowSpec(
    "copy", [GraphNode("copy", executor="identity")], output=ValueRef("copy")
)
with RuntimeBuilder().build(profile, ".ralf/identity-nodes.sqlite") as runtime:
    handle = runtime.submit(flow, [1, None, "hello"], command_id="copy-1", budget=2)
    snapshot = asyncio.run(runtime.drive(handle.run_id))
    print(json.dumps({"run_id": handle.run_id, "state": snapshot.state, "result": snapshot.result}))
```

Both runs should be `succeeded`, with result `[1, null, "hello"]` and the same Run ID. JSON/TOML uses the same `components.workflow_executors` declaration. See the [node assembly guide (Chinese)](repo:docs/managed-async-nodes.md) for full configuration and custom sync/async factories. The registry borrows components; factories register resources through the original `BuildContext.own/own_async`. Wait for actual execution to stop before closing clients.

Local pins the node registry entry points when building the runtime. Replacing a pinned method triggers a definition mismatch on submission or recovery. Version the changed implementation and retain the original registry for older Runs.

### Node support in Local and Temporal

| Node or combination | Local | Temporal |
| --- | --- | --- |
| Ordinary Tool / pure Transform nodes | Supported finite graphs | Not added in this increment |
| `GraphNode(executor=...)` | Serial, bounded parallel and original nested graphs | Explicit stateless serial/bounded parallel graphs, Agent mixtures and original Team/Dynamic nesting |
| Executor graph with Session/Turn/native session history | Original supported Local combinations | Rejected; Coding composition, deployment admission and parent completion policy for this graph are also unsupported |

The Temporal SDK entry is `TemporalRuntime(providers={}, tools=ToolRegistry(), workflow_executors=nodes)`, or use the corresponding `TemporalProfile` component. Explicit node registration permits `providers={}`; Agents in mixed graphs still need Providers. Install the Temporal extra and prepare a Service/Worker, original release and queue first. The [model-free Service guide (Chinese)](repo:docs/temporal-managed-nodes.md) supplies full commands; the offline recipe above starts no service. Publication checks every registered node: any non-`read_only` registration requires a durable `EffectJournal`, even if the current graph does not select it. An entirely read-only registry needs no Journal.

Nodes retain original Actions, approvals, budgets, results and effect reconciliation. `input_schema`/`config_schema` validate before dispatch; registered and GraphNode output schemas validate after actual receipts and settlement have been saved. Validation failure cannot undo an effect or authorize another write. Local preserves separate schema reference roots; Temporal retains its original `#` reference subset. Static graphs remain acyclic. The planning policies below handle bounded fan-out and iteration.

The new default `NodeCapacityOwner` still has 16 execution slots. When they are full and the original call has yet to claim execution, Temporal History can record `node_capacity_waiting` and schedule a bounded wait on the same Action, attempt, effect key and budget. The original Activity window and a cap of 64 refusals bound the wait. Exhaustion reports `node_capacity_timeout`. Older releases, explicitly selected legacy owners and unknown outcomes after admission follow their original contracts. Graph `max_concurrency` limits graph scheduling. See [capacity and recovery (Chinese)](repo:docs/temporal-managed-nodes.md) and [adapter testing](/en/docs/testing/).

## Fan out a batch or iterate on adopted results

- `FanOutDAGPlanner(worker="worker", reducer=None, items_path=(), max_items=32)` expands a nonempty list into an initial DAG. Stable keys such as `map-0000` correspond to the input indices. After all worker results are adopted, an optional reducer member receives the key-to-result mapping. Include the reducer in `max_steps`. The original definition controls concurrency, child budgets and approval. Oversized inputs are rejected.
- Register `BoundedLoopPolicy(worker="worker", max_iterations=3)` as both the Planner and PlanVerifier. Select `planner="bounded-loop"` and `verifier="bounded-loop"` with `plan_mode="dag"`. Each worker receives `task`, `previous` (null in the first round), and a one-based `iteration`. By default the verifier checks `done == true` on the last adopted result. Exhaustion reports failed verification with `loop_iteration_limit`. To allow N rounds, reserve at least N steps, N revisions and enough original budget. Selecting only the Planner leaves the default Verifier to finish after the first round.

From the [pinned SDK checkout](/en/docs/installation/#install-the-pinned-source), keep its virtual environment activated and choose a new destination directory. The two examples use Local SQLite and read-only arithmetic. Automatic approval in these scripts is for their known local fixtures.
```bash
mkdir ../bounded-workflow-app
git show 074b4ade19dc907d5b108e0c8e872b4e50fdc71d:examples/fan_out_workflow.py > ../bounded-workflow-app/fan_out_workflow.py
git show 074b4ade19dc907d5b108e0c8e872b4e50fdc71d:examples/bounded_loop_workflow.py > ../bounded-workflow-app/bounded_loop_workflow.py
cd ../bounded-workflow-app
python fan_out_workflow.py --db .ralf/batch.sqlite --command-id batch-1 --pause-before-approval
python fan_out_workflow.py --db .ralf/batch.sqlite --command-id batch-1
python fan_out_workflow.py --db .ralf/batch.sqlite --command-id batch-1
python bounded_loop_workflow.py --db .ralf/loop.sqlite --command-id loop-1 --pause-second-approval
python bounded_loop_workflow.py --db .ralf/loop.sqlite --command-id loop-1
python bounded_loop_workflow.py --db .ralf/loop.sqlite --command-id loop-1
```

The batch pauses before approval with zero calls. The second invocation completes the same Run with `{"keys":["map-0000","map-0001","map-0002"],"values":[9,1,4],"total":14}`, four calls, four receipts and four credits spent. The loop pauses at the second approval after one call. It resumes through the third round with `value=3`, `done=true`, three calls, three receipts and three credits spent. The third invocation of each example returns the original Run with `receipt_replay_matches=true` and `requests_this_process=0`. Keep the execution database and its adjacent `.business.sqlite` receipt database.

For JSON/TOML assembly, select the factories explicitly using the [fan-out](repo:docs/fan-out-workflows.md) and [bounded iteration](repo:docs/bounded-loop-workflows.md) guides (Chinese). Temporal uses its existing parent/child execution and History. Configure its Service and Worker separately and follow the limits of the selected node combination.

## Process records from a cursor

`RecordStreamPolicy` composes a paged source, read-only operator and sink into a bounded Workflow. The cursor advances after the previous page's sink receipts settle. An approval pause or an unknown write outcome holds the next page. Use it for finite batches such as order synchronization or index updates. For continuation across root Runs, deduplicate using source identity and record ID. Validate the chosen sink, EffectJournal and Worker together when using Temporal. [Setup, offline examples and recovery (Chinese)](repo:docs/record-streams.md)

## Define a team

This offline example demonstrates delegation without model credentials:

```python
import asyncio
from relf_agent import AgentSpec, RuntimeBuilder, RuntimeProfile, TeamSpec

profile = RuntimeProfile(
    "team", "1", {"default": {"adapter": "offline-echo"}},
)
team = TeamSpec(
    "review-team",
    {
        "research": AgentSpec("research", "Research"),
        "review": AgentSpec("review", "Review"),
    },
    child_budget=4,
)
with RuntimeBuilder().build(profile, ".ralf/team.sqlite") as runtime:
    handle = runtime.submit(team, "task", command_id="first", budget=8)
    print(asyncio.run(runtime.drive(handle.run_id)))
```

Default team strategies include `sequential`, `router` and `supervisor`. Members can select their own providers, tools and output constraints. The parent retains delegation identity and child-run links.

## Bound dynamic planning

A Plan uses registered planners and verifiers to propose finite steps. Configure allowed members, `max_revisions`, `max_steps`, `max_concurrency` and child budgets. Planning produces proposals; the engine still commits execution facts.

Backend support for nested combinations differs. Check the [orchestration guide (Chinese)](repo:docs/orchestration.md) for supported combinations and configuration.

## Put business steps in the right nodes

A ticket flow can read information and retrieve a runbook before diagnosis, enter a write tool only when change conditions hold, then inspect receipts and summarize. Static graphs express known dependencies and conditions without replanning the process each time.

| Responsibility | Node choice | Execution detail |
| --- | --- | --- |
| Interpret input, use tools and reach a conclusion | Agent | Model, allowed tools, output and budget are pinned |
| Call an explicit business capability | Tool | Retains actions, approval and receipts without adding model calls |
| Project fields or merge JSON | Transform | Pure synchronous computation without hidden network or database I/O |

These are Local graph choices; Temporal does not support every identical node or combination. Pass outputs through explicit mappings rather than relying on results merely mentioned in model chat.

## Understand team strategies and plan revisions

| Strategy | Collaboration | Typical use |
| --- | --- | --- |
| `sequential` | Pass the task and saved results through members in order | Research then review; diagnose then draft |
| `router` | A configured routing field selects a registered member | Route each business category to a specialist |
| `supervisor` | Bounded parallel workers followed by a named supervisor | Combine independent analysis |

Routes, roles, concurrency and budgets are explicit. Member names grant no additional tool permissions. A member's agreement does not automatically approve another member's write.

Use corresponding definitions and supported subsets for DAGs or nested members. Revisions create new logical calls without rewriting completed results, effects or approvals. An explicit verifier can propose further work within iteration and budget limits.

## Parallelism, budgets and human pauses

`max_concurrency` bounds concurrent delegation. A parent budget constrains the task; child allowances are reserved at delegation. Children awaiting recovery, uncertain effects or actual call termination can still hold capacity and credits. Changing IDs cannot bypass these obligations.

Parent and child runs are separately observable. When a child needs approval, inspect that actual child's pending action and digest, resolve its original approval or reconciliation, then advance the parent. Cancelling a parent does not establish that business writes were rolled back.

Parallelize independent branches. Express required ordering through graph dependencies. See [bounded parallel workflows (Chinese)](repo:docs/parallel-workflows.md).

## Recovery and deployment

Recovery uses the original plan, delegation identities and recorded results. Approve or reconcile the actual child run, then drive the original parent. Cancellation stops further dispatch; it does not roll back business effects.

Local execution uses its original execution store. Temporal needs explicit workers, releases and execution configuration, and takes authority from its original workflow history. A successful local run does not verify a distributed combination. Read the [Temporal execution guide](repo:docs/temporal-execution.md) and current support matrix before deployment.

For a child awaiting user input, inspect `root.pending()` and reply to the question's actual owner RunRef; see [durable input](/en/docs/user-input/). A default wait can report `control_available` while the root is still `running`, so use pending evidence to select the control. For a complete sequential application, use the [application tutorial](/en/docs/app-tutorial/); validate changes with [testing and evaluation](/en/docs/testing/).
