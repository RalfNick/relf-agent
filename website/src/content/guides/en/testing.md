---
title: Testing & evaluation
description: Run an offline application regression, check model protocols, and separate fixture results from live task quality.
locale: en
slug: testing
sources: [docs/sdk-model-tools.md, docs/business-evaluation.md, docs/task-evaluation.md, docs/planning-evaluation.md, docs/agent-api.md, docs/completion-verification.md, docs/agent-stream-updates.md, docs/managed-tools.md, docs/node-adapter-contracts.md, docs/adapter-contracts.md, docs/fan-out-workflows.md, docs/bounded-loop-workflows.md, docs/http-tools.md, docs/current-delivery.md, docs/releases/0.1.0a22.md, docs/temporal-agent-api.md, docs/temporal-execution.md, docs/session-api.md, docs/managed-memory.md, docs/extending.md]
---

Install SDK `0.1.0a22` using [quickstart](/en/docs/quickstart/) and activate its virtual environment. The offline examples below use fixed providers and require no model key, external service or pytest.

## Choose the evidence you need

| Check | Question answered | What a pass cannot establish |
| --- | --- | --- |
| Application regression | Did our tools, output assertions, identity and recovery rules behave as expected under controlled responses? | Real model reasoning or task quality. |
| Model protocol compatibility | Did this Provider/endpoint handle the tested text, schema, tools and stream contracts? | General intelligence or success on your business tasks. |
| Task evaluation | Did actual configured model/tool execution satisfy independent task oracles? | Quality outside the frozen tasks, or production acceptance of unrelated integrations. |

Keep deterministic regression in your regular checks. Run compatibility when changing an adapter/endpoint; run live task evaluation against versioned application cases when judging model behavior. Offline evaluators intentionally report `model_quality: null`, even at a perfect score. Compatibility reports keep it null for both offline and live probes.

## A complete offline application test

Create a fresh working directory:

```bash
mkdir relf-offline-tests
cd relf-offline-tests
```

Save the following as `test_app.py`. This is a real managed Agent/tool loop with your own structural `ModelProvider`, not a call to an external model. `complete` returns a tool proposal first, then returns the actual tool result. The test checks the business output, durable tool completion and identical-command replay.

```python
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from relf_agent import Agent, ModelResponse, ToolCall, ToolRegistry


class OfflineProvider:
    identity = {"kind": "offline-application-test", "version": "1"}

    def __init__(self):
        self.calls = 0

    async def complete(self, messages, tools):
        self.calls += 1
        receipts = [m for m in messages if m["role"] == "tool"]
        if not receipts:
            return ModelResponse(
                tool_calls=(ToolCall("lookup", {"ticket": "INC-001"}, "lookup-1"),)
            )
        return ModelResponse(output=json.loads(receipts[-1]["content"]))


async def main():
    provider = OfflineProvider()
    tools = ToolRegistry()
    lookups = []

    @tools.tool(effect="read_only", description="Read a test ticket")
    def lookup(ticket: str):
        lookups.append(ticket)
        return {"ticket": ticket, "status": "open"}

    with TemporaryDirectory() as directory:
        async with Agent(
            model=provider,
            tools=tools,
            instructions="Read the ticket and return its status.",
            db_path=Path(directory) / "runs.sqlite",
        ) as agent:
            run = await agent.submit("Check INC-001", command_id="test-001")
            observed = await run.wait(wait_timeout=5)
            assert observed.snapshot.state == "succeeded", observed.snapshot.error
            assert observed.snapshot.result == {"ticket": "INC-001", "status": "open"}
            actions = [a for a in observed.snapshot.actions if a["kind"] == "tool"]
            assert len(actions) == 1 and actions[0]["status"] == "completed"
            replay = await agent.submit("Check INC-001", command_id="test-001")
            repeated = await replay.wait(wait_timeout=5)
            assert replay.ref == run.ref and replay.receipt == run.receipt
            assert repeated.snapshot.result == observed.snapshot.result
            assert provider.calls == 2 and lookups == ["INC-001"]
    print("PASS: tool result, durable completion, command replay; model calls=2")


asyncio.run(main())
```

Run it in the activated environment:

```bash
python test_app.py
```

Expected output, with exit code 0:

```text
PASS: tool result, durable completion, command replay; model calls=2
```

Every invocation uses a fresh temporary database and closes its Agent before deleting it. A changed input or definition must use a new command ID; do not delete a production database to bypass an identity conflict. A failed assertion exits nonzero: inspect `snapshot.state`, `.error`, `.actions` and `await run.pending()` before changing the expected result. This test never instantiates an HTTP Provider. Add your application's refusal, approval, input, cancellation and restart cases next; the [input guide](/en/docs/user-input/) and [recovery guide](/en/docs/recovery/) give operational sequences.

## Check a model adapter without business claims

From `relf-offline-tests`, run:

```bash
relf-check-model
relf-check-model --offline > compatibility.json
python - <<'PY'
import json
with open("compatibility.json") as file:
    r = json.load(file)
print(r["status"], r["passed"], r["total"], r["calls"], r["model_quality"])
PY
```

The first command reports `status: "not_run"`, `reason: "provider_not_configured"`, `calls: 0` without reading a model key or making a request. The summary from the second is:

```text
completed 5 5 6 None
```

The five cases are `text`, `structured`, `tool`, `stream`, `stream_close`; `--cases text,tool` selects a subset. The tool case checks exact arguments and a durable read-only echo result. The early stream-close case intentionally leaves a Run in `waiting_reconciliation` with unknown model outcome/usage. A passed cleanup probe proves that the consumer closed, not that a supplier stopped work or refunded usage.

For editable installed scaffolding:

```bash
relf init my-model-check --template model-check
cd my-model-check
python -m agent_app
cd ..
```

The starter runs the same five offline cases and stores private evidence in `my-model-check/.ralf/model-check`. A repeated run requires a fresh evidence location, for example `python -m agent_app --evidence-dir .ralf/model-check-2` while inside that starter. It is a compatibility runner and does not expose an application Engine factory.

A live compatibility probe is a separate, explicit opt-in and may incur provider fees. Set `MY_MODEL_KEY` privately and replace the model placeholder with a model available to your account:

```bash
relf-check-model --adapter openai-responses --model YOUR_ACTUAL_MODEL \
  --api-key-env MY_MODEL_KEY --max-calls 6 --max-output-tokens 1024 \
  --timeout 30 --evidence-dir .ralf/private-live-compatibility-1
```

This allows at most six attempted model invocations, with declared per-call output/await bounds. It is not a monetary cap or proof of upstream cancellation. Other adapters are listed by `relf-check-model --help`; a passing result applies only to the selected endpoint, model, adapter and cases. No live result is implied by the offline checks on this page. SDK callers can `await evaluate_model_compatibility(provider, cases=[...], limits=EvaluationLimits(...), evidence_dir=...)`; injected Providers are borrowed. More details: [SDK compatibility checks (mixed Chinese/English)](repo:docs/sdk-model-tools.md#bounded-compatibility-checks).

## Exercise business, RAG, Plan and Team behavior

From `relf-offline-tests`, these installed commands execute actual managed loops with deterministic offline Providers and independent task oracles:

```bash
relf-evaluate-business --offline --max-calls 16 \
  --evidence-dir .ralf/business-1 --report business.json
relf-evaluate-rag --offline \
  --evidence-dir .ralf/rag-1 --report rag.json
relf-evaluate-orchestration --offline --kind plan-and-execute --max-calls 32 \
  --evidence-dir .ralf/plan-1 --report plan.json
relf-evaluate-orchestration --offline --kind team --max-calls 32 \
  --evidence-dir .ralf/team-1 --report team.json
python - <<'PY'
import json
for name in ("business", "rag", "plan", "team"):
    with open(name + ".json") as file:
        r = json.load(file)
    print(f"{name}: {r['status']} {r['passed']}/{r['total']} "
          f"calls={r['calls']} model_quality={r['model_quality']}")
PY
```

The commands print JSON reports; their summary is:

```text
business: completed 8/8 calls=15 model_quality=None
rag: completed 8/8 calls=8 model_quality=None
plan: completed 5/5 calls=17 model_quality=None
team: completed 5/5 calls=17 model_quality=None
```

| Suite | Evidence and limits |
| --- | --- |
| Business | Eight ticket-service cases check independent business state, tool parameters, approval/refusal, stopping, replay and terminal reconstruction. Offline rules are regression evidence. |
| RAG | Eight cases check answers, displayed source/version/text support, stopping and terminal reconnection. Offline hash embeddings are a lexical baseline; `semantic_quality` remains null. |
| Plan / Team | Five cases each execute managed researcher/writer children and check inventory/calculator tool receipts, parameters, totals, ordering and stopping. Offline Plan uses the rule DAG; Team uses the fixed supervisor. This does not measure autonomous planning quality. |

Each `--report` must be a new file; each evidence location must be fresh for that batch. Use new paths for reruns. Public JSON omits raw prompts/answers; private SQLite evidence contains them and uses restricted permissions. A failed offline suite is an application/protocol/oracle regression to investigate, not a reason to enable a paid model. Inspect per-case checks/metrics and the retained original Run evidence.

Without `--offline` or an explicitly selected Provider, these evaluators report `not_run` and make no model calls. Task evaluator exit codes are 0 for a complete pass (or the unconfigured default display), 1 for failed cases and 2 for missing/invalid configured input. Check `status` as well as the exit code: `not_run` is not a pass.

## Evaluate plan proposals separately

`relf-evaluate-planning` scores proposals through a managed `ModelDAGPlanner` child; it does not execute the proposed business workers. Its default frozen suite has 20 cases, but the supplied offline response fixture covers only three.

The safe installed default is:

```bash
relf-evaluate-planning
```

Expect `not_run`, 20 cases, zero calls and `model_quality: null`. [Install the pinned source](/en/docs/installation/#install-the-pinned-source) and run the next example from its repository root to access the fixture file.

```bash
relf-evaluate-planning --fixture evals/planning-fixtures.json \
  --max-cases 3 --max-calls 3 \
  --evidence-dir .ralf/planning-1 --report planning.json
```

Expected fields are `status: "completed"`, `passed: 3`, `total: 3`, `calls: 3`, `model_quality: null`, exit code 0. Passing proposal semantics and schema checks cannot prove the proposed workers or final answer will succeed. [Planning evaluation (English)](repo:docs/planning-evaluation.md) explains the oracles and report denominator.

## Opt in to actual task quality

After protocol checks pass, explicitly configure the chosen endpoint/model/key and a separate fresh evidence batch. For example, this bounded business run is a live opt-in; it was not run for this guide:

```bash
relf-evaluate-business --provider openai --model-env RELF_EVAL_MODEL \
  --base-url-env RELF_EVAL_BASE_URL --key-env RELF_EVAL_KEY \
  --max-cases 8 --max-calls 32 --max-output-tokens 2048 --timeout 60 \
  --evidence-dir .ralf/private-live-business-1 --report live-business.json
```

Set those environment variables locally; do not put credentials in source or reports. `--max-calls` counts attempts, including failed/unknown outcomes. `--timeout` bounds the awaited client call; trusted code and supplier work need their own controls. Execution credits are not currency. `--max-cost-usd` fails closed with `not_run` because the generic contract cannot guarantee a hard billing ceiling. Unknown usage/cost remains null.

For repeated business measurements, `--offline --repeats 3 --max-calls 48` runs the same eight fixtures three times; live repeats require their own explicit call allowance. Failed and unattempted repeats stay in the denominator. Repeats are descriptive measurements of the same tasks, not independent task samples. Extend versioned cases and independent business oracles to your application before making a quality claim.

See [business evaluation (English)](repo:docs/business-evaluation.md), [complete task evaluation (Chinese; optional deeper details)](repo:docs/task-evaluation.md) and [completion verification (Chinese; optional)](repo:docs/completion-verification.md). Continue with the [application tutorial](/en/docs/app-tutorial/) or use the [API/CLI reference](/en/docs/api-reference/) to inspect failures.


## Verify the new application and observation paths

After the existing offline regressions on this page, check these maintenance capabilities:

- [Agent entry](/en/docs/models-tools/): the same request retrieves the same Run; decide outcomes from its Snapshot.
- [Application tutorial](/en/docs/app-tutorial/): generate journey/customize and retain original identity through cross-process Sessions, RAG citations, Facts and component replacement.
- [Events and display updates](/en/docs/operations/): cursors advance only across delivered records and reconnect observes without dispatch; display replay uses original events with zero actual model/tool calls. A disconnected UI must not repeat business work.
- [Model-free Tool graph](/en/docs/workflows/): default execution and two node approvals both finish with two Tool Actions, zero Model Actions and two credits; repeated controls do not dispatch again.
- Adapter failures: inspect business results, actual handler completion and resource cleanup separately. Keep original cleanup/leases after a failed close; do not create substitute requests after a return-value validation failure.

These checks cover the documented examples and selected execution contracts. The [a22 release record](current-delivery:docs/current-delivery.md) covers the published artifacts. Use the checks below for model quality and your own service combinations.

## Regression tests for sessions, controls and write recovery

[Install the pinned source](/en/docs/installation/#install-the-pinned-source) and run these tests at the repository root. Use an isolated environment and test data. No live model or Temporal Service is required.

```bash
python -m pip install -e '.[dev,temporal]'
python -m pytest -q \
  tests/test_runtime_registration_boundaries.py \
  tests/test_sqlite_obligation_index.py \
  tests/test_memory_pipeline.py \
  tests/test_temporal_agent_lifecycle.py \
  tests/test_temporal_agent_controls.py \
  tests/test_temporal_context_read_state.py \
  tests/test_temporal_effect_registration.py \
  tests/test_temporal_user_input.py
```

| Scenario | Expected evidence |
| --- | --- |
| SQLite upgrade, rollback and reopen | Original session blockers and unresolved writes remain discoverable. Settled history with no outstanding work avoids per-record loading. |
| Custom policies and memory extraction | Explicit configuration survives. Replaying the [preference example](/en/docs/sessions-memory/) keeps one Fact for the selected field. |
| Delayed approval and input queries | Old results cannot restore a handled prompt. Observation timeout does not trigger resubmission. |
| Read timeout and write recovery | Admitted session reads retain the original Turn. A change of executor or journal cannot redirect reconciliation to a replacement implementation. |

These checks use local resources and test doubles. Before deployment, verify restart, History replay and receipt recovery on your own Temporal Service, workers and journal backend.

### Additional checks before deployment

Four cases failed in the [SDK CI run for `074b4ade19dc`](https://github.com/RalfNick/relf-agent/actions/runs/49283144323). These observations apply to that run. Record the SDK commit and deployment configuration when repeating them.

- Two **Connected Coding** cancellation tests on Python 3.13 timed out waiting for a test dependency to become ready. Verify readiness separately from cleanup after cancellation.
- A **Temporal graph with file-backed Artifacts** returned `failed` in an approval and restart scenario. Verify that the original run and its children recover and reach `succeeded`.
- For **Temporal dynamic graph checkpoints** with registry protocol v4, the source Run failed before reaching `waiting_approval`. Confirm that the original task pauses for approval before testing independent branch execution.

## Verify new workflow and HTTP integrations

Run the [two offline workflow examples](/en/docs/workflows/). Check stable fan-out indices, the loop stopping condition, and calls, receipts and spend on the same Run through approval, restart and replay. For your own HTTP write service, use an isolated environment to verify downstream deduplication with the same effect key, recovery of the original work after a lost response, and schema validation of an empty 204. Validate Worker recovery and History replay separately on a real Temporal Service.

Check declarations with [workflow preview](/en/docs/workflows/), then run an offline task to verify which branch executes. For workflows with child Runs, test pausing, closing the observer, reconnecting and retrieving the receipt from its original owner. For Temporal, repeat Worker replacement and History replay with the versions and configuration you deploy.

## Check custom async nodes

The fixed development source adds `node-executor`, contract version `1`, profile `core`. Run in a separate writable directory:

```bash
relf-check-adapter --role node-executor > node-default.json
relf-check-adapter --role node-executor --offline > node-offline.json
relf-check-adapter --role node-executor --offline --evidence-dir node-evidence-1 > node-evidence.json
```

The first command reports `status=not_run`, without running a fixture or contacting services. The second and third explicitly execute N01–N10 against the packaged independent SQLite reference; successful reports use `status=passed`. The evidence directory must not exist, and its parent must already exist and be writable; choose a new path for another run. `--offline` qualifies that reference, not your business component.

Checks cover complete JSON/separate config, input and config schema rejection before dispatch, original receipts/settlement after output failure, identity/method drift, unknown results, approvals/budgets, repeated commands, SQLite reopen, and actual handler cancellation/exit with cleanup retry. They do not certify write idempotency, Temporal, a persistent cross-process business supplier or real task quality.

For your own node, connect a disposable test environment through `AdapterContractSuite(role="node-executor")`, `NodeContractSession` and an explicit fixture. Missing required controls remain `not_verified`. The fixture arranges data, faults and management observations; it supplies no Run/Action receipts or acceptance verdict. The Suite closes only owned resources explicitly listed as `NodeContractResource`. Preserve the original Suite/workspace after cleanup failure and retry `aclose()` on its original event loop.

N10 cancels the caller of low-level `LocalEngine.drive`, which requests business cancellation under its existing protocol. Do not apply that behavior to the observation-only cancellation of high-level `AgentRun.wait` or event subscriptions. See the [node contract guide (Chinese)](repo:docs/node-adapter-contracts.md) for fixture ports and an editable example, and [adapter contracts (Chinese)](repo:docs/adapter-contracts.md) for report states.
