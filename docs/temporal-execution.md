# Independent Temporal execution

**Managed Workflow nodes (2026-11-05 source increment):** explicit `workflow_executors` registrations now support stateless serial／bounded-parallel `GraphNode(executor=...)`, mixed Agent graphs and their original Team／Dynamic nesting. Original Parent History schedules original Native single-Tool child Runs; no model or LocalEngine is introduced for executor nodes. Session／Turn／native-history combinations, Coding composition, deployment admission and parent completion policies remain refused for these graphs. The source and exact isolated wheel each pass 13 actual Service recovery cases and 690 affected offline tests; the original complete source round has 15479 passes, one legacy fixture failure and 908 conditional skips. That fixture was corrected and its 8-case module passes in source and exact installation; product bytes are unchanged and the whole round was not rerun. See the [acceptance record](../architecture/reviews/2026-11-05-temporal-managed-nodes.md); original a8 and earlier candidates do not gain this capability. See the [managed-node guide](temporal-managed-nodes.md) and [current delivery](current-delivery.md).

**Tool timeout safety supplement (2026-10-16):** the original default no-Owner path could prematurely settle a parent after manual effect confirmation and another Tool success. The [per-Action end-evidence patch](../architecture/reviews/2026-10-16-temporal-unowned-tool-end.md) protects newly marked Runs; no-marker old Histories retain their original behavior for deterministic replay and are not retroactively repaired. External thread exit alone does not create an original History end receipt. Use the exact patched artifact in the [local release notes](releasing.md#temporal-工具结束证据补丁); default Local is unaffected.

Dev119 completes the bounded public ordinary deployment subset: source and independently installed packages each pass 953 checks from 46 affected modules, 27 public v2 actual Service cases and 17 private v1 cases, all with zero skips. Select `TemporalRuntime(admission_policy=DeploymentAdmissionPolicy(...))`, then construct `TemporalEngine` with that Runtime's selected release. Profile／JSON／TOML use the existing `components.admission_policy`／`bounded` factory; `TemporalRuntimeBuilder.abuild` and `abuild_catalog` also accept a host policy, which cannot coexist with Profile policy selection. Default-off publication and original dev118 History replay／continuation compatibility pass, with zero new Provider calls. See the [public contract](../architecture/specs/temporal-deployment-public-contract.md) and [acceptance record](../architecture/reviews/2026-10-15-temporal-deployment-public.md).

Dev120 completes the selected Coding deployment subset using deployment v3 and Registry3; see the [batch acceptance](../architecture/reviews/2026-10-15-temporal-deployment-coding.md) for the separate original matrix and corrected normal recovery verification. Configuration, original-envelope recovery, unknown obligations and owned-close diagnostics are described in the [Coding deployment guide](temporal-deployment-coding.md). SDK Session-coordinator admission remains unavailable; phase-three batch 2 is open.

Public ordinary deployment uses protocol v2; the selected Coding deployment uses v3. Original Registry History fixes the first request, Manifest, Activity timeout and task queue; repeated submissions first recover that envelope or receipt by the original command and request, then restore under the original release; host authorization and actual identity checks remain required. Actual SDK namespace UUID, original epoch, queue and accepted timeout must match. Lost reserve/start replies retain the same root claim. Original Run／Parent Histories record physical Activity obligations and closure seals; only the Registry's own SDK verification of the closed tree retires quota. Unknown effects, zero-cost unsettled work, live handlers and failed durable end acknowledgements keep the claim held. `await engine.deployment_diagnostics()` provides scoped read-only observation.

If a sealed root remains held after a deferred Registry retirement RPC, restore its original Service／Worker route and call `await engine.drive(run_id)`. The Engine verifies original acceptance and SDK identity, then sends a fresh SDK Update with the exact original seal payload to wake retirement in the original root History. Its certificate and business terminal state remain fixed; the Facade does not directly release Registry quota. `drive` may return the existing terminal snapshot before retirement finishes: inspect `await engine.deployment_diagnostics()` for the original held／retired root. A Parent cancel receipt with `outcome["remote_stop_confirmed"] == False` requires waiting for actual descendants and current diagnostics; an accepted cancellation receipt does not prove their stop. For an already completed Action whose effect acknowledgement is deferred, resume the original `drive` after fixing the journal route. `reconcile(query=True)` is for uncertain effect evidence, not an acknowledgement retry or a new tool attempt.

The dev119 zero-cost write and ACK recovery windows used a test-only SQLite effect-evidence adapter; other deterministic cases used default components. That batch made no model, PostgreSQL or Docker calls, and its owned Workers／Workflows and dedicated Service were closed. Dev120 uses its original PostgreSQL journals; installed representative Service, physical-close and unknown-retention evidence is recorded in the batch acceptance.

The private Worker-only v1 mode retains its held-only contract; public Engine rejects v1, and an existing v1 Registry is not replaced or silently upgraded. The dev119 selected deployment mode refused Coding and SDK Session-coordinator Turns. Dev120 adds the selected Coding chain; SDK Session-coordinator Turns remain refused and required next work. Ordinary non-Coding managed Session writes retain their original stage contracts. Batch 2, the third phase and complete R01–R26 remain open. The dev119 increment adds no model-quality claim and was delivered with a local commit, with no push.

[Temporal automatic memory and per-Agent bindings](temporal-memory-bindings.md) adds the opt-in temporal-3 protocol. [Facts namespace selection and bounded recall](temporal-facts.md) and [Knowledge namespace selectors](temporal-knowledge-bindings.md) extend the original Context History. Opt-in [History Sessions](temporal-sessions.md) provide durable serial Turns with actual Namespace UUID identities. [Agent limits](temporal-agent-limits.md) add pure replaceable policy proposals and pinned per-node caps. Default-off protocol identities remain unchanged. The original dev65 Session data protocol covers bounded stateless reads. See [Session data modes](#session-data-modes) for the separate write and tree protocols.
[Completion verification](temporal-completion-verification.md) pins pure policies and current-node receipts; original History accepts, rejects or retries before memory/completion.

`TemporalEngine` implements the public AsyncExecutionEngine/AsyncRuntimeDiagnostics
ports. Network controls are explicitly awaited. A Temporal Workflow owns commands,
Actions, approvals, credit reservations, evidence adoption and terminal decisions
in its History. Model/tool Activities use registered components; they do not wrap
LocalEngine or open a local execution store.

Install `relf-agent[temporal]`; provide your Temporal Service and worker registration.
The SDK starts no server or worker implicitly. A minimal worker uses:

```python
from temporalio.client import Client
from relf_agent import (
    TemporalRuntime,
    TemporalEngine,
    build_temporal_worker,
    ToolRegistry,
    AgentSpec,
)
from relf_agent.runtime_builder import EchoProvider


async def run_example():
    client = await Client.connect("127.0.0.1:7233")
    runtime = TemporalRuntime(providers={"default": EchoProvider("offline")}, tools=ToolRegistry())
    worker = build_temporal_worker(client, task_queue="ralf-v1", runtime=runtime)
    engine = TemporalEngine(client, task_queue="ralf-v1", release=runtime.manifest)
    async with worker:
        handle = await engine.submit(AgentSpec("answer", "Answer"), "hello", command_id="first")
        result = await engine.drive(handle.run_id)
        assert result.state == "succeeded"
    await engine.aclose()
```

Run multiple worker processes on that queue with the same registered release.
The facade's Client and runtime dependencies are borrowed; the host closes owned
Provider/journal resources after worker shutdown. The release contains immutable
identities/code digests, never serialized live clients or credentials. Worker drift
is refused before new external dispatch. Changes require retaining workers capable
of the old release and its recorded queue; this increment adds no rolling-upgrade
or deployment-version management service.

## Supported capability subset

Native Agent and sequential Workflow are supported with the default NativeHarness
and History context. Provider and ToolExecutor ports are replaceable; synchronous
authorization must return `None` after completing its check or raise a typed denial.
In the current source, the Worker checks the registered policy object, callable
and release identity before dispatch, including user-input authorization. Removing
or replacing a policy requires a new registration. An explicit `policy_identity`
requires a callable policy and defines its release identity. Without an explicit
identity, a custom policy must keep its declared `identity` stable. These
in-process checks do not verify transitive dependencies or code equivalence
across Worker deployments.

The default `runtime.manifest` supports this native subset. The explicit
`runtime.orchestration_release` adds Graph/DAG/Team/nesting and registered RAG,
as described in [distributed composition](temporal-composition.md). New source can additionally publish the opt-in [managed-node protocol](temporal-managed-nodes.md) through the same release; its stateless restrictions and separate acceptance apply. The opt-in temporal-3 release adds catalog routing and bounded Facts/Knowledge reads. `enable_sessions=True` adds History-owned shared Sessions. A host can register a
pure [DecisionPolicy](temporal-decision-policy.md) with `harness=` or select one
per Agent through the `decision_policy` binding. It proposes decisions while the
original Workflow accepts them and records the evidence.
Do not assume LocalEngine feature parity.

Scoped command IDs are checked across Runs/control kinds by a History-backed
identity registry; the target Run Workflow alone issues applied receipts.
Submit replay recovers the original release and receipt. Approval binds Action
and operation digest. Queries authenticate the trusted Scope. `drive` is a bounded
wait for progress; service/workers continue after a disconnected caller. Temporal
Updates and replay implement durable controls as described in its
[message-passing documentation](https://docs.temporal.io/develop/python/message-passing).

Dev106 的显式 [Temporal Coding](temporal-coding.md)已实现、正在验证 Agent／顺序
Workflow 子集：`coding_execution=True`、原 History 阶段准入、精确共享 PG journal、
Runner 绑定和 owned 停止／关闭。PG／History 固定 readonly 配置 bind 的真实原生
控制、原 CID 移除与 History／PG 收尾通过；最终交付检查待登记。默认发布保持；复杂 Temporal Coding、跨宿主恢复、
专用原生认证和真实 Coding 任务质量继续开放，最终证据见
[本批登记](../architecture/reviews/2026-10-14-temporal-coding-delegation.md)。

## Temporal Agent 同轮并发读取

在原生 Temporal Agent 的执行策略中显式指定 `max_parallel_read_tools`。
顺序 Workflow 的每个 Agent 步骤也可使用同一配置，包含在 scoped Session 中
提交的 Turn。每一批读取限当前步骤，前一步的结果采纳及审批完成后才开始下一步。
工具通过 `ToolSpec.config` 或 `register_function(..., config=...)` 声明
`{"relf_parallel_safe": True}`，并使用普通异步只读 Python handler。
SDK 使用 `TemporalExecutionPolicy(max_parallel_read_tools=2)`。Profile
可以使用现有的 `bounded` 工厂。

```toml
[profiles.components.execution_policy]
adapter = "bounded"

[profiles.components.execution_policy.config]
max_parallel_read_tools = 2
```

上限为 1–32，默认 1。支持的 release 会公布 `parallel_read_tools`，
并沿既有 Tool owner 保存每次派发许可和实际结束证明。
同一批按模型原调用顺序采纳，已经收到的后序结果可在原 History 中等待
前序未知结果核验。调用 `reconcile` 时先处理最早未解决的读取。
取消回执接受后，通过 `diagnostics.workflow["remote_stop_confirmed"]`
观察原 handler 是否实际结束。

默认 Tool owner 的槽位由同一 Worker 上的 Run 共享。容量满时，原 History
验证未启动证明后在原 Activity 总期限内等待，并保持同一 Action、Attempt、
效果键和预算预留。仅未启动的传输可再次派发，已收到的后序结果继续按原
调用顺序采纳。取消等待中的 Action 不启动 handler，并结算未使用额度。
使用旧并发 Release 恢复原 Run 时，可显式装配原
`ToolExecutionOwner(version="parallel-reads-1", max_calls=原并发上限)`。

scoped 原生 Agent 使用内置 Python 执行器时，可把并发读取和审批写入放进
同一轮调用。写入继续使用现有的 PostgreSQL EffectJournal 配置。

```toml
[profiles.components.effect_journal]
adapter = "postgres"

[profiles.components.effect_journal.config]
dsn_env = "RELF_EFFECT_JOURNAL_DSN"
backend_id = "business-effects"
```

两条读取可同时运行，各自的 PostgreSQL 日志事务通过原连接锁管理。
需要审批的写入仍按原调用顺序等待批准，采用原效果键核验，同一动作的重复
批准复用原回执。
自定义 EffectJournal、ToolSource、自定义授权、自定义执行器及公共部署
沿其原调度执行。此设置形成新 release。延续旧 Run 时仍使用其原 release
和 task queue。

顺序 Workflow 在原 History 中记录启用并发读取的补丁。升级前已运行的
Workflow 按原串行规则回放；新 Run 需要支持此补丁的 Worker。
Session Turn 取消后仍占用会话，直到原读取实际结束，额度和回执结算完成。
上下文读取超时也保留原 Turn 的占用，直到 History 收到已获准读取的结束证据。
当前源码中的独立 Run 若为选定的 Artifact 资源准备上下文，原规划读取超时后
仅可重试一次。原 History 必须先确认该读取从未获准，或收到其实际结束证据，
再为重试登记新的 Action。此规则不涉及摘要模型调用和 Artifact 写入。

## External effects

Write tools require an EffectJournal. The default
`await PostgresEffectJournal.connect(dsn, backend_id="effects-v1")`, followed by
`await journal.initialize()`, persists dispatch intent and immutable received
observations. Pass it to TemporalRuntime(journal=journal). The public structural
EffectJournal port supports replacement with matching atomicity/exclusion contracts.
Workflow History owns execution. The current source binds each Worker to its
registered executor and journal. A write that finishes during reconfiguration
keeps its receipt with the original intent when that journal is still valid.
If the journal registration changed, the Action remains uncertain. Restore the
matching Worker and reconcile with the original key. The Worker validates the
release before adopting a cached receipt or confirming an acknowledgement.
Recovery rechecks it after reading the journal and before a business query.
A changed policy, executor or journal cannot redirect that query to a replacement.

Activities use one dispatch attempt, with no automatic write retry after a lost
reply. Uncertain Actions keep their credit hold. Reconcile by the original key with
`await engine.reconcile(run_id, action_id, command_id="query-1", query=True)` or
verified manual evidence. A cross-Run scoped tool/argument guard remains until
Workflow History adopts evidence and acknowledges the journal. Received evidence
alone cannot clear the guard. Cancellation stops new dispatch; late observations
remain evidence and cannot replace a cancelled terminal result.

History persists model/tool evidence before decision/result adoption. Download it
from the Client and use the package-level replay entry point, which selects the
implementation registered for the recorded Workflow type.

```python
from relf_agent import replay_temporal_history

history = await handle.fetch_history()
await replay_temporal_history(history, namespace=client.namespace)
```

Preserve the original namespace. Execution-end and other scoped proofs require it.
Real worker kills after external commit, lost-receipt reconciliation and repeat
controls are acceptance probes. They establish these tested boundaries, not
arbitrary external exactly-once execution.

This preview keeps business-terminal Run Workflows open for receipt replay/late
evidence; command registry capacity is finite (4096). History compaction,
Continue-As-New, retention, cross-deployment quotas, recovery administration,
enterprise identity and deployment failover remain unimplemented. Use separate
queues/retained registrations for trials and inspect actual History/service state.

The current default scoped Worker preserves one first pure cancellation of an
original submitted target after normal command capacity is full. Synchronous Run
reservations use the original Registry's bounded Signal/Query observations;
confirmed legacy Workers keep their original Update path and limits. Session
commands retain their original transport. The default scoped Registry also
provides one repeatable pure drive identity per original submitted target.
Default Parent repeats recover original evidence under a Temporal History patch;
old Workers retain their original drive behavior. It does not cover scoped manual
confirmation or guarantee unlimited History.
See the [capacity contract](../architecture/specs/temporal-recovery-capacity-contract.md#default-scoped-first-cancellation)
for identity, retry, compatibility and remaining gates.


In dev16 the same facade can be borrowed by A2AApplication with PostgresInbox; see [async handoff](async-handoff.md). Workflow state is initialized before Queries/Updates can arrive. Actual dev15 Run/registry History replay remains compatible. dev17 extends the execution subset through an explicit orchestration release; native identities remain unchanged.

Effect confirmation through a reconciler cannot prove a lost handler has stopped. A parent retains escrow when remote stop remains uncertain, even after effect credits have been settled. Recovery/remote-stop administration is a future contract. Native default History replay remains independent of the opt-in composition release.

Dev21 registers pure custom ContextBuilders through an additive release and a
separate History snapshot; default native context remains compatible. See
[custom context](temporal-custom-context.md).

## Session data modes

| Mode | Worker registration | Scope |
| --- | --- | --- |
| [History conversation](temporal-sessions.md) | `enable_sessions=True` | History coordinates Turns and stores the conversation by default. |
| [Bounded external reads](temporal-session-data-reads.md) | Register `session_store` or a `session` binding with writes off | Stateless native Agent or sequential Workflow. |
| [External save-v1](temporal-session-data-writes.md) | Register the data source and enable both `enable_sessions` and `session_writes` | Native Agent or sequential Workflow with one fixed source and namespace. |
| [Composite tree-v1 / save-v2](temporal-session-trees.md) | Also register `session_topology=CompositeSessionTopology()` | Supported root and member addresses on the orchestration release. |

External stores provide data. The original Workflow History owns admission,
ordering and recovery. Registering a store alone does not enable durable writes.

## Control failure diagnostics

Unexpected child-control failures retain the original `child_control_failed` result and retry behavior. The Worker emits a warning through `relf_agent.temporal_control_activities`, with structured `child_control_failure` metadata: a fixed operation label, bounded static traceback locations, real RPC status and up to four wrapped cause codes from a fixed allowlist. Unknown codes are reported as `unknown`. Request bodies, Scope, exception messages/details, locals and absolute file paths are excluded. Known RALF errors retain their existing codes without this extra warning.

Diagnostic collection and logging failures cannot replace the original control response. Business cancellation continues to propagate. These logs are observations, not execution or recovery evidence; original Run/Action/Session receipts remain authoritative. Selected Coding Histories still require their matching immutable Worker.
