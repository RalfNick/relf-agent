# Durable Local Sessions

Start with one Agent and the default SQLite conversation. A Session serializes
its Turns, retains their original Run references and supports explicit recovery.
Colocated Session and execution records share the same SQLite connection and
Coordinator; the facade does not implement another execution authority.

The later sections cover existing composite and remote data options. Temporal
has a separate [Session guide](temporal-sessions.md); deployment combinations and
uncompleted acceptance gates remain in the [support matrix](phase3-support-matrix.md).

## Open and continue

```python
from relf_agent import Agent

# model is an explicitly configured Provider. No model call occurs when opening.
async with Agent(model=model, db_path=".ralf/runs.sqlite") as agent:
    session = await agent.open_session("customer-42", command_id="open-42")
    first = await session.submit("My order is 123", command_id="turn-1")
    observed = await first.wait()
    if observed.snapshot.state == "succeeded" and not (await session.status()).busy:
        second = await session.run("What was the order?", command_id="turn-2", wait_timeout=10)
        print(second.snapshot.state, second.snapshot.result)
    else:
        # Resolve the original Turn's approval, input or recovery before a new Turn.
        print(observed.snapshot.state, await first.pending())
    ref = session.ref.to_dict()
```

For a bounded observation, use `observed = await first.wait(wait_timeout=10)`.
If `observed.wait_reason == "observation_timeout"`, the original Turn is still
running: keep `first.ref`, and wait on `first` again or use its existing controls.
Do not submit the next Turn merely because the wait returned. Even a terminal Run
can briefly leave the Session busy while its host or existing obligations settle.
Observe `session.status()` until idle before the next Turn; a successful snapshot
does not release the lane. If busy persists, inspect the original Run and pending
work rather than bypassing the lane or repeatedly submitting new commands. Approval/input
pauses likewise require handling the original Run; waiting does not approve it.
Across a restart, reopen the original Runtime/database and explicitly resume
the saved RunRef as described in [reconnect](agent-api.md#wait-controls-and-reconnect).

`run` returns WaitResult; use submit for AgentRun with `.turn` (TurnAdmission).
Each accepted Turn has a stable turn_id, increasing turn_seq, original binding
revision, input digest and RunRef. Coordination also fixes the Runtime authority_locator; reconnect with the original locator, not an unregistered alias. Duplicate command_id returns the exact original
Turn/receipt. Reusing it with changed input, budget, ref or deadline conflicts. History is read
through the existing Session/context ports; this does not claim real recall quality.

Native Agent Sessions also accept bounded [image Turns](vision-inputs.md#在-session-提交图片).
The image is pinned for that Turn and its recovery. Later Turns receive the
previous prompt text and accepted result through the usual history.

Shared Runtime uses `await agent.open_session(...)` or
`await runtime.open_session(AgentHarness(definition), session_id, command_id=...)`.
`runtime.attach_session(SessionRef.from_dict(ref))` observes the existing route.
Attach/status/turns do not resume work. Use the original RunRef and explicit
resume/approve/cancel/reconcile; human control is not a new Turn.

## SQLite admission and recovery

On the first writable open, the current source derives a candidate ID index
from existing Runs in one transaction. Allow time for this one-time scan on a
large database. A read-only opener uses the original scan on older databases.
SQLite triggers update candidate IDs in the same transaction as the Run,
including writes by older clients. Admission, outstanding effect checks and
delegated shutdown still inspect the original Run and Scope. A terminal Run can
still block a new Turn while a child, tool receipt or physical stop is pending.

## Set a business deadline for a Turn

`session.submit()` and `session.run()` accept `deadline_at` on Local when the
execution Store supports [persistent deadlines](local-execution-policy.md#存储与-schema).
Pass an absolute UTC timestamp in seconds. Save that value with the command ID
so retries after a disconnect recover the original Turn and receipt.

```python
from time import time

cutoff = time() + 300
turn = await session.submit("Prepare the order update", command_id="turn-3", deadline_at=cutoff)
observed = await turn.wait(wait_timeout=2)
```

The Run uses the earlier of `cutoff` and the host's configured Run deadline.
Approvals are bounded by the original Run deadline. `wait_timeout` only limits
this observation. A deadline can stop new dispatch and drive the Run into
cancellation. The Session remains busy while a handler or an unresolved effect
still holds the original Turn. A deadline that has already passed can produce a
Turn receipt, but that Turn cannot dispatch work.

The same input applies to Local Agent, sequence, graph, Team and dynamic DAG
Sessions and to Local Sessions backed by an external conversation store.
Scoped Temporal and non-Coding public deployment Sessions accept the same input
for Agent, sequence, graph, Team and dynamic DAG Turns. [Temporal deadline setup](temporal-sessions.md#为-turn-设置绝对业务期限)
See the [Local acceptance record](../architecture/reviews/2026-12-03-local-session-deadlines.md).

## Busy, binding and rebind

```python
from relf_agent import SessionBusy

try:
    run = await session.submit("Next request", command_id="next-1")
except SessionBusy as busy:
    original = runtime.attach(busy.run_ref)
    print(await original.pending())
```

Busy rejects durably with the original RunRef and `.receipt`; replaying that same
command stays rejected after the blocker completes. A new attempt uses a new ID.
Busy does not create a second Run or increment seq. Reject receipts identify the
rejected proposed Run; its original blocker is `busy.run_ref`.
For example, if `turn-2` was rejected while `turn-1` was still running, finish
the original Turn, confirm the Session is idle, then retry as `turn-2-retry-1`.
Replaying `turn-2` retrieves its saved rejection rather than creating work.

Opening fixes the declaration and resolved manifest. Moved defaults never silently
upgrade existing Sessions. Original receipt replay precedes current model resolution;
new input with missing original components refuses; successfully resolved changed manifests produce durable binding rejection receipts. Restore them or rebind
explicitly while idle:

```python
updated = await session.rebind(
    new_definition,
    expected_binding_revision=session.ref.binding_revision,
    command_id="rebind-1",
)
```

Rebind is a durable CAS, retaining old declarations/receipts and affecting future
Turns only. Use the returned entry/ref; a stale handle cannot submit a new Turn,
but its accepted command still replays and its history remains observable.
Changing resource/namespace requires a new Session/explicit branch, not rebind.
Idle native↔composite rebind is supported on the same actual conversation address.

## Composite conversations

```python
from relf_agent import AgentSpec, GraphNode, GraphWorkflowSpec, Runtime

# engine is a configured LocalEngine with its colocated SQLiteMemory default.
async with Runtime(engine, owned=True) as runtime:
    graph = GraphWorkflowSpec("support", [GraphNode("answer", agent=AgentSpec("a", "Help"))])
    session = await runtime.create_agent(graph).open_session("customer", command_id="open")
    run = await session.submit("Investigate this issue", command_id="one", budget=64)
    result = await run.wait(wait_timeout=10)
    print(result.snapshot.state, result.snapshot.result)
```

The default root conversation uses plain host SQLiteMemory on the execution
connection. An explicit host resource may select an allowed root namespace.
Child bindings remain selected independently. Team/nested child Runs and parallel
graph nodes retain their existing isolated Session addresses; sequential graph
nodes retain their existing shared Session address. Intermediate messages can
therefore coexist with the root final message for sequential graphs.

Before composite success, the existing execution transaction appends one root
assistant message with `task` equal to the original Turn input and `content` equal
to the final composite result. Its stable ID is `run_id + ':turn:result'`.
Actual saved-content confirmation, a `session_turn_result_committed` event and Run
success commit together. Save or commit failure rolls them back; previously
committed child/tool evidence survives. Cancelled/failed Turns invent no final
message. This records whole-turn results; it does not rewrite later member inputs
or establish model recall quality. Use explicit context/bindings for application
history semantics.

### Authorized root namespaces

```python
from relf_agent import LocalEngine, Runtime, SessionBindingResource, SQLiteMemory, SQLiteStore

store = SQLiteStore(".ralf/runs.sqlite")
memory = SQLiteMemory(store)
resource = SessionBindingResource(
    memory, namespaces=(None, "support", "sales"), default_namespace="support"
)
engine = LocalEngine(
    store, providers={"default": model}, tools=tools, conversation_resource=resource
)
async with Runtime(engine, owned=True) as runtime:
    agent = runtime.create_agent(graph)
    support = await agent.open_session("customer", namespace="support", command_id="support")
    sales = await agent.open_session("customer", namespace="sales", command_id="sales")
```

`model`, `tools` and `graph` are application-configured. Omission uses the host
resource default; explicit None selects None if authorized. The option is
composite-only; native/sequence retain existing leaf Session bindings.
The borrowed resource must be SessionBindingResource with actual colocated
SQLiteMemory; remote/foreign connections refuse. The Engine owner manages its
actual Store connection. SDK/factory and dev37 Profile JSON/TOML assembly are supported.
Use `components.conversation_resource` with `adapter="colocated-session"` and
`config={"namespaces": ["support", "sales"], "default_namespace": "support"}`.
The built-in factory borrows the existing execution connection; it accepts no path
or backend declaration. Validation precedes Store creation; building alone leaves
schema1, while a valid configured composite open enables4.

```python
from relf_agent import Runtime, load_catalog

catalog = load_catalog("runtime.toml")
async with Runtime.from_profile(catalog.default, ".ralf/runs.sqlite") as runtime:
    session = await runtime.create_agent(graph).open_session("customer", command_id="open")
    result = await session.run("Question", command_id="one", budget=64)
```

Use `await Runtime.afrom_profile(...)` for async factories. `ComponentRegistry`
accepts explicit sync/async factories for this kind; their resources obey the
existing owned/borrowed lifecycle and actual colocated validation. New declarations
are rejected by old SDKs; absent-component Profile1/2 identities stay unchanged.

`relf init my-sessions --template sessions` creates an offline installed example.
Its run command returns an immutable reference containing the original Turn and
Profile identity. Resume resolves that original Profile, validates the persisted
Turn and reconnects without another submission. Pure status uses the scoped
read-only reader and works with unavailable model configuration. Retain original
Profiles and code for recovery; reference files are not an execution authority.

Binding revisions fix resource identity, allowlist/default and selected namespace.
Each configured composite Run independently records that original descriptor in
the same Turn admission transaction, including an explicit None selection. Missing
or inconsistent admission evidence refuses dispatch and final save; upgrading a
database to schema4 does not reinterpret its genuine legacy Turns.
Changes prevent new dispatch on that original release; restore configuration or
explicitly rebind while idle on the same address. Original command replay and
pure observations retain original references/evidence.

The parent Session ID is the canonical storage key, for example
`ralf-session-v1:["support","customer"]`. Members derive their existing addresses
from that ID so same-ID roots cannot share node history across namespaces.
Explicit member namespace bindings remain independent. Default None IDs remain
original. Storage namespaces under trusted Scope do not supply enterprise identity
or resource ACL.

SQLite COMMIT failures are handled inside the rollback boundary. If rollback
itself fails, the Store preserves the original error and refuses further use;
close/reopen and restore original references for recovery. Uncommitted state cannot
be used as successful completion evidence.

## 从 Local Session Turn 的检查点建立分支

在同一个 SQLite 执行库中，静态图或动态 DAG 的 Session Turn 结算后，可从保留的节点检查点启动新 Session。传入一个尚未使用的 `session_id`。动态 DAG 还需传入原节点的 `plan_revision`。

```python
source = await runtime.aattach(source_turn_ref)
branch = await source.fork_from_checkpoint(
    "review", session_id="review-alternative", command_id="fork-review"
)
branch_session = runtime.attach_session(branch.turn.session)
waiting = await branch.wait_for_control(wait_timeout=30)
```

分支沿用源 Turn 的 Scope、namespace 和固定组件版本。新 Session 从 Turn 1 开始，继承源 Turn 之前已确认的会话回复，并复用所选检查点的已采纳节点。后续节点使用新 Run、额度、Action 和审批。源 Turn 的最终回复、之后的 Turn、成员执行历史以及原效果回执均留在源会话。分支成功后可以继续在 `branch_session` 提交新 Turn。

会话、继承的回复、分支 Run 和原提交回执在同一事务中保存。以同一命令重提会返回原分支。会话前缀按最多 100 个先前 Turn、100 条已确认回复和编码后 1 MiB 校验。当前覆盖同库 SQLite 的组合会话。

[静态图](static-workflows.md#在-local-和-temporal-从检查点启动独立-run) · [动态 DAG](dynamic-dag.md#从历史计划启动独立分支) · [验收记录](../architecture/reviews/2026-12-03-local-session-checkpoint-forks.md)

启用 `model_continuation=True` 和 `CompleteModelHistory(scope="session")` 后，同库 SQLite 分支还会继承源 Turn 入场前、同一绑定修订已确认发布的原生模型往返。匹配沿用原成员路径和 Provider 身份。分支的新往返进入目标自己的流，分支首轮与后续 Turn 共用该流。再次创建分支时，按原顺序继承上游前缀及自己已发布的往返。原生继承证据另有 1 MiB 上限，与普通回复分别计量。

首次成功接受原生历史分支时，SQLite 在同一事务激活 Schema 17。参数校验失败会回滚升级和目标会话。已激活的数据库需使用支持 Schema 17 的 Reader 和 Runtime；回到旧版本时使用激活前的数据库备份。 [验收记录](../architecture/reviews/2026-12-03-local-native-session-checkpoint-forks.md)

## 从 scoped Temporal Session Turn 建立分支

History 托管的 scoped Temporal 会话使用同一个 `fork_from_checkpoint(..., session_id=...)` 入口。源静态图或动态 DAG Turn 必须结算，并由原 Coordinator 采纳终态。动态 DAG 可指定原节点所在的退役计划版本。使用 `await runtime.aattach_session(branch.turn.session)` 恢复分支会话，继续提交新 Turn。

分支 Coordinator 核对命令登记、源 SDK 执行实例、原 Turn 和固定绑定，从源 Run History 取得该 Turn 开始时使用的会话快照。它将审核后的节点证据写入 History，随后以新 Session 的首个 Turn 启动分支。Worker 更换后，同一命令返回原回执，分支可从原审批接续。检查点证据包上限为 1 MiB。

用 `relf_agent.build_temporal_worker` 或 Runtime Assembly 启动 Worker，用包级 `replay_temporal_history` 回放。 [验收记录](../architecture/reviews/2026-12-03-scoped-temporal-session-checkpoint-forks.md)

## 从公共 Temporal Session Turn 建立分支

公共部署的 History 会话同样使用 `fork_from_checkpoint(..., session_id=...)`。来源与目标保持同一 Scope、Session namespace、发布配置和 Registry 4。源静态图或动态 DAG Turn 应已完成退役，并由原 Coordinator 采纳终态。新会话 ID 必须未使用。

Registry 先登记分支请求。目标 Coordinator 核对源 Run 的会话快照和节点结果，再登记首个 Turn，由同一 Registry 为该 Turn 分配执行名额。容量不足时，调用抛出 `CapacityExceeded`，异常携带原 `receipt`。容量释放后，用原 `command_id` 和相同参数再次调用即可继续，已接受的分支直接复用原快照和回执。

部署使用含 `deployment_session_checkpoint_fork_protocol` 的新 Worker 发布。当前来源限于普通文本且无补偿节点的非 Coding 静态图或动态 DAG，外置根会话需要相应发布能力。 [外置根会话](#从外置根会话建立-temporal-分支) · [部署容量与退役](deployment-admission.md#从检查点启动公共部署分支) · [验收记录](../architecture/reviews/2026-12-03-public-temporal-session-checkpoint-forks.md)

## What occupies the Session

Approval, nonterminal intent, actual handlers/threads and unknown tool writes keep
the lane busy through close/restart. Composite occupancy walks original parent/child
records (4096 identities,16 levels), verifies ownership and includes graph frame
lifecycle. A terminal parent alone cannot release active/unknown descendants.
A succeeded Turn also requires confirmed final Session append matching the
original result/message_id. Failed
before successful result intent need not invent an assistant message.

`await session.status()` is a pure evidence-based eligibility observation;
`await session.turns(after=0, limit=100)` returns up to1000 ordered records.
The latest owner pointer advances atomically on the next explicit admission/rebind,
not on a timer or observation. Run state, real execution quiescence, save confirmation
and unknown effects are separate conditions. No queue or TTL lease is supplied.
Explicit resume/evidence controls may wake the original authority's terminal
housekeeping to adopt child evidence and mark quiescence. Observation remains
pure; terminal maintenance never reopens a cancelled parent or reexecutes effects.

Session entry close only detaches. Shared Runtime and existing RunHandles retain
H2a ownership/observation behavior. After Runtime close, use original code/components,
SQLite file and explicit SessionRef/RunRef reconnect; no new defaults or dispatch
are chosen by queries. Port/factory implementations must finish synchronously
inside the owning execution transaction. Mutation methods return None, save evidence is an actual bool, and read methods return concrete finite JSON data; deferred results are rejected without entering them.

## Resource safety and schema versions

SessionKey fixes trusted workspace/principal, canonical physical resource digest,
namespace and ID. Only SQLiteMemory sharing the actual execution connection is
allowed, optionally through an authorized SessionView. All sequence steps share
one namespace; composite root selection uses a host allowlist. Address aliases
cannot register separate routes. Raw submit is
refused on registered addresses even while idle; explicit Turn admission holds
the scoped permit and original acceptance transaction.

The first valid native/sequence Session open enables schema2. The first successful
default composite open or idle rebind enables schema3. Configured conversation
descriptors atomically enable schema4. Ordinary databases stay schema1. Readers
support1/2/3/4; dev31 and earlier refuse2, dev34 and earlier refuse3, and dev35 and
earlier refuse4 before execution. Busy/mismatched/failed admission does not upgrade.
Preparation never downgrades4.
This is an explicit opt-in one-way compatibility boundary: keep upgraded code for
an activated database, or use a separate schema1 database for old executors.
Failed first acceptance rolls back activation. There is no automatic downgrade.

`SessionAdmissionStore` is an optional, replaceable authority-bound port; custom
stores expose create_session_admission and must share the real transaction owner,
backend identity, raw-route protection, legacy query and save evidence. This does
not make arbitrary database adapters or independent Redis/PG coordinators compatible.
Composite support additionally advertises exact integer `session_admission_version=2`
or3 on the ExecutionStore and implements the optional
`relf_agent.session_ports.CompositeSessionAdmissionStore.prepare_composites()->None`.
It must complete in the owning transaction and preserve monotonic activation and
rollback. The original port remains compatible; lazy or foreign-owner extensions
refuse before acceptance. Atomic SQLiteMemory append returns a positive completed
revision and must have actual saved-data evidence, rather than merely acknowledge.
Configured conversations additionally require exact marker3 and the optional
`ConversationSessionAdmissionStore.prepare_conversations()->None`. Schema4 is a
semantic compatibility fence for original-resource validation; base tables/DTOs
remain unchanged. Marker2 retains default composite support.

Shared remote routing/admission, durable FIFO,
input continuation, handoff, Temporal shared Sessions and full H2b remain separate
capabilities in the [remaining checklist](remaining-work.md). See the current
[Turn deadline](#set-a-business-deadline-for-a-turn) for Local execution.

## 远程持久会话：dev38／H2b4a

原生 Agent／顺序 Workflow 可通过已有 SessionBindingResource 和绑定目录使用
RedisMemory／PostgresMemory。它们保存会话数据；Local SQLite Coordinator
仍独占 Run、Turn、审批和预算的执行权威。异步客户端用 RuntimeBuilder.abuild
装配，或按既有 owned/borrowed 生命周期创建：

```python
from relf_agent import (
    AgentBindingDescriptor,
    AgentDefinition,
    AgentSpec,
    BindingSelection,
    SessionBindingResource,
)

# backend is an initialized RedisMemory or PostgresMemory; catalog and engine
# use the same trusted Scope. The caller owns this borrowed async backend.
catalog.register(
    "session",
    "history",
    "1",
    SessionBindingResource(backend, namespaces=("support",), default_namespace="support"),
)
definition = AgentDefinition(
    AgentSpec("support", "Help the user"),
    AgentBindingDescriptor(session=BindingSelection.ref("history", "1")),
)
agent = runtime.create_agent(definition)
session = await agent.open_session("customer", command_id="open")
run = await session.submit("Help me", command_id="one")
result = await run.wait(wait_timeout=10)
if result.snapshot.state == "waiting_reconciliation":
    print(await run.pending())
    await run.resume()  # original output and stable message ID; no business-tool replay
    result = await run.wait(wait_timeout=10, terminal_only=True)
```

所有顺序步骤必须使用同一后端、namespace 和回执协议。为了阻止不真实的
backend_id 别名绕过准入，同一 Scope 内已登记的远程物理会话地址会保守阻断
其他后端的直接提交。独立存储需要不同 namespace 或 Session ID。此规则只
覆盖同一执行权威，不能在两个独立 Coordinator 之间共享可写会话。

保存分为原 Run 日志中的意图、派发和核验回执；append 返回的 revision
本身不能确认成功。连接失败、CAS 冲突或未得到有效回执会暂停为
waiting_reconciliation，每次显式恢复最多尝试一次保存。先按原 message_id
查询；已保存且内容匹配时只补记回执，不重新追加，也不重跑模型／工具。

取消后的未知保存仍占用 Session；终态的显式 resume 只查询已有保存意图，
不追加新消息，也不把 cancelled/failed 改成 succeeded。status/turns 只读
原权威证据，不检查远程当前可用性或数据保留情况。保存到远程和提交本地
终态不是跨库原子事务：取消或本地提交失败时，远程可能已保存一条观察消息。

自定义后端需声明精确整数 session_receipt_version=1，并实现
inspect_message(scope, physical_session_id, message_id)。返回完整有限 JSON：
scope、session_id、message_id、当前 revision，以及 None 或包含正整数
revision 和原 message 的 receipt。查询必须是同一原子快照且按消息 ID
有界读取；SessionView 负责授权 namespace 投影和返回校验。原 read/append
接口和默认 colocated 路径保持兼容。

成功接受远程 Session 首次原子启用语义 schema5；dev37 及更早代码拒绝
此数据库。未使用该能力的 schema1/2/3/4 不升级。自定义 admission Store
需声明 session_admission_version=4，并提供同步、同事务完成的
prepare_remote_sessions 与 remote_owner 扩展。dev39 接通远程复合根会话；跨权威租约和耐久 FIFO 继续另行验收。[Local 业务期限](#set-a-business-deadline-for-a-turn)沿原执行存储生效。

## 远程复合根会话：dev39／H2b4b

Local Graph（串行／并行／直接转换）、Team、动态 Plan／DAG 和嵌套流程
可使用显式 conversation_resource 的 receipt-v1 后端。根会话与成员绑定
独立：成员保留原有工具、上下文及会话；根最终消息记录原任务、最终结果和
复合定义名称。默认 SQLite 的原子保存保持原行为。

```python
from relf_agent import Runtime, SessionBindingResource

# backend is an initialized receipt-v1 Session port. Caller owns this borrowed client.
engine.conversation_resource = SessionBindingResource(
    backend, namespaces=("support", "research"), default_namespace="support"
)
async with Runtime(engine, owned=True) as runtime:
    agent = runtime.create_agent(graph_or_team_or_dynamic_definition)
    session = await agent.open_session("customer", command_id="open")
    run = await session.submit("Investigate", command_id="one", budget=128)
    result = await run.wait(wait_timeout=10)
    if result.snapshot.state == "waiting_reconciliation":
        print(await run.pending())
        await run.resume()
        result = await run.wait(wait_timeout=10, terminal_only=True)
```

既有 session-resource 工厂也可配置宿主根资源，沿用异步客户端的 owned
生命周期和环境变量引用：

```toml
schema_version = 1
[default]
name = "app"
version = "1"
[[profiles]]
name = "app"
version = "1"
[profiles.providers.default]
adapter = "offline-echo"
[profiles.components.conversation_resource]
adapter = "session-resource"
[profiles.components.conversation_resource.config]
namespaces = ["support", "research"]
default_namespace = "support"
[profiles.components.conversation_resource.config.backend]
adapter = "redis"
[profiles.components.conversation_resource.config.backend.config]
url_env = "RALF_REDIS_URL"
backend_id = "app-conversations"
prefix = "ralf-conversations"
```

使用 await Runtime.afrom_profile(load_catalog(path).default, db_path)；同步
工厂在创建数据库前拒绝远程异步客户端。PostgreSQL 使用同一 backend 槽，
adapter="postgres"，config 包含 dsn_env、backend_id 及按需 initialize。

最终结果由原 Interpreter／Team Policy／Plan Verifier 采纳，先在原 Run
记录保存意图和独立 workflow/orchestration 标记，再执行远程保存。未确认
时保留该结果；重启恢复直接保存／核验，不再次选择计划、调用验证器或子 Agent。
原 Run 仍独占成功提交，远程写入和本地提交之间没有跨库事务。

message_id 固定为 run_id + ':turn:result'；终态 resume 只查询原意图。
未知保存／实际后代／工作线程仍占用会话，取消／失败不会被升级为成功。
Session status/turns/pending 只读持久证据。idle native↔composite rebind
可以复用同一真实远程地址和 namespace，原绑定修订与历史继续可观察。

首次成功接受该能力原子启用 schema6，dev38 及更早版本拒绝读取。自定义
admission Store 声明 session_admission_version=5 并实现同步同事务
prepare_remote_composites；仍包含原 schema5 native 及 colocated 扩展。
没有启用的新数据库保留原 schema1–5。跨权威会话租约、Temporal 绑定／
共享会话、耐久 FIFO 和完整 H2 继续待交付。[Local 业务期限](#set-a-business-deadline-for-a-turn)沿原 Run 生效。


## 从外置根会话建立 Temporal 分支

使用同一个 `fork_from_checkpoint(..., session_id=...)` 接口。启用外置 Session 树的静态图和动态 DAG 可以继承源 Turn 开始时在 History 中采纳的**有界根页面**。源 Root 读取遵循原 `RecallQuery`，分支不会再次读取源地址。内部 Context 将已固定的源页面和分支后续读取的根页面分别呈现，并校验来源、数据集、Scope 和修订。

在同一数据集和 namespace 下提供未使用的新 Session ID。目标 Session 的根和私有成员地址从新身份派生。每个业务 Turn 只向其自身地址写入，并继续使用原版本校验和回执。继承的页面保存在分支 History，供后续组合 Turn 使用。

分支同时继承源 Turn 中实际子 Run 已采纳的有界私有页面。若本轮同一私有地址被多次读取，采用最低的已确认修订。只向成员自身投影对应路径、定义及数据集的页面，后续 Turn 在同一绑定修订下继续使用这些证据。重新绑定后，成员按新修订使用自己的私有历史。History 根会话也可独立为每个 Agent 绑定外置私有存储。

Scoped Worker 复用既有 Session 树装配。公共 Registry 4 需要含 `deployment_session_external_checkpoint_protocol` 的发布，容量等待和重试与普通公共分支一致。成员页面继承需要 `deployment_session_member_checkpoint_protocol`。 [根会话验收](../architecture/reviews/2026-12-03-external-temporal-session-checkpoint-forks.md) · [成员会话验收](../architecture/reviews/2026-12-03-member-temporal-session-checkpoint-forks.md)


## 从模型原生历史创建 Temporal 分支

创建原会话时启用 `model_continuation=True` 和 `CompleteModelHistory(scope="session")`。
从已结算的静态图或动态 DAG 使用原有的 `fork_from_checkpoint(node_id, session_id=...)`。
动态 DAG 还需传入检查点对应的 `plan_revision`。目标 Session ID 必须可用。
公共 Registry 4 需使用带 `deployment_session_native_checkpoint_protocol` 的发布。

分支继承源 Turn 入场时已发布的完整模型往返，包括工具调用、工具回执和模型
续接内容。匹配由原成员路径、Agent 声明及 Provider 续接身份确定。首次分支
与后续 Turn 都按原顺序组装这些消息，继续遵守 Context 预算和容量限制。
原工具动作及其执行状态由源 Run 持有。重连和重复提交通过原命令取回已接受的
分支回执。

目标 Session 的新发布进入自己的历史流。使用 SQLite 等外置数据时，目标只在
自身地址追加自己的完整往返，继承前缀保留在分支 History 中。
换绑后的 Turn 使用新绑定修订。 [开发与验收记录](../architecture/reviews/2026-12-03-native-temporal-session-checkpoint-forks.md)
