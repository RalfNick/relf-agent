---
title: API 与 CLI 参考
description: 查询 Agent、Session 与 CLI 的常用签名，区分 Local 与 Temporal 的等待、控制和关闭行为。
locale: zh
slug: api-reference
sources: [docs/api-reference.md, docs/agent-api.md, docs/session-api.md, docs/user-input.md, docs/sdk-model-tools.md, docs/recovery-guide.md, docs/runtime-assembly.md, docs/getting-started.md, docs/agent-stream-updates.md, docs/managed-async-nodes.md, docs/temporal-managed-nodes.md, docs/node-adapter-contracts.md, docs/http-tools.md, docs/fan-out-workflows.md, docs/bounded-loop-workflows.md, docs/close-diagnostics.md, docs/static-workflows.md, docs/http-run-controls.md, docs/temporal-agent-api.md]
---

这里汇总 a21 常用 SDK 和 CLI 入口。完整程序从[连续应用教程](/zh/docs/app-tutorial/)开始，Provider 装配见[模型与工具](/zh/docs/models-tools/)，各后端的契约见[运行与部署](/zh/docs/operations/)。

## 定义和可运行入口

以下名称从 `relf_agent` 导入。

| 入口 | 常用签名或默认值 | 含义 |
| --- | --- | --- |
| `AgentSpec` | `AgentSpec(name, instructions, tools=(), provider="default", version="1", max_decisions=8, max_context_chars=32000, model_credits=1, output_schema=None)` | 不可变声明。工具名须在宿主注册；没有 `run` 或 `open_session` 方法。 |
| `Agent` | `Agent(*, model, tools=(), name="assistant", instructions="Answer the request", db_path=".ralf/runs.sqlite", definition=None, stream_updates=None)` | 显式传入 Provider 的独立异步 Facade，创建并拥有 Runtime。 |
| 共享宿主的 `Agent` | `Agent(runtime=runtime, definition=spec)` 或 `runtime.create_agent(spec)` | 借用已有 Runtime 及其固定组件，不再同时传 `model` 或 `tools`。 |
| `Runtime` | `Runtime(engine, *, owned=False, authority_locator=None, close_timeout=30, close_policy="drain")` | 在一个事件循环托管 Local 执行；默认借用注入的 engine。 |
| `LocalEngine` | `LocalEngine(store, providers=..., tools=..., ...)` | 底层执行权威。`submit` 记录意图，调用者显式推进。 |
| `ToolRegistry` | `tools.tool(effect="read_only", ...)` / `tools.register_function(function, effect=..., ...)` | 注册 Python 函数并从支持的类型生成参数 Schema；仍须明确效果分类和宿主授权。 |
| `ModelProvider` | 有限 JSON `identity` 字典；`async complete(messages, tools) -> ModelResponse` | 结构化协议，无须继承基类。Provider 提出输出或 `ToolCall`，引擎授权并执行工具。 |

建议定义命名为 `spec`，可运行入口命名为 `agent`。修改提交的声明（例如 `output_schema`）会改变请求摘要；工具和 Provider 注册身份固定在接受时的 release 中。变更组件用于新任务，恢复旧 Run 须保留原组件。

`Runtime.from_profile(profile, db_path, *, builder=None, scope=None, ...)` 拥有构建的组件装配；`await Runtime.afrom_profile(...)` 支持异步工厂。组件注册见[运行装配](repo:docs/runtime-assembly.md)，托管与关闭见 [Local Agent 契约（英文）](repo:docs/agent-api.md)。

独立 Agent 的非空工具必须是 `ToolRegistry`，且每个工具明确声明效果类别；`tools=[function]` 不携带注册元数据，会在建库前拒绝。只有 `definition=None` 才选便捷默认定义；显式空字符串、容器、布尔值等无效定义会拒绝，不悄悄换成默认 Agent。

## submit、run 与 wait

下表 Facade 方法均须 `await`；提交业务意图必须提供 `command_id`。

| 方法 | 返回值 | 默认值与行为 |
| --- | --- | --- |
| `agent.submit(input, *, command_id, budget=32)` | `AgentRun` | 持久提交并唤醒托管执行，保留 `.ref` 和 `.receipt`。 |
| `agent.run(input, *, command_id, wait_timeout=None, terminal_only=False, budget=32)` | `WaitResult` | submit 后 wait，不直接返回业务输出。 |
| `run.wait(*, wait_timeout=None, terminal_only=False)` | `WaitResult` | 观察已提交事实。默认无观察超时，遇终态或人工／恢复暂停即返回。 |
| `run.wait_for_control(*, wait_timeout=None)` | `ControlWaitResult` | 等待可操作请求、终态或观察超时。用 `.controls` 读取本次可处理的请求。 |
| `run.status()` | `RunSnapshot` | 只读观察：`state`、`result`、`error`、`pending`、`actions`、`state_revision`。 |
| `run.events(*, after=0, limit=1000)` | `RunEvent` 列表 | 有序事件；用最后一个 `seq` 继续翻页，`event_id` 为 `run_id:seq`。 |
| `run.diagnostics()` | `RunDiagnostics` | Snapshot、原 manifest、release digest、预算和可选工作流详情。 |

`WaitResult` 包含 `ref`、`snapshot`、`wait_reason`、`observed_at`。原因值为 `state_reached`、`control_available`、`observation_timeout`。读取 `observed.snapshot.result` 前先检查 `observed.snapshot.state`；暂停或观察超时不等于业务成功。`terminal_only=True` 会等待穿过暂停，通常需要明确的观察超时。

`wait_timeout` 和 Runtime 关闭期限接受有限、非负秒数；布尔值、NaN／inf、负数及无法表示为有限秒数的整数会被拒绝。`terminal_only` 必须为布尔值。`Agent.run` 与 Local／Temporal Session.run 在提交前验证这些观察选项；拒绝时不创建 Run／Turn、命令回执或额度预留，有效重试可复用未受理 ID。

取消 wait 的 await 不会取消业务执行。明确取消须 `await run.cancel(command_id=...)`；取消也不回滚远端效果。

原始 engine 的返回类型与推进方式不同：

```python
# 位于 async 函数中；engine 和 spec 已装配。
handle = engine.submit(spec, "Check INC-001", command_id="request-001", budget=32)
snapshot = await engine.drive(handle.run_id)
print(snapshot.state, snapshot.result)
```

`engine.submit(...)` 同步返回 `RunHandle(run_id, receipt)`，不会开始执行；`await engine.drive(...)` 在完成或暂停时返回 `RunSnapshot`。不要混用 `RunHandle`、`AgentRun` 和 `WaitResult`。无状态 Facade 提交拒绝共享 `session_id` 和 `queue=True`，共享会话请使用显式 Session。

## 可恢复事件与展示流

这两个方法**直接返回可异步迭代、可关闭的订阅，不在调用处 await**；用 `contextlib.aclosing` 确保提前结束时关闭观察。

| 方法／类型 | 使用方式与契约 |
| --- | --- |
| `run.subscribe_events(*, after=0, page_size=100, follow=True, poll_interval=0.1, read_timeout=30, max_events=None)` | 原 Run 的持久事件。记录有 `.event` 和 `.cursor`；读取成功交付的 `.cursor.token` 用于重连。 |
| `run.stream_updates(**options)` | 接受相同订阅选项，返回 `AgentStreamEvent`：`.kind`、`.authoritative`、`.data`、`.cursor`。 |
| `EventCursor.from_token(token)` | 恢复原 Scope／Run 的游标；不使用另一任务或作用域的 token。 |
| `StreamedModelProvider(base_provider, chunk_chars=128)` | 包装实际支持 `stream` 的 Provider；不先 complete 再重复发出流式调用。 |
| `StreamUpdatePolicy()` | 显式选择模型文本和工具进度展示；默认每 Attempt 最多 64 条 delta、合计 64 KiB、每条 4 KiB。 |
| `await emit_tool_delta(json_value)` | 从原异步 Tool Attempt 显式报告进度。返回 False 不代表业务无效果，也不能授权重做写操作。 |
| `handle.stream_tree_updates(after=cursor, follow=False)` | 读取根 Run 和已登记子 Run。每行含 `.path`、`.event`、`.cursor`。用 `RunTreeCursor.from_dict()` 恢复已保存的游标。 |
| `await handle.workflow_progress()` | 从原 Workflow 读取节点进度和计划修订。 |

`follow=True` 会等待后续事件并穿过审批／输入暂停；有界历史读取使用 `follow=False` 或 `max_events`。`read_timeout` 只限制一次来源读取，整体观察期限用 `asyncio.timeout(...)`。只有成功交付的记录推进游标；提前关闭、超时或取消只停止观察，不隐式取消／恢复业务，不关闭借用 Runtime。

展示默认关闭，须在**新 Run 的固定组件**中选择 `StreamUpdatePolicy`，模型另用 `StreamedModelProvider`，async 工具显式调用 `emit_tool_delta`。共享 Agent 使用 Runtime 的固定策略。可在 JSON／TOML 用 `components.stream_updates` 配置有界策略。需要模型增量时，使用流包装器或注册返回流包装器的 Provider 工厂。`model_delta`／`tool_delta`／`gap` 不具权威性，`model_end`／`tool_end` 只表示原响应／回执或未知事实已记录；最终结果仍检查 Snapshot 和原效果证据。不是 reasoning、任意 stdout 或逐记录 Workflow 数据流。

完整离线代码、重连和流重放见[运行与部署](/zh/docs/operations/)。

## 持久 Session

| 需 await 的方法 | 返回值／契约 |
| --- | --- |
| `agent.open_session(session_id, *, command_id)` | `AgentSession`，含 `.ref`（`SessionRef`）和开会话 `.receipt`。普通原生 Agent 路径不传 namespace；显式选择 namespace 属于独立的复合定义契约。 |
| `session.submit(input, *, command_id, budget=32)` | `AgentRun`，其 `.turn`（`TurnAdmission`）保留原 Turn／Run 身份。 |
| `session.run(input, *, command_id, wait_timeout=None, terminal_only=False, budget=32)` | `WaitResult`，观察语义与 Agent 相同。 |
| `session.status()` | `SessionSnapshot`，提交新 Turn 前检查 `.busy`。 |
| `session.turns(*, after=0, limit=100)` | 有序 Turn 记录，支持的 limit 最大为 1000。 |
| `session.rebind(definition, *, expected_binding_revision, command_id)` | 空闲状态下执行 CAS 后返回新 `AgentSession`；后续 Turn 使用其返回引用。 |
| `session.aclose()` | 只分离此入口，不关闭共享 Runtime。 |

Session 保留一个未完成 Turn，审批、用户输入和未知效果都可能占用它。仅有终态 Snapshot 不能证明会话空闲。向旧问题所属的原 Run 回答，再确认 Session 空闲，才提交新 Turn。完整用法见[会话与记忆](/zh/docs/sessions-memory/)、[持久用户输入](/zh/docs/user-input/)和 [Session 契约（英文）](repo:docs/session-api.md)。

## pending 与控制

`await run.pending()` 返回当前待处理记录，可能为空，也可能包含子任务。先检查 `kind`。`auxiliary` 代表上下文、记忆或保存等工作，不能直接批准。需要等待人工处理时，使用 `observed = await run.wait_for_control(wait_timeout=10)`。

- `control_available` 时，`observed.controls` 包含可处理的请求。按每项的 `ref` 找到真正发起请求的任务，再调用 `owner = await runtime.aattach(RunRef.from_dict(item["ref"]))`。根任务此时仍可能为 `running`。
- `state_reached` 表示已到终态。`observation_timeout` 表示本次等待到期。两种情况下 `controls` 均为空元组，请检查 `observed.snapshot.state`。普通 `wait()` 返回的 `WaitResult` 没有 `controls`。

### Temporal 审批后仍看到旧状态

[固定源码](/zh/docs/installation/#安装固定源码)中，同一 Runtime 内相同 RunRef 的活跃句柄共享已验证快照。`wait(wait_timeout=0)` 只读缓存。`status()` 与 `diagnostics()` 各自返回本次查询结果，更低的 `state_revision` 无法覆盖较新缓存或更新其 `observed_at`。

控制已生效后，迟到的旧审批不能再次成为可操作请求。`pending()` 遇到过期结果会刷新一次，仍旧过期就返回空列表。`wait_for_control()` 在原期限内继续查询。到期时可能返回控制前的快照和原时间戳，请勿据此重复审批。传输层的 `TimeoutError` 会直接抛出。[Temporal 观察契约](repo:docs/temporal-agent-api.md#observation-and-explicit-controls)

### 向原任务提交控制

| 对原所有者调用的 await 方法 | 返回值／契约 |
| --- | --- |
| `run.approve(action_id, target_digest, *, command_id, approved=True)` | `CommandReceipt`，将审阅决定绑定到原 Action 和 digest；`approved=False` 为拒绝。 |
| `run.send_input(pending_id, target_digest, value, *, command_id, expected_state_revision=None)` | `CommandReceipt`，value 必须符合原问题 Schema；可选 revision 增加状态检查。 |
| `run.reconcile(action_id, result, *, command_id)` | `CommandReceipt`，根据已核实业务证据确认未知效果，不得编造成功来解除阻塞。 |
| `run.cancel(*, command_id)` | `CommandReceipt`，记录明确停止决定。 |
| `run.resume()` | `AgentRun`，唤醒原托管执行，不产生新的提交或控制回执。 |

审批取待处理项的 `action_id` 和 `digest`；输入取 `pending_id` 和 `target_digest`。托管 Facade 控制会唤醒原根 Run，已应用的输入回复继续原 Run。Local 的原始 `engine.approve` / `engine.send_input` 和 CLI 控制仅记录决定，之后还需显式 drive／resume。闭环见[输入回复步骤](/zh/docs/user-input/)和[审批与恢复](/zh/docs/recovery/)。

## 身份、回执和重连

| 身份／记录 | 保留目的 |
| --- | --- |
| `command_id` | 可信 Scope 内的一次不可变请求或决定。同 ID、相同请求回读原回执；修改输入、定义、预算或决定会冲突。新意图使用新 ID。 |
| Run ID / `RunRef` | 原执行权威、Scope、release 上的一次执行。用 `run.ref.to_dict()` 保存，`RunRef.from_dict(...)` 重建。 |
| `SessionRef` / Turn | 原会话地址、绑定修订、Turn 顺序与其 Run；回复／控制不是新 Turn。 |
| `action_id` / digest | 被审阅或核验的精确操作提案。 |
| `InvocationContext.effect_key` | 宿主注入的稳定下游效果身份；下游须真正遵守幂等／查询契约。 |
| `CommandReceipt` | `command_id`、`run_id`、`kind`、`record_state`、`apply_state`、`outcome`。持久记录／应用不等于业务成功。 |

每个 Run／Action／digest／决定使用独立、稳定的控制 ID；重试同一决定时重用该 ID。不能用固定的 `approve-1` 批准后续所有动作。`Scope(workspace="default", principal="local-owner")` 来自可信宿主，不提供企业身份认证。

重建匹配的 Runtime 后，用 `await runtime.aattach(saved_ref)` 重连。Local 也支持同步 `runtime.attach(saved_ref)`，Temporal 客户端要求异步连接。连接和查询仅用来观察。若需推进原任务，显式调用 `await run.resume()` 或提交所需控制。保留原数据库或 Temporal 服务与匹配的 Worker，`RunRef` 只保存地址与身份。

## 资源归属和错误

Agent／Runtime 使用 `async with`。独立 Agent 关闭自己创建的 Runtime；借用 Agent 的关闭只分离入口。Local Runtime 排空托管工作，仅 `owned=True` 才关闭 engine；`LocalEngine` 拥有 Store／Coordinator。直接注入的 Provider、客户端及其他借用组件仍由原所有者关闭；Profile Builder 可以显式拥有资源。

Temporal 客户端只支持 `close_policy="detach"`。关闭客户端后，Worker 仍可继续执行，取消任务须另行提交控制。

Local 关闭默认 `drain`，超时为 30 秒。`aclose()` 返回 `CloseReport(state, parked, owned)`。`CloseIncomplete` 保留报告和关闭责任，应保留资源并重试 `aclose()`。`close_policy="cancel"` 提交取消并等待实际受管理工作收尾；两种策略都不证明远端写已回滚。

owned Agent 在分离入口前验证关闭参数和调用来源；预检拒绝后入口仍可用。一旦真实关闭开始，即使等待超时或取消也停止新请求，并保留原清理责任供重试。异步资源在其创建事件循环上使用和关闭；资源回调重入关闭不是外部并发关闭观察。上下文正文错误保持主要错误，不被关闭预检失败替换。

| 信号 | 下一步 |
| --- | --- |
| `ValidationError` | 修正 Schema、选项或不支持的组合后再试。 |
| `IdempotencyConflict` | 回放原请求，或为真正的新意图使用新命令 ID。 |
| `DefinitionMismatch` | 恢复原组件／配置发布和执行权威。 |
| `BudgetExceeded` / `AgentLimitExceeded` / `CapacityExceeded` | 查看原账本和执行／准入上限；执行 credits 不代表货币。 |
| `AuthorizationDenied` / `NotFound` | 检查可信 Scope 和原 Run／引用，不绕过执行权威。 |
| `SessionBusy` | 沿 `.run_ref` 找原 Turn；拒绝有 `.receipt`。完成原 Turn，确认 idle 后用新 ID 发起新尝试。 |
| `SessionBindingMismatch` | 恢复原绑定，或空闲时显式 rebind。 |
| `RuntimeClosed` / `ExecutionHostFailed` | 重连，或修复原宿主后显式 resume；查询不会重启执行。 |
| `snapshot.error` / 暂停状态 | 查看持久失败／pending 证据。成功返回的观察也可能描述失败的业务任务，不一定抛 SDK 异常。 |

类型化异常继承 `RalfError`，通过 `.code` 识别。CLI 错误默认以 JSON 输出到 stderr，退出码为 2。业务结果仍以 Snapshot 为准，CLI 调用成功不等于任务成功。

## CLI 查询和控制

全局选项放在子命令前：`--db` 默认为 `.ralf/runs.sqlite`，`--format` 默认为 `json`，`--format text` 输出可读视图。`--config runtime.toml` 与 `--factory module:callable` 是互斥的可信装配选择；修改／恢复命令必须保留同一数据库和原装配。

```bash
relf --version
relf --help
relf run --help
relf send-input --help
```

| `relf [全局选项]` 后的命令 | 结果／推进方式 |
| --- | --- |
| `init my-agent --template config` | 在新目录创建离线 starter，随后按其 README 运行。 |
| `run --spec agent.toml --input hello --command-id hello-1 --budget 32` | 须提供 `--config` 或 `--factory`；提交并推进到完成／暂停。JSON 输入改用 `--input-json`。 |
| `run ... --submit-only` | 返回序列化 `RunHandle`，不推进。 |
| `preview --spec graph.json` / `preview --run RUN_ID --compare 0` | 查看声明拓扑，或从 Local SQLite 比较已采纳的动态 DAG 计划。 |
| `status RUN_ID` | 只读 JSON Snapshot；text 格式改为检查摘要。 |
| `inspect RUN_ID` | 只读发布、预算、待处理证据和操作提示。 |
| `events RUN_ID --after 0 --limit 1000` | 只读有序事件页，下一页从最后 `seq` 继续。 |
| `approve RUN_ID ACTION_ID --digest DIGEST --command-id DECISION_ID` | 记录审批回执；`--reject` 记录拒绝。随后显式 `resume RUN_ID`。 |
| `send-input RUN_ID PENDING_ID --digest DIGEST --value-json '"answer"' --command-id REPLY_ID` | 记录符合 Schema 的回复；可加 `--expected-state-revision N`，随后显式 resume。 |
| `resume RUN_ID` | 按原装配推进原 Run。 |
| `cancel RUN_ID --command-id CANCEL_ID` | 记录停止决定，不回滚效果。 |

`status`／`inspect`／`events` 直接只读本地 SQLite 权威，不导入工厂，也不是通用 Temporal 检查入口。完整 CLI 操作见[用户输入](/zh/docs/user-input/)或[快速开始](/zh/docs/quickstart/)，回归和协议命令见[测试与评估](/zh/docs/testing/)。更广的可选查询见[仓库 API 索引](repo:docs/api-reference.md)。

## 新增节点、HTTP 与接入检查入口

| 入口 | 契约与使用路径 |
| --- | --- |
| `GraphNode(executor=..., config=...)` | 显式选择组件；不得同时声明 Agent、普通 tool 或 transform。见[完整离线流程](/zh/docs/workflows/) |
| `NodeExecutorSpec`／`NodeExecutorRegistry.register(spec, component)` | 显式 effect、input/config/output Schema、版本、审批与 cost；组件提供非空有限 JSON 对象 identity 和 async execute；queryable_write 必须有 async reconcile，其他效果类别可选 |
| `execute(input, config, context)` | 完整有限 JSON 输入、独立对象配置、原 InvocationContext；`reconcile` 返回 EffectObservation 或 None，`EffectObservation(None)` 表示已确认 JSON null |
| `workflow_executors` | LocalEngine／TemporalRuntime 的 SDK 参数，以及 Local／Temporal Profile 的组件角色；默认 adapter 为 `identity` |
| `HTTPToolSource(method=..., query_parameters=..., allow_empty_204=False)` | 固定 POST／PUT／PATCH JSON 或 GET 查询。空 204 须显式接受且仍校验输出 Schema。见[集成示例](/zh/docs/integrations/) |
| `FanOutDAGPlanner` | 初始 DAG 为每项分配稳定索引键，支持可选汇总成员。见[编排示例](/zh/docs/workflows/) |
| `BoundedLoopPolicy` | 同时选择 Planner 与 PlanVerifier，每轮只消费已采纳结果。见[编排示例](/zh/docs/workflows/) |
| `CloseIncomplete.diagnostics` | 读取 `schema_version`、`stage`、`ownership`、`blockers` 和 `retry_action` 等。见[关闭与重试](/zh/docs/operations/) |
| `components.stream_updates` | adapter `bounded` 的四个有界字段；[配置与观察](/zh/docs/operations/) |
| `AdapterContractSuite(role="node-executor")` | core N01–N10；默认不执行、缺少控制不认证；[CLI 与 fixture](/zh/docs/testing/) |

节点注册表借用组件，真实资源按原 owned／borrowed 生命周期收尾。Temporal 受管理节点限于显式无会话组合，不能从同名 SDK 端口推断后端完全对等。更完整的签名与边界见[Local 节点](repo:docs/managed-async-nodes.md)、[Temporal 节点](repo:docs/temporal-managed-nodes.md)和[检查端口](repo:docs/node-adapter-contracts.md)。
