# Ordered framework alignment roadmap

## 用同一 SDK 制品运行九组离线对照

准备五个隔离 Python 环境，每个都用 pip 安装同一份 RELF wheel。各环境还需要
对应实验的依赖。LangGraph 环境使用 SQLite Checkpointer，OpenAI 环境同时
运行交接、专家工具及二级审批，structured 环境包含 LangChain 和 OpenAI Agents
SDK。依赖版本见各实验文档及最近的验收记录。

在包含评测脚本的源码目录执行：

```bash
python -m evals.framework_matrix --wheel /ABS/relf_agent-candidate.whl \
  --output /ABS/new-framework-evidence \
  --python langgraph=/ABS/langgraph/bin/python \
  --python autogen=/ABS/autogen/bin/python \
  --python openai=/ABS/openai/bin/python \
  --python agentscope=/ABS/agentscope/bin/python \
  --python structured=/ABS/structured/bin/python
```

入口保留各组原用例和三次重复设置。它先核对五个环境实际导入的 SDK、
安装记录中的 wheel SHA-256 和已安装模块字节。输出目录保留单组报告、
运行日志及 `matrix.json`。通过条件为 240 项对照和三项独立专家派发检查。
这些实验使用确定性的模型夹具，证据覆盖所选交接、编排和恢复行为。
两层审批组会在启动子进程前核对本版共享夹具的固定摘要。复现旧报告时，应使用
该报告原始评测输入及参考框架版本。
[两层审批夹具清单](../evals/specialist_approval_comparison/inputs.json)
第十二版诊断 SDK 的九组对照和独立派发检查已通过，另有 12 项检查点分支
对照通过。[验收记录](../architecture/reviews/2026-12-03-integrated-alignment.md#第十二版-sdk-的框架对照门禁)

## 护栏的独立对照

本地 .56 候选与 OpenAI Agents SDK 0.26.1 完成 36 项护栏检查。对照记录
各阶段实际发生的模型调用、待审批项和写入，也检查工具结果拒绝与替换后的
模型输入。[复现与分阶段结果](harness-guards.md#与-openai-agents-sdk-的同场景对照)

同一 .56 wheel 使用上节入口，在五个隔离环境复跑了原九组对照，共 240 项
通过，另有三项独立专家派发检查通过。RELF 自有的 49 项 Local／Temporal
护栏测试也在隔离安装中通过。

## 实测对照：2026-12-02

静态图可在 Local 和 Temporal 读取节点采纳检查点。Local 并行节点沿父图保存，Temporal 通过原节点事件重建。 [静态图检查点](../architecture/reviews/2026-12-02-static-node-checkpoints.md)

动态 DAG 可用节点事件的版本和身份读取当次采纳检查点，查看节点状态、结果摘要和共享状态。此批覆盖 Local 与 Temporal 的动态 DAG。 [节点采纳检查点](../architecture/reviews/2026-12-02-workflow-node-checkpoints.md)

动态 DAG 的版本检查点可读取补丁或重规划前的节点进度、结果摘要和共享状态。 [动态 DAG 状态检查点](../architecture/reviews/2026-12-02-workflow-plan-checkpoints.md)

动态 DAG 已支持按采纳版本读取原拓扑和声明摘要。Local 读取 SQLite 中的原采纳记录，Temporal 在新 Worker 上从原 History 重建。 [动态 DAG 版本观察](../architecture/reviews/2026-12-02-workflow-plan-revisions.md)

独立静态图和动态 DAG 可从保留的节点检查点启动分支。开发源码覆盖 Local、scoped Temporal、普通公共协议 2 和 Coding composition 公共协议 3。Local 同库 SQLite 与 scoped Temporal History 托管的 Session Turn 也可创建新会话分支。公共 Registry 4 的非 Coding 会话也可在退役后建立独立会话分支。外置会话分支可继承原 Turn 当时的有界根页面，以及各成员独立采纳的私有页面。 [Local 会话分支](session-api.md#从-local-session-turn-的检查点建立分支) · [Scoped 会话分支](session-api.md#从-scoped-temporal-session-turn-建立分支) · [公共会话分支](session-api.md#从公共-temporal-session-turn-建立分支)

动态 DAG 可使用无需模型的人工问题成员，且可用公共 Run API 修订待派发节点，保留原问题和回复回执。 [验收](../architecture/reviews/2026-12-03-dynamic-human-workflow.md)

Local 与 Temporal 静态图可直接声明人工输入节点，以 Schema 校验后的回答继续执行。 [用法](user-input.md#在静态图中直接等待人工输入) · [恢复验收](../architecture/reviews/2026-12-03-workflow-human-input-node.md)

Local 同库 SQLite 会话也可从静态图和动态 DAG 的检查点续接原生模型历史。已验证分支后的连续 Turn、二次分支和跨进程审批恢复。 [Local 原生历史分支](../architecture/reviews/2026-12-03-local-native-session-checkpoint-forks.md)

Temporal 会话分支可同时续接源 Turn 入场时已发布的完整模型原生历史。工具调用、回执和续接内容保留原顺序，目标拥有独立的历史流。 [原生历史分支](session-api.md#从模型原生历史创建-temporal-分支)

静态图、动态 DAG 和 Team 可按字段声明条件 reducer，让业务自行选择状态更新。
LangGraph 和 RELF 使用相同输入完成两项并行合并对照。
[验收](../architecture/reviews/2026-12-03-conditional-reducer.md)

共享状态可显式清空累积字段，并在后续节点继续追加或累加。使用同一输入与
LangGraph 的节点输出做了重置对照。
[验收](../architecture/reviews/2026-12-03-state-overwrite.md)

静态图的受管理 reducer 节点支持应用自己的 Python 归并函数。函数执行沿原
审批及 NodeExecutor 执行记录，状态读取和回放使用已采纳结果。
[验收](../architecture/reviews/2026-12-03-managed-state-reducer.md)

动态 DAG 也可选择宿主已注册的 Python reducer 成员。来源顺序与外层状态写入
许可在采纳前检查，派发后由原 CAS 版本保护。
[动态归并验收](../architecture/reviews/2026-12-03-dag-state-reducer.md)

Team 可用原成员调用 ID 按顺序归并业务结果，Local 与 Temporal 都可在
归并审批处恢复。[团队归并验收](../architecture/reviews/2026-12-03-team-state-reducer.md)

有界循环可以执行多节点 Workflow，并从已采纳结果选择下一轮反馈字段。
[循环反馈验收](../architecture/reviews/2026-12-03-loop-feedback.md)

CLI 和 SDK 增加离线编排预览，支持静态依赖及动态成员可视化，可选核对
Profile 声明和输入 Schema。[编排预览验收](../architecture/reviews/2026-12-03-workflow-preview.md)

Local CLI 可从原 Run 读取已采纳的动态 DAG。SDK 可用 Local 或 Temporal 的
两个版本生成节点增删、声明变更与 Mermaid 图。
[计划版本预览验收](../architecture/reviews/2026-12-03-adopted-workflow-preview.md)

新增 AgentScope SDK 的本地审批恢复实验。沿用相同订单和业务台账，
分别记录写请求、回执查询和实际业务变更。
[RELF／AgentScope 对照](recovery-comparison.md#agentscope-sdk-的同场景对照)

MCP 可读取资源和提示模板。当前 SDK 支持 HTTP 和 stdio，明确选定的条目
可沿原工具审批及恢复路径使用。
[MCP 内容接入](mcp-http.md#读取-mcp-资源与提示模板)

MCP 标准进度可沿原工具事件流展示，HTTP 续接保存原调用的进度关联。
[MCP 进度验收](../architecture/reviews/2026-12-03-mcp-progress.md)

修订源码包附带评测脚本和依赖声明。用同一个隔离安装的 RELF wheel
复跑 LangGraph、AgentScope、AutoGen 和 OpenAI Agents SDK 的固定离线对照，
共 90 项通过。[合并验收](../architecture/reviews/2026-12-03-integrated-alignment.md)

第四版诊断包沿用固定输入，补齐未知效果、补偿、类型化交接、专家工具
和结构化输出的同包复验。九组对照共 240 项通过，另有三项专家派发
检查通过。[第四版候选的逐组结果](../architecture/reviews/2026-12-03-integrated-alignment.md#第四版候选的参考任务与对照)

现有离线对照覆盖 [LangGraph 写入恢复](recovery-comparison.md)、[AutoGen 团队](team-comparison.md)、[OpenAI Agents SDK 交接](handoff-comparison.md)与[主 Agent 调用专家](agent-tool-comparison.md)。专家对照验证了原增量、类型化输入和跨进程审批，独立探针确认当时的 wheel 缺少专家派发前审批，开发源码随后增加了[专家启动前审批](orchestration.md#在专家启动前审批)。[新版两层审批对照](agent-tool-comparison.md#专家与业务的两层审批)覆盖两侧同场景的批准、两类拒绝以及重新加载原审批。AgentScope 的对等任务、真实模型质量和独立采用继续验收。下文各次复核描述其当时快照。

## 有界迭代默认组合：2026-11-10

开发基线 `085c0f5` 的本批增量为显式 `BoundedLoopPolicy`：同一不可变策略复用原 Planner／PlanVerifier 和 Dynamic DAG 修订，执行已有成员并检查原已采纳结果，最多32轮，不满足最终条件则失败。它补默认迭代接入路径，保留 Local／Temporal 原单一执行权威及各自组合边界，不放开静态图的环或 Team 重复成员限制。直到条件成立不等于业务正确，普通结果检查也不等于共享状态 reducer。

本批所选源码／准确安装、恢复与真实服务子集已通过，完整应用及配置见[有界执行与结果检查](bounded-loop-workflows.md)，准确成绩见[独立验收](../architecture/reviews/2026-11-10-bounded-loop.md)。原 Fan-Out、推荐组合、Alpha、官网和已推源码各按原快照解释，不因本批接口存在扩大资格；下方原复核正文保留。完整循环图／共享状态合并、模型／工具参数增量、复合流、多模态、生态治理及外部采用仍分别开放，不据此宣称达到或超过其他框架。

## 当前复核：2026-11-10

开发源码基线为 `aa77b90`，与 `ec23ae5` 均已登记推送到 `codex/callable-preview-fixes` 并保留 `[skip ci]`。公开 main、官网、推荐安装组合和历史 Alpha 继续按各自快照解释，不能根据源码分支推导它们包含新能力，见[当前交付](current-delivery.md)。

Local／Temporal 已有 DAG、团队、动态规划和嵌套基础；Temporal executor 不再整体列为缺失。当前已交付子集是无会话的静态串并行 executor 图、显式 Agent 混合图及原 Team／Dynamic 嵌套，配有显式工厂、原 History／预算／审批／回执恢复和所选容量背压证据。Session／Turn／成员会话树／跨 Turn 历史、Coding composition、部署准入和含 executor 图的 parent completion policy 仍需按[Temporal 节点范围](temporal-managed-nodes.md)拒绝或另行验收，不由已有基础推导完成。

本批选择显式 `FanOutDAGPlanner`，补有限列表分发、稳定结果映射和可选汇总成员的默认接入路径，继续复用原 DAG 与父子执行权威；所选源码／准确安装、恢复与真实服务子集已通过，完整R项与更广组合仍开放。用法见[有界批处理](fan-out-workflows.md)，准确证据见[本批验收](../architecture/reviews/2026-11-10-fan-out-planning.md)。原默认 planner 表、原包与推荐组合保持，不推送或公开发布本批增量。

与 LangChain／LangGraph、AgentScope 的剩余差距主要是通用循环／共享状态合并、完整模型／工具／子图增量、多模态、默认集成、长期应用治理与外部采用证据。普通汇总成员不等于通用共享 reducer，模型／工具进度也不等于逐记录 Workflow 数据流。当前官方参考、版本范围及本批选择见[2026-11-10 对齐复核](../architecture/reviews/2026-11-10-framework-alignment.md)；没有对等任务或性能实验支持整体达到／超过这些框架。完整 R01–R26 和真实质量门槛保持各自状态。

## 历史复核：2026-11-05

基线更新为开发分支 `e317a48`，已推送且保留 `[skip ci]`；公开 main 与各安装包仍按各自快照解释。Local 通用受管理异步节点已经补齐，不再作为整体缺失项。Temporal executor、循环／reducer、逐记录数据流、多模态、生态／应用治理与对等质量仍开放。最新逐项比较及本轮接入边界维护见[能力复核](../architecture/reviews/2026-11-05-framework-alignment.md)，准确交付见[当前入口](current-delivery.md)。

以下2026-10-29及更早状态保留历史语义，不作为当前待办或远端状态。

**历史执行顺序（2026-10-29）：** 依据用户更新目标，先冻结[生命周期／事件／增量流第一批](../architecture/reviews/2026-10-29-stream-batch-freeze.md)，再降低已有入口的开发成本，随后验收固定默认任务；每批只交付一条主线。直接 Tool 节点草稿不混入本批，不按协议或适配器数量认定框架对齐。

## 历史复核：2026-10-29

当前基线为本地提交 `19dcc60`，远端仍为 `2f1b5b5`；包括多个 a8 后维护修复，与原 a8 两包分开。
对照全部 R01–R26 的分层状态及实际入口后，基础文本 Agent、常用编排、数据与恢复已有成体系实现，
但完整流式展示／多模态、通用图节点、现成集成、长期运行治理和对等真实质量尚未达到完整对齐。
`19dcc60` 沿既有 H2 契约交付 `AgentRun.subscribe_events()` 和事件数据校验。
后续工作区实现显式启用的模型文本／异步工具 JSON 增量与类型化结束事实，见[增量流指南](agent-stream-updates.md)与[本批验收](../architecture/reviews/2026-10-29-agent-stream-updates.md)；默认关闭，Local／Temporal 各自原权威不变。
当前范围不包含 reasoning／工具参数增量、多模态或 R09 节点数据流。原生文本Agent已追加正常／限额流、观察取消、审批期间Worker重启后重复审批及History重放的[真实Service／安装验证](../architecture/reviews/2026-10-29-temporal-stream-service.md)；高级组合、在途Activity故障与真实写／Journal仍待验收。
整体能力差距与后续优先级仍见[整体能力 review](../architecture/reviews/2026-10-29-framework-alignment.md)，不据此关闭整个 R22 或认定对等质量。

以下早期 roadmap 与按 dev 记录保留历史语义；其中 pending 不覆盖后来已交付的输入续接、
上下文压缩、记忆提炼等子集。当前逐项状态以 [R01–R26 清单](remaining-work.md) 为准，
不以新增 Protocol、适配器数目或局部测试通过宣称框架整体对齐／超越。

dev89完整原生Session历史子集已验收，沿既有纯Harness策略和原Local/Temporal权威补齐单Agent及RAG/Plan/Team的跨轮使用链路；每Agent配置和存储替换有实际恢复证据。旧默认保持，长会话History治理、真实模型质量、外部首次采用及对等框架比较仍开放。见[本批验收](../architecture/reviews/2026-10-13-session-model-history.md)与[完整能力清单](remaining-work.md)。下方早期基线按历史范围保留，不能用其旧缺口否定后续已验收增量。

Dev86 端到端任务评测子集已验收：源码5681 passed／447配置跳过（830.34s）、独立核心安装161；源码三次重复RAG24/24、Plan15/15、Team15/15及安装CLI／SDK例子、旧85默认／原Plan回执兼容与298模块一致通过。复用原执行权威，新增最终模型请求可见引用、实际成员／工具回执、独立Embedding计量和观察式恢复；2项Important／1项Minor经有效RED统一修复。离线／MockTransport不构成真实模型质量；完整H3／M1／R01–R26及外部采用保持开放。见[任务评测指南](task-evaluation.md)与[本批验收](../architecture/reviews/2026-10-13-task-evaluation-chains.md)。

Baseline: dev46 increment, 2026-10-10. The user approved this order after
the capability checklist. Completion requires default behavior, extensibility,
lifecycle/recovery, installed documentation and real evidence per component.
Adding a Protocol or counting passing tests alone does not establish parity.

The [dev23 holistic review](../architecture/reviews/2026-10-08-agent-framework-alignment.md)
sets the architectural guardrails. dev24 closes its three reproduced runtime
issues through [shared decision/evidence rules and recent Session projection](shared-model-context-contracts.md).
dev25 delivers native Agent/sequence H1a; dev26 extends the same six roles to
Local Graph/Team/Dynamic/nesting. dev27 adds selected Session backends and allowed namespaces with actual-address admission. dev28 adds explicit Facts/Knowledge namespace views and source-bound validation. dev29 adds pure Agent completion verification with durable receipt-based feedback. dev30 adds fixed Agent limits under mandatory host caps. dev31 delivers Local stateless Agent/Runtime, independent hosting, pure observation and retryable closing. dev32 delivers colocated native/sequence durable Session/Turn admission and binding revisions. dev33 delivers native/sequence Temporal Agent entry with common async attachment, pinned RPC dispatch and client detach. dev34 adds the registered advanced Temporal facade and actual child control references. dev35 adds colocated Local composite Session Turns with original member bindings and atomic final save. dev36 adds authorized composite root namespaces with separate host resources and original binding checks. dev37 adds root Profile declarations and an installed Session starter with original Profile/Turn reconnection. dev38–39 add remote Session routes; dev40–42 add native/sequence Local managed rule memory, historical summaries and model-selected memory. Temporal bindings, remaining resource roles/selection, advanced/Temporal memory defaults and semantic data quality remain open. dev43 adds recommended Local combinations, deterministic reference excerpts and original-Run artifact projections; full H3 remains open. The [remaining-work audit](remaining-work.md) maps the current gaps;
test coverage and adapter counts alone do not establish AgentScope parity.

Continue the approved order with a cohesive Agent/session entry path, immutable
per-Agent capability bindings and shared backend acceptance cases. Providers,
Context/Memory/RAG/Workspace and service features must compose through that path;
their availability as separate adapters does not complete default usability.

dev44 extends managed compression/offload to Local graph/Team/dynamic/nested Agents and explicit Temporal registration. Preparatory I/O and atomic dispatch admission remain under original Run/History authority, with actual worker recovery and replay evidence. Advanced/Temporal automatic memory writes, semantic defaults, remote artifact defaults and complete H3 remain pending; this increment does not establish framework parity.

| Order | Deliverable | Status / gate |
| --- | --- | --- |
| A1 | Models and typed-tool foundations: native Responses, inference/keyword bridge, reusable managed compatibility scenarios | dev22; subset and evidence in [guide](sdk-model-tools.md) |
| A2 | Unified middleware/events/input continuation, useful default tools and container Sandbox/Workspace | dev23 delivers opt-in middleware and durable-event observation; dev83 delivers a restricted local Docker Sandbox subset; input continuation, broader default tools and other environments remain pending |
| A3 | Managed automatic context compaction, remote artifacts and semantic memory/RAG defaults | pending; source/Scope/budget/TTL plus fact retention and answer/citation quality |
| A4 | Freeze complete final-config real business/planning/RAG/recall tasks, repeat with domestic/international models | pending; explicit credentials/call/output/time bounds and retained reports |
| B1 | Agent Service/streaming API, TUI/Web UI, sessions and resource library | pending; installed application path and external developer acceptance |
| B2 | Channels, background jobs/wakeup/indexing, OTel/metrics/diagnostics | pending; lifecycle/reconnect/idempotency and end-to-end deployment evidence |
| C1 | Local/Temporal feature contracts, multi-process, capacity/History retention and deployment versions | pending; backend capabilities/refusals and real fault/upgrade acceptance |
| C2 | Enterprise identity/ACL, cost/tenant quotas, retention/migration/backups and restore tooling | pending; independent enterprise acceptance, not inferred from SDK scope |
| D | Matched framework scenarios and business-effect recovery comparison | selected local comparisons recorded above; matched live models, broader failure cases and independent integration effort remain open |

For A2, settle the shared input/result/presentation-event semantics and per-Agent
bindings before exposing service APIs or adding more independent templates.
Retain committed Run facts separately from model deltas. For A3, managed async
preparation supplies pure context policies; automatic summaries or memory never
become hidden model calls in pure hooks. Ship versioned recommended defaults for
new releases while preserving original accepted releases.

Each increment must include an installed end-to-end user scenario and one real
component replacement, measuring onboarding, diagnosis and recovery alongside
correctness. A4 remains the complete repeated quality gate; earlier relevant
quality evidence is retained when explicitly configured, and untested live
quality is reported as such. No benchmark or enterprise claim follows from this
roadmap review.

Each layer delivers a role contract, a minimal default, configuration and direct
injection examples, lifecycle/identity/errors, reusable conformance tests and
operator diagnostics. Offline defaults do not pretend to be real intelligence.
Advanced adapters stay optional; original accepted releases remain recoverable.
See [current support](implementation-status.md), [M1 gates](m1-acceptance.md) and
[existing live trial](live-model-quality.md). No parity/superiority claim is made.

## AgentHarness design mapping

The [target AgentHarness](../architecture/viewpoints/harness-runtime.md) implements
this roadmap through five coherent stages. Remaining H1 capability bindings and
H2b remote Session semantics and remaining Temporal binding roles are the next A2 dependencies; colocated native/sequence H2b1 and composite H2b2, native Temporal H2c1 and registered advanced Temporal H2c2 are delivered. H3 is A3 managed default chains;
H4 delivers the remaining A2 environment/cooperation work; H5 spans B1/B2/C1/C2
service and backend governance. A4 real quality evidence runs throughout rather
than waiting until all infrastructure exists. D parity requires matched experiments.
This preserves the approved order while making per-Agent composition concrete.
The [binding contract](../architecture/specs/agent-capability-binding-contract.md)
fixes declarations, host policy limits, original-release recovery and backend refusal.
The [Facade/Session contract](../architecture/specs/agent-facade-session-contract.md)
sets H2 prerequisites: execution hosting independent of waiters, observation-only
wait/cancel boundaries, durable reject-if-busy Sessions, binding revisions and
owned/borrowed drain/reattach. Durable Turn FIFO is a later opt-in capability;
initial queue requests are refused. [Naming and source comparison](../architecture/reviews/2026-10-08-agent-harness-facade.md)
uses the user-selected local AgentScope 2.0.10dev commit rather than inferring
behavior from the previous v2.0.9 overview. [H1a/Local H1b](agent-bindings.md) cover native Agent/sequential Workflow and
Graph/Team/Dynamic/nesting with six selectable roles and versioned assembly.
dev27 adds Local Session backend/namespace/address admission; dev28 adds scoped Facts/Knowledge; dev29 adds pure completion verifier bindings. Temporal bindings, other resource selectors, H2 SessionAdmission and
full Agent/Runtime Facade remain pending. Local stateless H2a is delivered in dev31; no parity is inferred.

Dev44 extends Basic/Knowledge data context to Local graph/Team/dynamic/nesting and registered Temporal Agent children. Actual Workflow History owns auxiliary phase evidence, with single-attempt writes/summaries and immutable snapshot validation. Advanced automatic memory writing, final default-model semantic quality, environment capabilities and full H3 are still open; no AgentScope parity claim.

Dev45 closes the Local advanced rule/model-selected memory/default composition gap, with node-scoped original evidence, terminal root/child recovery and process-death coverage. Temporal memory writes and semantic memory/task quality remain separate pending gates.

Dev46 adds explicit Temporal History-managed grounded memory and five scoped per-Agent binding roles across actual composite members. Worker recovery/replay evidence does not establish semantic memory quality or whole-framework parity. [Scope and acceptance](temporal-memory-bindings.md).

当前 dev62 增量已把 Temporal 纯完成验证接入原节点／回执／记忆链路。dev58–61 的 Facts／Knowledge 范围、History Sessions 和数值限制，连同 verifier 构成八类 Temporal 绑定。下一依赖为 DecisionPolicy 与外置 Session／环境角色、输入续接和治理；完整 R01–R26、A/B/C/D 门槛继续以剩余清单为准。完成绑定子集和 scripted 恢复不代表 AgentScope 整体对齐或真实质量通过。

Dev63接通原生及高级Temporal纯DecisionPolicy，形成九类每Agent绑定。默认与纯策略可替换、原History恢复闭环分别验收；外置Session/环境角色、H3质量、H4/H5和对等外部采用仍待交付，不能以绑定数或回归测试推断整体对齐。


dev65 增加 Temporal Session 有界读依赖，仍缺外置会话写和跨 Turn 路由；不能据此宣称完整第十类绑定或 AgentScope 整体对齐。


Dev67 adds original Temporal Parent root/private Session trees with source-once data,
explicit replaceable topology, fixed per-member resources and actual-handler end evidence.
This narrows the distributed persistence gap for Graph/Team/Plan/DAG/nesting; it does not
establish AgentScope parity. Remaining configuration, environment/Runner, lifetime and
enterprise governance, live-quality and external-adoption gates remain in
[the capability list](remaining-work.md). Final delivery evidence is separate from
scripted provider tests in [dev67 acceptance](../architecture/reviews/2026-10-11-temporal-session-trees.md).
