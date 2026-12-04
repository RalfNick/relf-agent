# Relf-Agent 文档

2026-11-10 框架对照更新见[LangChain／AgentScope／AutoGen 比较](../architecture/reviews/2026-11-10-framework-comparison.md)；固定 HTTP 写方法见[工具指南](http-tools.md)。这不改变原推荐组合。

> 2026-11-01 示例交付更新：[本地资料助手首版已按所选门槛验收并冻结](local-documents-assistant.md)，提供精确制品与完整安装／审批／恢复流程。本批维护候选与首版原包分别固定，准确版本以当前交付入口为准。

本轮唯一推荐包、精确提交／哈希、安装命令、支持矩阵和剩余状态见[当前交付入口](current-delivery.md)。本地候选已组合事件／展示流、连续应用及组件替换、Local无模型Tool配置与必要维护修复；不与原Alpha或历史私有包混用资格。

2026-11-10新增[有界执行与检查](bounded-loop-workflows.md)私有候选 `0.1.0a8+loop.1f1b6e386ee578cd`，复用原Dynamic修订与Local／Temporal执行权威。源码／准确安装各692项、各2项真实Service和15条运行依赖检查通过；完整成绩见[验收](../architecture/reviews/2026-11-10-bounded-loop.md)。它不替换原推荐组合或原FanOut候选。

2026-11-10新增[有界批量工作流](fan-out-workflows.md)私有候选 `0.1.0a8+fanout.b4d9e82927e77bf2`，复用原DAG与Local／Temporal执行权威。源码／准确安装各498项、仅运行依赖15条及真实Service各2项通过；完整离线成绩与范围见[本批验收](../architecture/reviews/2026-11-10-fan-out-planning.md)。它不替换原推荐组合。

2026-11-09容量背压／关闭诊断维护包已冻结为 `0.1.0a8+capacity.c5a29d8fa601a9ec`，所选源码／准确安装各884项、同5项Service及运行依赖16条检查通过，sdist重建464产品一致；完整离线15685通过／913条件跳过、零失败／错误，本轮有限维护已验收。它不替换11月1日推荐SDK／应用组合，使用前按[快照简表](current-delivery.md#先选择交付快照)选择。

资料助手首版及此前维护源码e94c57c已合入main；后续源码、推荐SDK／应用与各批验证包保持各自精确版本，先按[当前交付简表](current-delivery.md#先选择交付快照)选择。已推开发源码和本轮仅本地维护不等于更新了推荐包、官网或公开发行。安装见[资料助手交付](local-documents-assistant.md)；独立采用与历史资格继续分开记录。

[项目首页](../README.md) · [示例目录](../examples/README.md) · [贡献指南](../CONTRIBUTING.md)

可靠、可扩展的智能体全生命周期框架。a6统一使用发行名`relf-agent`、导入`relf_agent`与CLI`relf`；原版本及其入口保留当时身份，见[名称与兼容边界](project-naming.md)。

第一次使用按“安装 → 首用教程 → 核心概念 → 选择功能指南”阅读。这里按使用任务组织现有文档；出现某项功能的链接表示有对应指南，支持范围仍以[实现清单](implementation-status.md)及各指南为准。

## 开始使用

| 文档 | 解决的问题 |
| --- | --- |
| [当前本地交付](current-delivery.md) | 唯一推荐制品、安装、支持与待办 |
| [首次独立业务接入](independent-onboarding.md) | 自有模型／工具、审批和原进程恢复验收 |
| [0.1.0a8 历史修复候选](releases/0.1.0a8.md) | 中断清理修复、独立制品与冻结门禁 |
| [Alpha 8 验收清单](alpha8-validation-status.md) | 本地安装和外部待办 |
| [0.1.0a6入口统一](releases/0.1.0a6.md) | 新导入、CLI与独立制品 |
| [Alpha 6验收清单](alpha6-validation-status.md) | 本地结果和外部待办 |
| [0.1.0a5历史改名候选](releases/0.1.0a5.md) | 发行名、导入与CLI兼容及独立制品 |
| [Alpha 5验收清单](alpha5-validation-status.md) | 本地结果和外部待办 |
| [0.1.0a4历史候选](releases/0.1.0a4.md) | 近期修复、独立原包与有限首版范围 |
| [Alpha 4 验收清单](alpha4-validation-status.md) | 实际本地／Linux结果和未完成发布步骤 |
| [0.1.0a3 历史候选](releases/0.1.0a3.md) | 新品牌／PyPI 元数据、精确制品与原有功能边界 |
| [Alpha 3 验收清单](alpha3-validation-status.md) | 本地结果与尚未执行的远端／上传步骤 |
| [PyPI 发布准备](pypi-publishing.md) | 账号、Trusted Publisher、手动门禁与公开安装核对 |
| [0.1.0a2 Alpha 范围与候选](releases/0.1.0a2.md) | 首版范围、已测平台、实验性能力及本地制品／公开发行边界 |
| [Alpha 2 验证与待处理](alpha2-validation-status.md) | 当前门禁、历史失败、未定位问题、待验证平台与公开发行关口 |
| [可复现发布门禁](release-gate.md) | 固定制品、离线依赖、精确测试集合、平台矩阵及失败证据 |
| [安装与环境](installation.md) | 源码／wheel 安装、可选依赖和安装排障 |
| [第一次使用](getting-started.md) | 生成独立工程，完成提交、审批、跨进程恢复 |
| [提交前预览编排](static-workflows.md#提交前预览编排) | 查看依赖与成员，校验声明和样例输入 |
| [离线交互式诊断](interactive-starter.md) | 在同一个 Run 中读项目、回答澄清、审批登记和按游标重连 |
| [一个工单逐步加入能力](support-journey.md) | 同一应用接模型、Session、RAG、Facts 和 Workflow |
| [核心概念](concepts.md) | 理解 Agent、Run、Action、Session、记忆和执行权威 |
| [基础能力](basic-capabilities.md) | 默认组件及定制路径、基础交付边界 |
| [模型与 Python 工具 SDK](sdk-model-tools.md) | 接入真实模型，注册自己的函数工具 |
| [示例与 starter](../examples/README.md) | 选择离线示例和安装包内工程模板 |
| [恢复与排障](recovery-guide.md) | 按错误码／状态定位；审批、配置不匹配、未知写效果和关闭失败 |
| [关闭诊断与重试](close-diagnostics.md) | 解释已确认的关闭阻塞，保留原实例和资源后安全重试 |

## Agent、模型与工具

- **应用入口：** [Local Agent API](agent-api.md)、[Harness 请求与决策校验](harness-guards.md)、[持久用户输入](user-input.md)、[每 Agent 限制](agent-limits.md)、[完成验证](completion-verification.md)。
- **模型协议：** [模型适配与流式](model-adapters.md)、[原生函数与续接](model-continuation.md)、[完整模型历史](model-history.md)、[DeepSeek 思考模式](deepseek-thinking.md)、[Responses 推理](responses-reasoning.md)。
- **工具接入：** [受管理工具与 MCP stdio](managed-tools.md)、[MCP HTTP](mcp-http.md)、[HTTP JSON 工具](http-tools.md)、[固定命令 CLI 工具](cli-tools.md)。
- **运行组件：** [Harness 与工具执行器](execution-components.md)、[调用中间件与持久事件](middleware-and-events.md)。
- **统一增量展示：** [模型文本／异步工具进度](agent-stream-updates.md)，显式启用、原游标恢复及关闭重试。
- **Workspace 与 Skills：** [只读 Workspace](workspace.md)、[Workspace 写入](workspace-writes.md)、[Skills 目录](skills.md)、[Skill 文档格式](skill-documents.md)、[自动发现](skill-discovery.md)、[每 Agent Skills 绑定](skills-bindings.md)、[原生 Sandbox](sandbox.md)。

## 工作流与多 Agent

- [静态 Workflow](static-workflows.md)：顺序步骤、依赖、分支与输入映射。
- [受管理异步节点](managed-async-nodes.md)：完整 JSON／config、版本化 NodeExecutor、原审批／预算／恢复及 JSON／TOML 装配；可运行[离线审批与重开示例](../examples/managed_async_nodes.py)。
- [有界并行 Workflow](parallel-workflows.md)：并行节点、共享预算与分支恢复。
- [动态规划与团队](orchestration.md)：Plan／Team 入口及可替换策略。
- [动态 DAG 与嵌套编排](dynamic-dag.md)：计划补丁、依赖图及复合成员。
- [有界批量工作流](fan-out-workflows.md)：显式列表分发／可选汇总成员，复用原动态DAG与Local／Temporal恢复契约。
- [有界执行与检查](bounded-loop-workflows.md)：显式双角色策略、迭代停止条件、轮数上限及原审批／恢复。
- [Plan／Team 业务完成验证](parent-completion.md)：以工具回执和规则验证业务结果。
- [知识、召回与 Plan／Team 组合](h3-intelligent-combinations.md)：显式语义能力组合及边界。

## 会话、上下文、记忆与 RAG

- **Session：** [Local Session／Turn](session-api.md)、[精确消息回执](session-receipts.md)、[每 Agent Session 绑定](session-bindings.md)。
- **上下文：** [推荐 Harness](recommended-harness.md)、[上下文预算与 Artifact](context-artifacts.md)、[自动上下文阶段](managed-context-stages.md)、[复合编排上下文](composite-temporal-context.md)、[共享模型上下文契约](shared-model-context-contracts.md)、[Token 计量与分块](tokenization.md)。
- **产物：** [文件 Artifact](file-artifacts.md)、[每 Agent Artifact 绑定](artifact-bindings.md)、[绑定配置示例](artifact-binding-examples.md)。
- **记忆：** [记忆与 RAG 起步](recall-and-rag.md)、[受管理记忆](managed-memory.md)、[自动规则记忆](managed-memory-stages.md)、[自动模型字段选择](managed-model-memory-stages.md)、[复合编排记忆](composite-memory-stages.md)、[Facts／Knowledge 范围绑定](data-bindings.md)。
- **文档摄取：** [解析、分块与摄取](document-ingestion.md)、[HTML](html-ingestion.md)、[DOCX](docx-ingestion.md)、[PDF](pdf-ingestion.md)。
- **检索：** [Embedding 与混合检索](hybrid-retrieval.md)、[HTTP 重排](http-reranking.md)、[查询变换与语义 Facts](query-and-semantic-recall.md)、[模型查询改写](model-query-transform.md)、[全库 Facts 索引](fact-indexing.md)、[自动索引维护](fact-index-maintenance.md)、[语义 RAG 参考应用](phase1-semantic-rag.md)。
- **远程数据：** [Redis／PostgreSQL／Qdrant](remote-data.md)、[异步装配与资源生命周期](async-assembly.md)。

## 配置、扩展与 API 参考

- **Schema：** [固定资源与引用校验](schema-validation.md)，无隐式外部检索、节点独立引用根与原任务升级边界。
- **配置与扩展：** [JSON／TOML 运行装配](runtime-assembly.md)、[每 Agent 能力绑定](agent-bindings.md)、[扩展端口与生命周期](extending.md)。
- **API：** [常用 SDK 与 CLI](api-reference.md)、[Session 适配契约](session-adapter-contracts.md)、[Facts 适配契约](facts-adapter-contracts.md)、[知识适配契约](adapter-contracts.md)、[模型替换契约](model-adapter-contracts.md)、[节点扩展检查](node-adapter-contracts.md)、[ToolSource 适配检查](tool-source-adapter-contracts.md)。
- **契约与设计：** [整体架构](../architecture/design.md)、[Run 命令](../architecture/specs/run-command-contract.md)、[Action 恢复](../architecture/specs/action-recovery-contract.md)、[Runner 能力](../architecture/specs/runner-capability-contract.md)。

## 部署、服务与 Coding

这些能力按各自的依赖、组合和证据范围使用。开始部署前先读[支持状态](implementation-status.md)、[安全说明](../SECURITY.md)与对应专题的限制。

### Local 与服务

- [Local 执行期限](local-execution-policy.md)、[部署准入与容量](deployment-admission.md)。
- [异步执行交接](async-handoff.md)、[消息传输与 A2A](remote-handoff.md)。
- [HTTP 事件](http-events.md)、[HTTP Run 控制](http-run-controls.md)、[服务身份与脱敏审计](service-audit.md)。
- [Local 数据保留](local-retention.md)、[备份、恢复与版本回退](framework-backup-restore.md)。

### Temporal

- **起步与装配：** [独立执行](temporal-execution.md)、[分布式编排](temporal-composition.md)、[Agent API](temporal-agent-api.md)、[Profile／Host](temporal-profiles.md)、[执行期限与策略](temporal-execution-policy.md)。
- **受管理异步节点：** [Temporal executor 图](temporal-managed-nodes.md)，原 Parent History／单 Tool 子 Run、stateless 限制及显式 [Service 示例](../examples/temporal_managed_nodes.py)；当前源码／准确隔离 wheel 的有限真实 Service、恢复与安装范围见[独立验收](../architecture/reviews/2026-11-05-temporal-managed-nodes.md)。
- **策略与生命周期：** [执行限制](temporal-agent-limits.md)、[完成验证](temporal-completion-verification.md)、[DecisionPolicy](temporal-decision-policy.md)、[工具真实执行生命周期](temporal-tool-execution.md)。
- **记忆与知识：** [自动记忆绑定](temporal-memory-bindings.md)、[Facts 召回](temporal-facts.md)、[Knowledge namespace](temporal-knowledge-bindings.md)。
- **会话：** [Session／Turn](temporal-sessions.md)、[固定会话读取](temporal-session-data-reads.md)、[外置会话保存](temporal-session-data-writes.md)、[根／成员会话树](temporal-session-trees.md)。
- **上下文与保留：** [自定义 Context](temporal-custom-context.md)、[Context 读取生命周期](temporal-context-read-lifetime.md)、[Temporal／PG 冗余副本清理](temporal-retention.md)。

### Coding 委托

- **Local：** [Coding 委托](local-coding-delegation.md)、[Profile 配置](coding-profiles.md)、[图与父子编排](coding-composition.md)、[容量与 create 恢复](coding-resource-recovery.md)。
- **Runner 环境：** [协议与启动证据](codex-runner-foundation.md)、[配置预检](codex-coding-preflight.md)、[保留环境与启动日志](codex-coding-environment.md)、[模型连接](codex-model-connection.md)。
- **Temporal：** [Coding 委托](temporal-coding.md)、[串行图](temporal-coding-composition.md)、[有界并行图](temporal-parallel-coding.md)、[Team／动态规划](temporal-coding-orchestration.md)、[部署准入](temporal-deployment-coding.md)。

## 评测、支持状态与贡献

- **当前框架对齐：** [AgentScope／LangChain／LangGraph 能力 review](../architecture/reviews/2026-11-10-bounded-loop-alignment.md)，区分实现、验收和仍缺失的能力。
- **评测方法：** [业务任务](business-evaluation.md)、[规划质量](planning-evaluation.md)、[RAG 与编排完整任务](task-evaluation.md)。离线运行协议、真实模型质量和实际外部服务验证分别报告。
- **框架对照：** [LangGraph 业务恢复](recovery-comparison.md)、[AutoGen 团队协作](team-comparison.md)、[OpenAI Agents SDK 类型化交接](handoff-comparison.md)和[主 Agent 调用专家](agent-tool-comparison.md)。
- **当前支持：** [实现清单](implementation-status.md)、[剩余能力](remaining-work.md)、[阶段二矩阵](phase2-support-matrix.md)、[阶段三矩阵](phase3-support-matrix.md)。
- **开发路线与门槛：** [能力对齐路线](agentscope-alignment.md)、[持续开发队列](continuous-development.md)、[交付门槛](delivery-gates.md)、[M1 验收协议](m1-acceptance.md)。
- **参与项目：** [贡献指南](../CONTRIBUTING.md)、[文档维护约定](documentation-guide.md)、[发布指南](releasing.md)、[安全报告](../SECURITY.md)。
- **历史证据：** [版本、设计与验收记录索引](project-history.md)。
