# 能力范围与剩余验收清单

**R09／R23 记录流目录。** 后台调度可从可替换的版本化目录接入与退场序列，
继续复用原 Inbox 检查点与 RunRef。跨宿主可用 PostgreSQL 租约按持久序列接管。
共享 PostgreSQL 成员目录支持按容量分配及成员变更后的再均衡。宿主可人工降容、
排空或基于可替换的压力探针调整分区上限。Broker 级再均衡和跨宿主生产验收仍开放。
[使用与恢复](record-streams.md#在调度期间更新分区目录)

**R20／R22 A2A 1.0 HTTP+JSON。** 本地和公共 Temporal 服务可公开六个
选定 REST 操作，沿用原 Scope、Task 和 Inbox。官方 Python SDK 1.4.0
的接入和 starter 已本地验收。内置 HTTP+JSON 客户端可对接独立官方服务，
支持按原 Task ID 查询、续订和取消。[接入](http-events.md#通过-httpjson-提供-a2a-10)

**R18 共享 PostgreSQL Artifact。** 原异步产物端口可接入 PostgreSQL，
支持直接 SDK、默认受管理上下文和每 Agent 资源声明。多 Worker 共用原产物引用。
[接入](context-artifacts.md#让-worker-共用-postgresql-artifact)

**R04／R12 OpenAPI 选定操作导入。** SDK 和 Profile 可将选中的只读 GET 和
JSON 写入或无请求体的 DELETE 转换为原 HTTP 工具。宿主固定目标地址，调用方提供选定路径值
及业务参数。JSON 写入支持同一操作声明的查询参数，沿用原审批、成功响应判定、作用键与恢复契约。
对于通过 HTTP 请求头去重的接口，可固定请求头名称和编码，从原 Action 注入作用键。
[接入](managed-tools.md#从-openapi-导入选定的-http-工具)

**R05／R22 Anthropic 工具参数增量。** 普通 Messages 与自适应思考模式共用
原 Run 游标与显示额度，可按内容块索引聚合参数。SDK 和 Profile 均可显式开启。
[配置](agent-stream-updates.md#观察模型工具参数)

**R16／R17 持续索引。** `KnowledgeIndexWorker` 与 `watch-index` 持续拉取变更，
遇到占用等待，暂时失败限次重试，停止时保存已确认位置。内置知识库的具名租约
支持续租和到期接管；宿主可按最慢具名消费者位置批量清理变更。跨宿主验收继续开放。
[用法](hybrid-retrieval.md#持续更新索引) · [保留策略](hybrid-retrieval.md#按已确认位置保留变更日志)

**R16／R17 分页索引续接。** 内存、SQLite 和 PostgreSQL 在摄取与显式删除
事务内追加有序变更，SDK 与 hybrid starter 支持按游标分页处理。
可由原知识库持久保存具名游标。新目标可从当前知识构建基线，再续接扫描期间保留的变更。
重建可查询进度或中止。查询可随持久路由切换到已追平的具名目标，并按相同条件回滚。
下线消费者可安全退役。持久读取槽位与租约可保护多进程目录切换。批量导入、跨宿主部署验收、槽位调整和物理清理自动化仍开放。
[用法](hybrid-retrieval.md#从知识变更续接索引)

**R16／R17 摄取回执驱动的向量发布。** SDK 和 hybrid starter 按原摄取命令
选择版本，有完整向量证据时跳过重复 Embedding。扫描修复独立索引和部分发布的
精细续接仍待交付。[用法](hybrid-retrieval.md#按摄取回执发布向量)

**R16／R17 向量版本清理。** 内置索引先写入再清理旧版本，删除回执可选
驱动有界物理清理。跨库发布、清理与检索继续各自保存证据，离线索引全量对账和
大规模索引迁移仍待交付。[用法](hybrid-retrieval.md#重建和清理向量索引)

**R16 知识文档删除回执。** 内存、SQLite 和 PostgreSQL 可用同一个删除命令
找回原版本，知识块与词项在事务中移除，检索回读时过滤旧向量命中。索引物理
清理仍由各后端维护。[使用](document-ingestion.md#删除文档并找回原回执)

**R16 CSV 行级摄取。** 开发源码新增可替换的 CSV 解析器和行分块器。
SDK 与安装后 `ingest` starter 复用原摄取回执，查询可定位到文档版本与数据行。
[使用](document-ingestion.md#摄取并引用-csv-数据行)

**R16 XLSX 行级摄取。** SDK 和 `ingest` starter 通过可选依赖读取普通工作簿。
摄取回执固定文件摘要，知识块保存工作表和物理行号。
[使用](document-ingestion.md#摄取并引用-excel-工作表行)

**2026-12-03 R08／R11／R19 编排共享工具容量。** scoped Temporal 的并行
Team、动态 DAG 中的 Team 及顺序子 Workflow 已验证同 Worker 容量等待、
审批重连、父子取消和额度结算。静态图的受管理异步节点与 Agent 读取也可共用
同一 Tool owner。[使用](temporal-composition.md#share-tool-capacity-across-child-runs)

**2026-12-03 R12／R22 MCP 进度流。** 标准进度通知可关联原工具 Attempt，
通过 Local 或 Temporal 的原增量事件展示。
[使用](mcp-http.md#展示-mcp-原调用进度) · [验收](../architecture/reviews/2026-12-03-mcp-progress.md)

**2026-12-03 R12 MCP 资源与提示模板。** HTTP 与 stdio 支持资源、模板和
提示目录读取，已选条目可作为受管理只读工具使用。
[使用](mcp-http.md#读取-mcp-资源与提示模板) · [验收](../architecture/reviews/2026-12-03-mcp-content.md)
原先跳过的 7 项写效果用例已在同一 .134 wheel 和本机
Temporal／PostgreSQL 组合通过。

**2026-12-03 R26 AgentScope SDK 审批恢复对照。** 使用同一合成订单、
幂等业务台账和进程退出窗口，对比 RELF 与 AgentScope SDK 的恢复路径。
[复现](recovery-comparison.md#agentscope-sdk-的同场景对照) · [验收](../architecture/reviews/2026-12-03-agentscope-recovery-comparison.md)

**2026-12-03 R10／R22／R25 已采纳计划预览。** Local CLI 支持读取及对比
原 DAG 版本。SDK 使用已授权的 Local／Temporal 版本读数生成相同报告。
[使用](dynamic-dag.md#查看已采纳的计划版本) · [验收](../architecture/reviews/2026-12-03-adopted-workflow-preview.md)

**2026-12-03 R04／R08／R25 编排预览。** 从同一 SDK 或 CLI 查看声明拓扑，
校验样例输入和默认 Profile，支持 Mermaid 文本输出。
[使用](static-workflows.md#提交前预览编排) · [验收](../architecture/reviews/2026-12-03-workflow-preview.md)

**2026-12-03 R08／R10 多节点循环反馈。** 有界循环策略可声明初值及跨轮反馈，
沿用 Local 与 Temporal 的编排、审批和原结果采纳。
[使用](bounded-loop-workflows.md#声明跨轮反馈) · [验收](../architecture/reviews/2026-12-03-loop-feedback.md)

**2026-12-03 R11 Team Python reducer。** 团队可显式绑定版本化归并成员，
按原调用 ID 选择结果并固定顺序。此批覆盖 Local 与 Temporal 的原审批恢复。
[使用](orchestration.md#用-python-reducer-归并成员结果) · [验收](../architecture/reviews/2026-12-03-team-state-reducer.md)

**2026-12-03 R10 动态 DAG Python reducer。** 动态计划可使用版本化的宿主
归并成员，固定目标状态和依赖顺序。经原审批采纳结果，并支持两种执行权威恢复。
[使用](dynamic-dag.md#在动态-dag-中使用-python-reducer) · [验收](../architecture/reviews/2026-12-03-dag-state-reducer.md)

**2026-12-03 R08／R09 受管理 Python reducer。** 静态图可注册同步 Python
归并函数，显式声明源节点顺序和目标字段。使用原受管理节点、回执及状态覆盖。
[使用](static-workflows.md#注册-python-reducer-节点) · [验收](../architecture/reviews/2026-12-03-managed-state-reducer.md)

**2026-12-03 R08／R10／R11 共享状态字段重置。** 字段作者声明覆盖权限，
写节点可显式清空或替换累积值。静态图、动态 DAG 与 Team 沿原顺序和
Local／Temporal 执行记录恢复。
[使用](static-workflows.md#显式重置共享状态字段) · [验收](../architecture/reviews/2026-12-03-state-overwrite.md)

**2026-12-03 R08／R10／R11 条件 reducer。** 静态图、动态 DAG 与 Team 可按
字段声明版本化合并条件，读取本字段的旧值与本次更新。Local、Temporal
继续沿原状态和节点事件恢复。
[使用](static-workflows.md#按业务条件合并字段) · [验收](../architecture/reviews/2026-12-03-conditional-reducer.md)

**2026-12-03 R12／R25 ToolSource 适配检查。** 自定义工具源可通过原 SDK
和 CLI 检查 Local 注册、审批和效果恢复。跨宿主及实际外部业务效果继续独立验收。
[检查入口](tool-source-adapter-contracts.md)

**2026-12-03 R08／R10 Workflow 名单条件。** 新条件可按固定名单或已采纳
的上游数组路由，也可作为有界循环停止条件。比较遵循原 JSON 等值规则。
[接入](static-workflows.md#按名单选择分支) · [验收](../architecture/reviews/2026-12-03-workflow-membership.md)

**2026-12-03 R08／R10 数值分支与停止条件。** 静态图、动态 DAG 和有界循环
共用有限 JSON 数字比较，支持固定阈值及双引用。模型 Planner 的数值
条件 Schema 可显式启用，真实模型规划质量继续独立验收。
[接入](static-workflows.md#按数值阈值选择分支) · [验收](../architecture/reviews/2026-12-03-numeric-workflow-conditions.md)

**2026-12-03 R12／R20／R21 A2A 多轮托管委派。** SDK 与 Profile 可显式
选用同一远端 Context。每轮有独立 Task、原效果键和审批。接纳后丢失响应时
只读恢复原 Task，核验时绑定已批准的 Context。
[配置](http-events.md#continue-a-managed-a2a-conversation) · [验收](../architecture/reviews/2026-12-03-managed-a2a-context.md)

**2026-12-03 R04／R12／R20 A2A 委派声明装配。** 配置可直接选择
`tools/a2a` 或加入工具组合，沿用原工具审批、效果键与接纳恢复。
[配置](http-events.md#configure-a2a-delegation-in-a-profile) · [验收](../architecture/reviews/2026-12-03-a2a-profile-delegation.md)

**2026-12-03 R20／R21／R22 A2A 图片接纳恢复。** 原无状态图片 Run
接纳后，Inbox 完成前可用 Message ID 和入箱摘要只读查询原 Task。
LocalEngine／SQLite 与 TemporalEngine 支持此路径。旧信封、其他适配器
及跨宿主生产组合按各自的证据判断。
[接入](http-events.md#delegate-with-native-a2a-submission-receipts) · [验收](../architecture/reviews/2026-12-03-a2a-image-receipt-recovery.md)

**2026-12-03 R20／R21／R22 A2A 入箱完成前的原接纳恢复。** 文本和数据
消息可在原 Run 或 Session Turn 已接纳、Inbox 尚未完成时只读找回原 Task。
跨宿主生产组合与 Ubuntu `remote-contracts` 继续独立验收。
[接入](http-events.md#delegate-with-native-a2a-submission-receipts) · [验收](../architecture/reviews/2026-12-03-a2a-admission-recovery.md)

**2026-12-03 R20／R21／R22 A2A 1.0 托管委派。** 通过双方显式选择的
回执扩展，父 Agent 在原效果键上恢复远端 Task。回环、SQLite／PostgreSQL
和公共 Temporal Worker 交接在本机验收。Ubuntu `remote-contracts` 及跨宿主生产组合继续独立验收。
[用法](http-events.md#delegate-with-native-a2a-submission-receipts) · [验收](../architecture/reviews/2026-12-03-a2a-native-receipts.md)

**2026-12-03 R20／R22 内置 A2A 1.0 客户端。** 显式选择 1.0，可发现同一
端点、提交、轮询、分页、流式重连、取消、续接 Context 和回答原 Task。
已验证 RELF 与官方 SDK 双向的 JSON-RPC 子集。上述接入允许官方 SDK
使用 REST 调用 RELF，内置客户端继续使用 JSON-RPC。Push、gRPC 与
生产规模跨宿主仍需独立验收。
[用法](http-events.md#use-the-built-in-10-client) · [验收](../architecture/reviews/2026-12-03-a2a-native-client.md)

**2026-12-03 R20／R22 A2A 1.0 Task 问答历史。** Local、scoped Temporal 与
public deployment Session 可恢复原 Task 的问答历史，尊重
`historyLength` 和原认证 Scope。公开部署模式已在本机服务上验证
Worker 交接与跨 Turn 续接，Ubuntu `remote-contracts` 仍独立验收。
[用法](http-events.md#read-a-native-a2a-tasks-question-and-reply-history) · [验收](../architecture/reviews/2026-12-03-a2a-task-history.md)

**2026-12-03 R20／R22 A2A 1.0 原生 Task 澄清。** Local 和 scoped Temporal
支持用 `taskId` 回答单一原待答问题。首答目标固定和重复提交已覆盖。
多待答和子 Run 继续使用显式控制。
[用法](http-events.md#answer-a-native-a2a-task-question) · [验收](../architecture/reviews/2026-12-03-a2a-native-input.md)

**2026-12-03 R20／R22 A2A 原生多轮 Context。** Local 和 scoped Temporal
通过相同 Context 续接原 Session 与 Turn，可以读取已确认的 Task 消息。
公开部署 Session 的本机验收见上方记录。[用法](http-events.md#continue-a-native-a2a-context) · [验收](../architecture/reviews/2026-12-03-a2a-context.md)

**2026-12-03 R20／R22 Temporal A2A 1.0 任务列表。** scoped 与公共部署的
独立根 Run 保持 Registry 范围和原 Workflow 执行实例。大目录的索引投影与
生产规模验证仍待完成。Ubuntu `remote-contracts` 独立验收。
[用法](http-events.md#list-native-a2a-tasks) · [验收](../architecture/reviews/2026-12-03-temporal-task-list.md)

**2026-12-03 R20／R22 Local A2A 1.0 任务列表。** SQLite 在原 Scope 和原
Run 记录上提供索引游标、过滤、总数和有界结果。
[用法](http-events.md#list-native-a2a-tasks) · [验收](../architecture/reviews/2026-12-03-a2a-task-list.md)

**2026-12-03 R20／R22 原生 A2A 1.0 JSON-RPC 核心操作。** 同一 RPC 地址
根据版本协商提供 1.0 原生提交、读取、取消和流式续接，也可继续接收 0.3 客户端。
Push、扩展卡片及其他传输仍待交付，
Ubuntu `remote-contracts` 继续独立验收。
[用法](http-events.md#use-native-a2a-10-json-rpc) · [验收](../architecture/reviews/2026-12-03-a2a-native-jsonrpc.md)

**2026-12-03 R20／R22 A2A 0.3.0 标准 Task 流。** SDK 和服务端可用
`message/stream` 提交并观察任务，用 `tasks/resubscribe` 续接原 Task。原认证、
回执、审批及执行失败边界沿原权威保留。官方 Python SDK 0.3.26 与 1.4.0
的 0.3 JSON-RPC 互操作已本地验收。
[用法](http-events.md#use-standard-a2a-task-streaming) · [实现验收](../architecture/reviews/2026-12-03-a2a-task-streaming.md) · [客户端验收](../architecture/reviews/2026-12-03-a2a-official-interoperability.md)

**2026-12-03 R02／R21 公共 Coding Session Turn 绝对期限。** 公共协议 4 的原绑定保存调用方期限，由原 Coordinator、Registry 和子 Run 恢复，未知效果继续占用会话。 [用法](temporal-sessions.md#为-turn-设置绝对业务期限) · [验收](../architecture/reviews/2026-12-03-temporal-coding-session-deadlines.md)

**2026-12-03 R02／R21 公共 Coding Run 绝对期限。** 公共协议 3 保存调用方截止时间，原 Registry 和 Workflow 继续管理根额度、后代及未知效果。 [用法](temporal-deployment-coding.md#为公共-coding-run-设置绝对期限) · [验收](../architecture/reviews/2026-12-03-temporal-public-coding-deadlines.md)

**2026-12-03 R02／R21 scoped Coding 树绝对期限。** 图、Team、动态 DAG 和递归成员共享原有效截止时间。原 Registry、父子身份和物理停止证据继续约束已启动的工作。 [用法](temporal-coding-orchestration.md#为-scoped-coding-树设置绝对期限) · [验收](../architecture/reviews/2026-12-03-temporal-coding-tree-deadlines.md)

**2026-12-03 R02／R21 scoped 独立 Coding Run 绝对期限。** 独立 Agent 和顺序 Workflow 接受 `deadline_at`。截止时间、Action 及回执归原 History，只有原生围栏及实际结束证据才能完成停止。 [用法](temporal-coding.md#为-scoped-coding-run-设置绝对期限) · [验收](../architecture/reviews/2026-12-03-temporal-coding-deadlines.md)

**2026-12-03 R02／R21 公共部署 Session Turn 绝对期限。** 协议 4 的非 Coding 原生、顺序、图、Team 和 DAG Turn 接受 `deadline_at`。Registry 与 Coordinator 固定原截止时间及 Turn，实际处理器、后代效果和退休证据结算后才释放会话。 [用法](temporal-sessions.md#为-turn-设置绝对业务期限) · [验收](../architecture/reviews/2026-12-03-temporal-public-session-deadlines.md)

**2026-12-03 R02／R21 普通公共部署 Run 绝对期限。** 原生、顺序、图、Team 和 DAG 的独立 Run 接受 `deadline_at`。原 Registry 固定期限和回执，真实处理器与效果结算后才退休。 [用法](deployment-admission.md#公共部署-run-的绝对期限) · [验收](../architecture/reviews/2026-12-03-temporal-public-deadlines.md)

**2026-12-03 R02／R21 Temporal scoped 复合 Session Turn 绝对期限。** 图、Team 和动态 DAG Session 接受 `deadline_at`。原后代继承截止时间，实际执行和效果结算继续约束会话占用。旧 Update 的回执和回放语义保留。 [用法](temporal-sessions.md#为-turn-设置绝对业务期限) · [验收](../architecture/reviews/2026-12-03-temporal-composite-session-deadlines.md)

**2026-12-03 R02／R21 Temporal scoped 复合 Run 期限。** 图、Team 和动态 DAG 可通过原 Facade 固定 `deadline_at`。原子 Run 继承有效期限和父执行身份，跨 Worker 保留原停止及预算证据。 [用法](temporal-agent-api.md#set-an-absolute-business-deadline) · [验收](../architecture/reviews/2026-12-03-temporal-composite-deadlines.md)

**2026-12-03 R02／R21 Temporal scoped Session Turn 绝对期限。** 原生 Agent 和顺序 Workflow Session 接受 `deadline_at`。原接纳与原子 Run 使用同一截止时间，会话占用按原静默证据结算。 [用法](temporal-sessions.md#为-turn-设置绝对业务期限) · [验收](../architecture/reviews/2026-12-03-temporal-session-deadlines.md)

**2026-12-03 R02／R21 Temporal scoped Run 绝对期限。** 原生 Agent 与顺序 Workflow 可通过 Facade 指定 `deadline_at`。绝对时间计入原命令，Worker 用原 History 计时和恢复。 [用法](temporal-agent-api.md#set-an-absolute-business-deadline) · [验收](../architecture/reviews/2026-12-03-temporal-absolute-deadlines.md)

**2026-12-03 R02／R21 Local Session Turn 业务期限。** 会话提交可固定 `deadline_at`，重试复用原命令和有效期限。到期后原 Run 负责取消及结算，实际工作结束前继续占用会话。 [用法](session-api.md#set-a-business-deadline-for-a-turn) · [验收](../architecture/reviews/2026-12-03-local-session-deadlines.md)

**2026-12-03 R10／R20／R22 A2A 动态计划读取与修订。** 宿主可独立开启两项入口，客户端使用原 Task、Scope 与已采纳修订。Local 与 Temporal 返回原权威回执，响应丢失后可用原命令重试。 [用法](http-run-controls.md#inspect-and-patch-an-adopted-dynamic-dag) · [验收](../architecture/reviews/2026-12-03-a2a-plan-controls.md)

**2026-12-03 R08／R10／R21／R22 动态 DAG 人工停点与计划修改。** 单节点成员使用原 Workflow 声明，`AgentRun.patch_plan()` 复用原修订校验和回执，保留已派发的问题。 [用法](dynamic-dag.md#在动态-dag-中接收人工回答并修订计划) · [验收](../architecture/reviews/2026-12-03-dynamic-human-workflow.md)

**2026-12-03 R08／R21／R22 静态图人工输入节点。** Local 与显式启用的 Temporal 使用原问题授权、答复 Schema 和 Run 回执，答案可直接传给下游节点。 [用法](user-input.md#在静态图中直接等待人工输入) · [验收](../architecture/reviews/2026-12-03-workflow-human-input-node.md)

**2026-12-03 R08／R10／R22 Local 模型原生历史检查点分支。** 同库 SQLite 静态图和动态 DAG 复用原审批、固定模型历史前缀和分支独立写入，首次成功接纳激活 Schema 17。 [使用](session-api.md#从-local-session-turn-的检查点建立分支) · [验收](../architecture/reviews/2026-12-03-local-native-session-checkpoint-forks.md)

**2026-12-03 R08／R10／R22 Temporal 原生模型历史的检查点分支。** 固定分支继承前缀和目标独立写入。本机 PostgreSQL 已验证静态图的原生历史、审批恢复和分支独立修订。真实 Provider 质量及远端服务矩阵待验收。 [使用](session-api.md#从模型原生历史创建-temporal-分支) · [验收](../architecture/reviews/2026-12-03-integrated-alignment.md#postgresql-检查点分支复验)

**2026-12-03 R08／R10／R22 Temporal 成员私有会话的检查点分支。** 子 Run 捕获的有界私有页面按成员路径延续至分支。本机 PostgreSQL 已验证 History 根会话关联两个独立成员数据集。 [使用](session-api.md#从外置根会话建立-temporal-分支) · [验收](../architecture/reviews/2026-12-03-integrated-alignment.md#postgresql-检查点分支复验)

**2026-12-03 R08／R10／R22 外置根会话的 Temporal 检查点分支。** 源有界根页面随原 History 固定，分支后续 Turn 独立写入。本机 PostgreSQL 用例覆盖 scoped 静态图、动态 DAG 和公共 Registry 4 静态图。 [使用](session-api.md#从外置根会话建立-temporal-分支) · [验收](../architecture/reviews/2026-12-03-integrated-alignment.md#postgresql-检查点分支复验)

**2026-12-03 R08／R10／R22 公共 Temporal Session Turn 检查点分支。** 非 Coding 的 Registry 4 会话复用原配额、首个 Turn 回执和退役证据。[使用](session-api.md#从公共-temporal-session-turn-建立分支) · [验收](../architecture/reviews/2026-12-03-public-temporal-session-checkpoint-forks.md)

**2026-12-03 R08／R10／R22 scoped Temporal Session Turn 检查点分支。** 静态图和动态 DAG 可从原 History 启动新 Session，继承源 Turn 入场的会话快照并复用已采纳节点。[使用](session-api.md#从-scoped-temporal-session-turn-建立分支) · [验收](../architecture/reviews/2026-12-03-scoped-temporal-session-checkpoint-forks.md)

**2026-12-03 R08／R10／R22 Local Session Turn 检查点分支。** 同库 SQLite 的静态图和动态 DAG 可从保留的节点检查点建立新 Session，并继承源 Turn 之前的已确认回复。 [使用](session-api.md#从-local-session-turn-的检查点建立分支) · [验收](../architecture/reviews/2026-12-03-local-session-checkpoint-forks.md)

**2026-12-02 R10／R22／R23 公共部署检查点分支。** 普通公共部署协议 2 及 Coding composition 公共协议 3 的独立静态图、动态 DAG 可启动检查点分支。[使用](deployment-admission.md#从检查点启动公共部署分支) · [Coding 验收](../architecture/reviews/2026-12-02-coding-checkpoint-forks.md)

**2026-12-02 R10／R22 动态 DAG 分支。** Local 和 scoped Temporal 的独立 DAG 可从当前或已保留的退役版本分支。 [使用](dynamic-dag.md#从历史计划启动独立分支) · [Local 验收](../architecture/reviews/2026-12-02-local-dag-forks.md) · [Temporal 验收](../architecture/reviews/2026-12-02-temporal-dag-forks.md)

**2026-12-02 R08／R22 静态图检查点分支。** Local 与 scoped Temporal 的独立静态图可从保留检查点启动新 Run，复用已采纳结果并按原策略获取新审批。 [使用](static-workflows.md#在-local-和-temporal-从检查点启动独立-run) · [Local 验收](../architecture/reviews/2026-12-02-local-graph-checkpoint-forks.md) · [Temporal 验收](../architecture/reviews/2026-12-02-temporal-graph-checkpoint-forks.md)

**2026-12-02 R08／R10／R22 节点采纳检查点。** 静态图与动态 DAG 共用 SDK 入口，覆盖原节点完成、跳过和获准继续的失败。 [静态图](static-workflows.md#读取节点当时的状态) · [动态 DAG](dynamic-dag.md#从节点事件读取采纳检查点)

**2026-12-02 R10／R22 动态 DAG 状态检查点。** 补丁、重规划前可保存八个旧版节点进度和已采纳共享状态，查询遵守原 Scope 和 Release。 [使用](dynamic-dag.md#查看共享状态检查点) · [验收](../architecture/reviews/2026-12-02-workflow-plan-checkpoints.md)

**2026-12-02 R10／R22 动态 DAG 版本观察。** Local 与 Temporal 从原执行记录读取最近 32 个已采纳的版本。 [使用](dynamic-dag.md#查看已采纳的计划版本) · [验收](../architecture/reviews/2026-12-02-workflow-plan-revisions.md)

**2026-12-02 R04／R08／R17 组合节点装配。** Local 与 Temporal 共用 `workflow_executors/bundle` 声明。标准节点目录身份、已采纳证据与原资源关闭契约保留。 [接入](managed-async-nodes.md#组合多个节点工厂) · [验收](../architecture/reviews/2026-12-02-workflow-node-bundle.md)

**2026-12-02 R08／R17 受管理检索。** `register_retrieval_node()` 和 `knowledge-retrieval` Profile 装配将可替换 Knowledge 接到原图节点，支持已采纳引用和来源撤回保护。 [接入](managed-async-nodes.md#直接使用-knowledge-检索节点) · [验收](../architecture/reviews/2026-12-02-workflow-retrieval-node.md)

**2026-12-02 R08／R10／R20／R22 远端编排进度。** A2A 宿主可按原 Task 和 Scope 暴露只读进度。SDK 和远端客户端复用同一节点视图。 [接入](http-run-controls.md#read-workflow-progress) · [验收](../architecture/reviews/2026-12-02-a2a-workflow-progress.md)

**2026-12-02 R08／R10／R22 进度查询载荷。** 静态图／当前动态 DAG 的 SDK 刷新使用原权威的紧凑观察。Scope、Release 和子调用归属沿原规则检查。[验收](../architecture/reviews/2026-12-02-compact-workflow-progress.md)

**2026-12-02 R08／R10／R22 节点事件观察。** 原事件游标可续读 Local／Temporal 图和 DAG 的调度、采纳、明确失败路由和跳过。审批及回复继续使用实际负责的 Run。历史图快照、全面终止原因与远端生产组合仍按各自范围验收。[使用](agent-stream-updates.md#读取静态图和动态-dag-的节点事件) · [验收](../architecture/reviews/2026-12-02-workflow-node-events.md)

**2026-12-02 R08／R10／R22 编排进度观察。** SDK 重连后可读取 Local／Temporal 静态图与当前采用的动态 DAG，获得节点状态、可见上游、固定成功数门槛依赖和原托管标识。跨版本的历史图快照和任意历史节点重放仍待验收。 [使用](static-workflows.md#重连后查看图节点进度) · [验收](../architecture/reviews/2026-12-02-workflow-progress.md)

**2026-12-02 R08／R10／R21 恢复后的父级完成验证。** Local 和 Temporal 核对已结算的原始子调用后，将图和动态 DAG 采纳为成功的结果及工具回执交给父级验证器。原失败和效果记录仍可诊断。 [使用](parent-completion.md#从备用分支恢复后验证结果) · [验收](../architecture/reviews/2026-12-02-recovered-parent-evidence.md)

**2026-12-02 R08／R10 输出 Schema 失败分支。** 静态备用节点和静态／动态成功数门槛依据原已结算节点的校验结果推进。保留子 Run 原响应与恢复证据。 [验收](../architecture/reviews/2026-12-02-routed-node-output.md)

**2026-12-02 R03／R08／R12／R21 普通 Tool 会话与部署。** 已支持显式选择的 History／外置 Session 树、公共部署 Session 和独立 Run 准入，沿原 Tool 输出发布及根额度结算。 [接入](temporal-managed-nodes.md#在-session-中运行普通工具) · [验收](../architecture/reviews/2026-12-02-direct-tool-sessions.md)

**2026-12-02 R08／R12／R21 普通 Tool 图节点。** Temporal 显式启用后与 Local 共用图声明和工具注册，沿原 ToolAction 执行，已验证无模型图和 Team 中的效果恢复。 [使用](temporal-managed-nodes.md#直接运行普通工具节点) · [验收](../architecture/reviews/2026-12-02-direct-graph-tools.md)

**2026-12-02 R09／R12／R21 受管理节点与父级验证。** Registry 可固定节点结果发布策略，Local／Temporal 图节点及父级完成验证使用发布结果。原 Action 和效果回执继续支持恢复与补偿。[使用](managed-async-nodes.md#发布给后继节点的结果) · [验收](../architecture/reviews/2026-12-02-managed-node-publication.md)

**2026-12-02 R12／R21 工具输出发布。** Local／Temporal Agent 的普通工具可固定 Schema、投影和拒绝行为。Local 图中的普通 Tool 节点可读取发布结果，原效果仍可核验和补偿。[接入](harness-guards.md#工具输出发布策略) · [验收](../architecture/reviews/2026-12-02-tool-output-policy.md)

**2026-12-02 R12／R21 工具入参校验。** Local／Temporal 支持按普通 Tool 登记同步规则，使用解析后的实际参数和原审批权威。[接入](harness-guards.md#工具入参校验) · [验收](../architecture/reviews/2026-12-02-tool-input-guards.md)

**2026-12-02 R11／R21／R26 两层审批对照。** RELF 和 OpenAI Agents SDK 在相同订单、模型脚本和业务台账下验证了专家启动审批、业务写入审批和冷重连。三个场景各重复三次，共 18 项。[结果与复现](agent-tool-comparison.md#专家与业务的两层审批)

**2026-12-02 R11／R21 专家派发前审批。** `SpecialistApproval.wrap()` 通过原图和普通审批 Action 审核专家名称与参数，拒绝反馈对应原调用 ID，实际专家在批准后启动。审批阶段核对原参数、原调用及原审批结果，拦截宿主扩展的意外改写。真实模型、跨宿主部署和外部使用验收保持开放。[接入与控制](orchestration.md#在专家启动前审批) · [验收](../architecture/reviews/2026-12-02-specialist-approval.md)

**2026-12-02 R11／R21／R26 主 Agent 调用专家对照。** 同一订单场景与 OpenAI Agents SDK 完成 24 项离线配对验证及 3 项独立探针。该对照固定在当时的旧 wheel。真实模型任务质量和跨宿主部署仍待验收。[结果与复现](agent-tool-comparison.md)

**2026-12-02 R11／R21／R22 专家流式交互。** 编排与运行树订阅接通原模型增量、专家工具进度、人工操作停点和审批后续读。真实供应商质量和跨宿主生产验收继续开放。[使用](orchestration.md#跟读主-agent-与专家的进度) · [验收记录](../architecture/reviews/2026-12-02-agent-tool-stream-interaction.md)

**2026-12-02 R07／R11 模型发起的专家调用。** 主 Agent 使用有界函数目录发起专家调用，原 Team 按 Schema 和预算接纳，专家结果按模型调用 ID 交还主 Agent。生产部署和真实供应商评测继续验收。[接入](orchestration.md#让主-agent-调用专家) · [验收记录](../architecture/reviews/2026-12-02-agent-tool-team.md)

**2026-12-02 R10／R20／R21 远端人工交互与 Plan 恢复。** A2A 从根 Task 合并发现各个原 Run 的问题、审批和工具效果核验目标，等待可独立取消。Temporal 顺序 Plan 恢复使用最后一步结果，历史映射结果可按原记录回放。[接口](http-run-controls.md#discover-human-controls-across-a-run-tree) · [验收记录](../architecture/reviews/2026-12-02-a2a-interaction.md)

**2026-12-02 R20／R22 远端运行树事件。** A2A 提供原 Run 树分页及持续读取，复用原 Scope、Release、父子关系与逐 Run 游标。SQLite 重开、Temporal Worker 更换及回环 HTTP 已验收。跨服务事件聚合及 Ubuntu 生产验收仍开放。[接口与配置](http-events.md#follow-a-managed-run-tree) · [验收记录](../architecture/reviews/2026-12-02-a2a-run-tree-events.md)

**2026-12-02 R10／R19 Temporal DAG 输出对齐。** 新执行采用原 DAG 的对象、节点引用、列表和显式 null 输出。验证期间拒绝改写候选。[结果与修订](dynamic-dag.md#默认完成结果与修订) · [验收记录](../architecture/reviews/2026-12-02-temporal-dag-result-binding.md)

**2026-12-02 R08／R10 组合条件。** 静态图、动态 DAG 和有界循环共享嵌套布尔条件。模型 Planner 可以显式启用对应输出 Schema，线上规划质量继续独立验收。[分支配置](static-workflows.md#组合分支条件) · [验收记录](../architecture/reviews/2026-12-02-compound-workflow-conditions.md)

**2026-12-02 R11／R21 人工输入成员。** 内置 provider 可用固定或动态问题，在 Team 和 Workflow 原 Run 树中等待回复。成员结果可继续通过原编排传递。[组件接入](user-input.md#无需模型的人工输入成员) · [验收记录](../architecture/reviews/2026-12-02-human-input-member.md)

**2026-12-02 R05 Claude 自适应思考。** 可显式选择 `anthropic-thinking`。原模型证据保留有序签名块，审批恢复后续接。线上模型兼容与任务质量继续独立验收。[模型配置](model-adapters.md#claude-自适应思考和工具续接) · [验收记录](../architecture/reviews/2026-12-02-anthropic-thinking.md)

**2026-12-02 R08／R10／R11 有序记录更新。** 静态图、动态 DAG 和 Team 共享状态可声明 `merge_by_id`。更新顺序沿用各自的拓扑或派发契约，原执行记录支持审批恢复。[操作和配置](static-workflows.md#按-id-合并记录) · [验收记录](../architecture/reviews/2026-12-02-keyed-graph-state.md)

**2026-12-02 R20／R22 HTTP 失败链。** A2A 宿主可选开启原 Task 失败链读取。客户端检查原 Task ID、父子路径和可公开字段，Scope 与子 Run 归属由原权威验证。本机回环、SQLite 重连和 Temporal Worker 更换已有验收，跨宿主生产部署仍开放。[验收记录](../architecture/reviews/2026-12-02-a2a-failure-trace.md)

**2026-12-02 R22 Workflow 节点输入诊断。** 静态图与动态 DAG 的输入绑定／Schema 错误会保留节点 ID 和失败阶段。SDK、原失败事件和 Local CLI 可重连读取。Temporal 的回放兼容仍按各自主机与固定发布门禁验收。[验收记录](../architecture/reviews/2026-12-02-node-input-diagnostics.md)

**2026-12-02 R08／R10 节点输入约束。** 静态图与动态 DAG 可在派发前校验绑定后的节点输入。自定义编译器、解释器和调度器继续沿用原扩展入口，节点约束由执行权威复核。模型 Planner 可显式启用，真实模型规划质量另行验收。[验收记录](../architecture/reviews/2026-12-02-node-input-schema.md)

**2026-12-02 R08／R10 Workflow 输入约束。** 静态图、Team 和动态 Workflow 的 `input_schema` 随定义固定。Local／Temporal 在任务接纳前校验，普通与部署准入的会话会在实际 Turn 执行校验。已验收嵌套成员、重复提交、配置加载与重连。[验收记录](../architecture/reviews/2026-12-02-workflow-input-schema.md)

**2026-12-02 R09 接管保护。** 内存与 Redis Broker 根据领取代次拒绝旧投递的确认和续租，覆盖同名消费者再次领取。SQLite 重开后原 Run 只写入一次，并由新投递确认。跨宿主部署与 Ubuntu 服务矩阵继续独立验收。[验收记录](../architecture/reviews/2026-12-02-workflow-lease-fencing.md)

**2026-12-02 R09 持续消息消费。** 固定消费组可通过 `WorkflowConsumerService` 持续接收、续租、接管及确认投递。运行时沿用原 Run 和 Inbox，组级背压由 Broker 执行。配置持久 Outbox 后可自动转移已结算的失败投递。已验证 SQLite 重开、慢查询期间续租、本机真实 Redis／PostgreSQL／Temporal 接管、写入恢复和自动失败转移。动态分区再均衡、其他消息协议和跨宿主生产验收继续开放。[消费验收](../architecture/reviews/2026-12-02-workflow-consumer-service.md) · [续租验收](../architecture/reviews/2026-12-02-workflow-consumer-lease.md) · [失败转移验收](../architecture/reviews/2026-12-02-workflow-auto-dead-letter.md)

**Kafka 分区交接。** 框架对齐源码添加可选 Kafka Workflow 输入，使用 Broker 分配分区和原 Inbox 复接 Run。本机三 Broker 验收覆盖 Leader 退出、偏移尚未提交及确认响应丢失两种窗口。可选 Kafka 发布端口复用受管理的失败转移和重放。跨宿主治理继续待验收。[接入](remote-handoff.md#kafka-消费组接入)

**2026-12-02 R09 多阶段 Operator。** 每条记录可执行已注册的只读图，独立绑定阶段输入与配置，并将原记录 ID 和最终值送给原 Sink。SQLite 重开、普通 Temporal Worker 更换及 Redis／PostgreSQL 写入后的两种进程退出场景已有验收。长运行推送、动态分区治理和其他外部写入组合继续独立验收。[编排验收](../architecture/reviews/2026-12-02-record-operator-graph.md) · [写入恢复验收](../architecture/reviews/2026-12-02-record-operator-write-recovery.md)

**2026-12-02 R08／R10 编排数据绑定。** 静态图和动态 DAG 可显式用 `InputList` 组装节点输入或最终结果，有限列表分发可选数组汇总。模型 Planner 通过 `array_bindings` 开启递归 Schema，评测入口可检查数组元素来源与顺序。Temporal 修复了普通动态 DAG 的显式数组输出采纳，并保留旧 History 回放路径。真实模型规划质量、任意循环与工作流流式数据路由继续待验收。[静态与动态绑定验收](../architecture/reviews/2026-12-02-array-workflow-bindings.md) · [模型数组验收](../architecture/reviews/2026-12-02-model-array-bindings.md)

2026-11-10 固定 HTTP 写接口（有限验收完成）：在 `3965925` 基线补固定 PUT／PATCH 与严格 bool `allow_empty_204`，默认 POST／GET source 身份与传输实参保持。原 ToolPolicy、审批、unknown、线程所有权及 Local／Temporal 权威不变。源码／仓库外准确安装同12模块、280项各全过，零失败／跳过；原包／源码／安装所选 POST／GET Local 发布元数据一致。仅运行依赖9条检查含真实回环审批重开／重复回执、wheel／sdist 重建后运行；468产品一致。准确私有候选 `0.1.0a8+httpwrite.a4280abf0e1f6df9`，不替换推荐组合。原315份包、35份非本批文件与全部失败保留；本批未重跑全框架、真实Temporal／模型或平台矩阵，不关闭完整R项。见[工具指南](http-tools.md)、[能力对照](../architecture/reviews/2026-11-10-framework-comparison.md)与[验收](../architecture/reviews/2026-11-10-http-write-methods.md)。仅本地提交，不推送／公开发布。包内文档为冻结时快照，最终记录不重建原包。

2026-11-10 有界循环（有限验收完成）：在 `085c0f5` 基线增加显式BoundedLoopPolicy及planners／plan_verifiers两个bounded-loop工厂。同一纯策略提出原单节点DAG并检查已采纳结果，使用原修订与父子Run，不新增执行权威或放开静态环。准确候选 `0.1.0a8+loop.1f1b6e386ee578cd` 固定468产品／1596执行输入；源码／目录外安装同26模块、692个ID全通过／零跳过；真实Temporal同2个ID各2/2通过，覆盖三轮收敛、第二轮审批静止窗口Worker进程重启、命令去重与History回放。仅运行依赖15条、指南首Python原文、完整审批应用及sdist468产品一致、所选8个catalog／普通发布与默认策略表兼容通过。同冻结输入完整离线自然退出0，16001通过／917条件跳过、零失败／错误，共16918项；旧16731个ID与原通过状态保持、新增187项、本批692项在整轮全过，原五个10秒恢复窗口通过。原313份包、35份非本批文件及封存证据SHA保持，pytest／guard与12个服务测试进程退出。原失败、推荐组合与Alpha保留，本轮仅本地提交，不推送／公开发布，不授予新平台、模型质量或完整R项。见[指南](bounded-loop-workflows.md)、[验收](../architecture/reviews/2026-11-10-bounded-loop.md)与[当前交付](current-delivery.md)。

2026-11-10 有界批量规划（有限验收完成）：在 `aa77b90` 基线增加显式 `FanOutDAGPlanner` 与 `planners/fan-out` 工厂。有限列表按原索引绑定分发给已注册成员，可选由已有汇总成员处理稳定结果映射；Local／Temporal继续各自唯一执行权威。准确候选 `0.1.0a8+fanout.b4d9e82927e77bf2` 固定466产品／1588执行输入；源码与目录外安装同22模块、498个ID全部通过，零跳过；真实Temporal同2个ID各2/2通过，覆盖正常批处理与审批静止窗口Worker进程重启及History重放。仅运行依赖15条检查、指南首Python原文、跨进程完整示例、sdist466产品一致及所选8个catalog／默认发布身份兼容通过。同冻结输入完整离线自然退出0，15816通过／915条件跳过、零失败／错误，共16731项；原16631个ID与通过状态保持，新增100项及本批498个定向ID按实际审计核对，原五个10秒恢复窗口通过。两个Service条件跳过不代替其独立真实运行。原311份包、35份非本批文件与封存原始证据SHA保持，pytest／guard及本批8个服务测试进程已退出；原失败、推荐组合与Alpha保留，不关闭完整R项或授予模型质量／新平台资格。见[批量指南](fan-out-workflows.md)、[本批验收](../architecture/reviews/2026-11-10-fan-out-planning.md)与[交付入口](current-delivery.md)。本地提交以Git记录为准；未推送或公开发布。

**2026-11-09 节点／检索后续维护（有限验收完成）：** 仅补 Local 节点公共注册端口漂移与异步检索跨 TTL 的既有契约漏洞。准确候选 `0.1.0a8+guards.34d5fe53e3fe66ef` 固定464产品／1580输入，源码／目录外安装同603个ID通过，独立运行依赖10条、sdist464产品一致及所选8个catalog／组件身份兼容通过；安装首轮600通过／3个构建夹具错误保留，补隔离测试工具与冻结输入后同组重验通过，不改产品依赖。同一冻结输入完整离线自然退出0，15718通过／913条件跳过、零失败／错误，共16631项、JUnit2347.255秒；审计确认原16598个ID及状态保持、新增33项全过、本批603项及原五个10秒窗口全过，不借上批整轮成绩代签。原执行权威、Action、预算、回执与来源validate保持；本轮已保存回执的await漂移场景中Run保持失败终态，冷恢复只结算该回执、不重派发；不新增或关闭完整R项。原308份包、所有失败及推荐组合保持，见[本轮记录](../architecture/reviews/2026-11-09-framework-maintenance.md)与[交付入口](current-delivery.md)；本地提交以Git记录为准，未推送或公开发布。

**2026-11-09 容量背压／关闭诊断维护（有限验收完成）：** 新默认节点 owner 的专用未 claim 容量证明沿原 History 有界 timer，保持 Action／attempt／effect key／预算；独立 History timer Task 和持久 Action ACK 序号覆盖所选确定性恢复。关闭诊断保留原 report 和同实例重试。准确候选 `0.1.0a8+capacity.c5a29d8fa601a9ec` 的源码／目录外安装各884项及真实Service同5个ID各5/5通过；运行依赖16条、sdist464产品一致及所选元数据兼容检查通过。完整轮15685通过／913条件跳过、零失败／错误，16598项、旧16490个ID全保留、本批884个定向ID及原五个10秒窗口通过。本轮新默认节点容量 P2 在选定范围闭环，原部分中止／失败保持；913跳过中的5个Service用例不代替其独立真实5/5证据。准确范围见[本轮验收](../architecture/reviews/2026-11-09-temporal-capacity-close.md)及[交付简表](https://github.com/RalfNick/relf-agent/blob/3ead6ec67c279162ced61928411e4d87c5d0f1c2/docs/current-delivery.md#先选择交付快照)。原失败保留，旧任务继续原包／匹配 Worker，不增加其他能力或关闭完整 R 项。本地提交以Git记录为准；未推送或公开发布。

**2026-11-09 R25 节点扩展检查：** 新增 `node-executor/core` 固定 N01–N10 和独立参考／示例，复用原 Local 权威，不改变旧四角色摘要。源码／准确安装各815项与运行依赖14条检查已通过，完整源码回归15582通过／908条件跳过、零失败／错误，见[指南](node-adapter-contracts.md)；仅限 fixture 配置下的 Local 读取型核心，不关闭完整 R25，写、Temporal、实际业务和独立采用保持开放。

**原始容量复现（本轮修复前）：** Temporal 默认受管理节点 owner 为16槽，饱和的无启动拒绝可能使子Run失败；合法 max_concurrency 不保证跨Run Worker容量，不能据13项所选Service验证推导自动背压。本轮围绕原独占准入／真实停止下的有界等待／恢复契约修复，原失败记录保留；新默认节点发布已按上述有限范围验收；原owner和原包保留原行为，不外推跨宿主公平队列或新的全局容量能力。

**2026-11-05 Temporal 节点增量（有限验证已通过，整轮夹具失败定向闭环）：** R04 的 Temporal Registry／Profile 工厂装配、R08 的无会话受管理 executor 串并行图及 Team／Dynamic 嵌套、R19 的原 Parent History／Native 单 Tool 子 Run 适配已实现，详见[指南](temporal-managed-nodes.md)。源码／准确隔离 wheel 各13项真实 Service 恢复测试和各690项同组回归、仅运行依赖10条检查已通过；所选3份旧普通 History 各自回放通过，不授予旧 Coding 或任意旧 History 兼容。原完整源码回归为15479通过／1失败／908跳过；唯一失败确认为旧 ACK 测试夹具缺少 `_manifest`，仅补夹具后源码／准确安装原模块各8项通过，产品459文件未变，未重跑整轮，见[本批验收](../architecture/reviews/2026-11-05-temporal-managed-nodes.md)，不关闭完整 R 项。会话／跨 Turn 原生历史、Coding、部署准入、parent completion 等节点组合及循环／流式工作流继续开放；原 a8、推荐包和此前成绩保持范围。

**2026-11-05 复核：** Local 通用节点已交付；主要剩余差距是 Temporal 同契约、循环／状态合并、完整增量／多模态、现成生态、应用运维及对等质量，见[新对比](../architecture/reviews/2026-11-05-framework-alignment.md)。本轮只修复已有 Schema／Embedding／聊天边界，见[维护验收](../architecture/reviews/2026-11-05-framework-boundaries.md)，不新增或关闭完整 R 项。原 a8／私有推荐包和历史资格保持，源码推送事实以[当前交付](current-delivery.md)为准。

**Local 通用受管理异步节点（2026-11-04）：** 本地源码新增 `GraphNode(executor=...)` 与版本化 `NodeExecutorRegistry`，覆盖 Local 串行／有界并行图及原 Team／Dynamic 中的嵌套图。R04 增加可选 `workflow_executors` Profile 组件，沿原 JSON／TOML、同步／异步工厂与资源台账装配；R08 通过纯编译 lower 到现有 v2／v3 Tool 计划，继续复用原 Action、审批、预算、效果核验、回执采纳及恢复，不增加状态机或执行权威。用法见[节点指南](managed-async-nodes.md)，本批最终验证与制品范围见[本批记录](../architecture/reviews/2026-11-04-managed-async-nodes.md)。完整 R04／R08 及其余 R 项仍开放；Temporal 继续拒绝 executor 节点（含嵌套）及该 Local 装配组件，循环、专用节点族与流式 Workflow 保持后续。以下带日期段落保留当时范围。

2026-11-03 本地源码已补[固定GET查询与增量策略声明](../architecture/reviews/2026-11-03-foundation-gaps.md)，相关源码／安装各440项通过；原推荐包不变，源码、测试与文档已本地提交，未推送。只关闭R04／R12／R22的两个有限缺口，不关闭完整R项。

当前推荐制品、支持矩阵与唯一执行状态以[当前交付入口](current-delivery.md)为准。下方批次／Alpha／“下一步”均按原日期与制品解释，不是新的执行队列。

**当前有限目标已收口（2026-10-29）：** 三批交付和最后观察成本诊断按[逐项核对](../architecture/reviews/2026-10-29-observer-cost.md)完成，不自动续加新功能。推荐仍是451产品精确私有包，旧Alpha及78条真实质量记录不改。没有未关闭的重要本批审查项；三个监控退出失败阶段已独立故障验证，转为长期自动pytest回归仍是低优先级覆盖待办。更多平台／公开发行、复杂Temporal新增组合、完整R01–R26／M1、外部采用及对等评测保持各自原范围，不借本批通过代签。以下前批“下一步／仍待”描述当时快照。

**默认任务质量本批通过（2026-10-29）：** 当前精确私有包四条参考链路78/78，严格逐案例三次重复、可见引用及实际冷重连通过，见[本批记录](../architecture/reviews/2026-10-29-default-task-quality.md)。这只关闭有限质量门槛；下一有限批次分离profiler计量开销再判断产品热点，完整M1／R项／外部采用和框架对等仍独立。

**有限异步节点配置收口（2026-10-29）：** Local 通过显式 `providers={}` 和现有 Tool Action 运行纯工具图；graph 模板提供可安装的 async 订单／库存应用与原工厂恢复。没有新节点类型、执行引擎或 Temporal Tool 扩展，不关闭长期 R 项；同包验收、兼容与唯一私有包见[本批记录](../architecture/reviews/2026-10-29-model-free-local-tools.md)。下一批转向固定最终配置的真实任务评测；任意循环／流式数据流继续后置。

**开发体验增量（2026-10-29）：** 默认 starter 直接导出可编辑的 Agent→Session→RAG→Facts→Workflow 应用，以及 Provider／异步工具／组合记忆替换示例。范围和私有包见[本批清单](../architecture/reviews/2026-10-29-installed-support-journey.md)。复用既有能力，不新增或关闭长期 R 项；真实任务质量与有限异步节点独立验收。

**最新批次边界（2026-10-29）：** 当前只收口生命周期／事件／模型工具增量流，见[第一批交付清单](../architecture/reviews/2026-10-29-stream-batch-freeze.md)。R01–R26 是长期路线图；后续先降低开发成本，再单独验收有限异步节点及默认任务，不自动扩展后端、拓扑、适配器或企业能力。当时的 Temporal 直接 Tool 扩展草稿已移出本批，不计入能力完成数；已有 Local Tool 的后续配置收口见本文顶部。

**Temporal增量流实际证据（2026-10-29）：** 原生文本Agent的前缀／观察取消、审批去重、限额gap、等待审批时Worker进程重启与History重放，源码／目录外安装各3项通过。448产品文件未改，不增加R项；高级组合、在途Activity故障、响应／回执独立窗口及真实写／Journal仍待验收。见[Service记录](../architecture/reviews/2026-10-29-temporal-stream-service.md)。以下前批说明保持其原快照范围。

**增量流维护（2026-10-29）：** 并发第二次读取只拒绝该调用，不关闭原观察者；超大整数超时统一拒绝，补齐源取消发生在迭代器关闭期间的清理债务／重试回归。保持原权威、业务取消与游标规则，不增加或关闭新的 R 项，见[本轮记录](../architecture/reviews/2026-10-29-stream-observation-boundaries.md)。原 a8、前批验收与历史失败保留，未提交／推送或公开发布。

**统一增量展示（2026-10-29）：** 前批高层订阅已本地提交 `19dcc60`，未推送。后续工作区提供 opt-in 模型文本／显式异步工具 JSON 进度、原游标的类型化 `stream_updates()` 和响应／回执结束标记；默认关闭，增量不采纳决策、确认效果或推进业务 revision。覆盖 Local SQLite 审批／关闭重开与已保存响应／回执恢复，Temporal 目前仅纯状态、模拟 Signal、SDK 活动装配／沙箱验证；真实 Service 故障窗口仍待验收。见[指南](agent-stream-updates.md)和[本批记录](../architecture/reviews/2026-10-29-agent-stream-updates.md)。不关闭完整 R22，不计为 R09，不重建 a8 或推送／公开发布。以下前批记录保留原时间范围。

**能力对齐增量（2026-10-29）：** 按用户本轮授权复核现有分层与 AgentScope／LangChain／LangGraph 的差距，补齐既有 H2 的 AgentRun 持久事件订阅入口和 R22 事件数据校验。复用原 RunRef／游标／Local 与 Temporal 权威；只交付观察入口子集，不关闭 R22，更不将它计为 R09 流式 Workflow 或模型 delta。整体判断、其余差距及本批验收见[完整 review](../architecture/reviews/2026-10-29-framework-alignment.md)。原 a8 与历史证据保持；当前增量未推送或公开发布。

**控制返回值维护（2026-10-29）：** TaskControlBridge 在深拷贝前校验嵌套 DTO 数据，非法原生对象、循环数据与状态字段统一为 ValidationError；保留原命令恢复、合法拒绝和数据分离。不增加或关闭 R 项，不重建 a8，见[本批验收](../architecture/reviews/2026-10-29-task-control-values.md)。本轮仅本地提交，不推送或公开发布。

**回执与关闭观察维护（2026-10-29）：** 配置路由拒绝未完成、错命令／目标或非有限JSON的回执，合法回执返回独立副本；原控制拒绝和缺失回执路径保持。LocalA2AService观察取消等待后的后台关闭异常，原阶段重试和直接等待失败传播保持。不增加或关闭R项，不重建a8，见[本批验收](../architecture/reviews/2026-10-29-receipt-and-close-observation.md)。仅本地提交，不推送或公开发布。

**资源与定义入口维护（2026-10-29）：** 拒绝实际清理开始后的新资源登记，含失败、取消、完成和共享Context；已有资源继续原关闭重试，被拒绝资源由创建方负责。高层Agent仅在`definition=None`时选择默认值，显式错误空值拒绝，合法Spec不经过真值替换。不增加或关闭R项，不重建a8；见[回归和安装记录](../architecture/reviews/2026-10-29-resource-and-definition-admission.md)。本轮仅本地提交，不推送或公开发布。

**关闭边界维护（2026-10-29）：** 缓存的可选控制／观察端口在异步关闭及取消外层等待后继续拒绝业务访问；同一资源台账的重入／并发清理明确拒绝，失败或取消后保留原资源并允许安全重试。不增加或关闭 R 项，不重建原 a8 制品；详见[回归与隔离安装](../architecture/reviews/2026-10-29-runtime-cleanup-boundaries.md)。本轮只本地提交，不推送或公开发布。

**维护源码（2026-10-29）：** 修复 CLI 正常命令退出未检查 Engine 关闭完成的契约缺口；同步关闭返回非 `None` 或抛异常时不再报告成功。原命令受理事实和 Coordinator 责任保留，不增加或关闭 R 项。详见[维护记录](../architecture/reviews/2026-10-29-cli-execution-cleanup.md)。a8准备提交`199334d`已按授权推送；原a8制品不含本补丁，所选平台、远端CI及公开交付仍须独立验收。以下各批次“未推送／未打包”描述当时状态。

**当前a8准备（2026-10-26）：** 纳入`ac92006`／`7e9fac1`的既有扩展失败清理修复，不增加或关闭长期R项。新制品、安装／平台资格与外部待办见[a8清单](alpha8-validation-status.md)及[唯一交付摘要](implementation-status.md#当前交付摘要)。原a7、私有维护验证包与下方各历史批次的成绩不授予a8。本轮仅本地提交，不推送、触发远端CI或公开发布。下方带日期的原批次说明保留各自历史语义。

**维护源码（2026-10-25）：** 修复自定义 CLI 工厂返回 Engine 后的校验失败清理与关闭重试；不增加或关闭 R 项。补丁尚未打包，不修改原 a7 制品或借用其安装／平台成绩，验证见[维护记录](../architecture/reviews/2026-10-25-cli-factory-cleanup.md)。发行时须明确选择原 a7 匹配源码或另行冻结包含补丁的新版本；不触发远端 CI、不推送或公开发布。

**当前 a7 收尾（2026-10-24）：** `8a58986` 已按授权推送，原包的本地 Linux ARM64 三 Python 以2 CPU／2 GiB、断网串行各通过311＋16＋9项及两 starter。当前优先待办为**原生 AMD64／远端同包固定门禁、PyPI／TestPyPI 权限及 Publisher、获准后的上传与公开安装核对**。详细证据与边界见[a7 清单](alpha7-validation-status.md)与[唯一交付摘要](implementation-status.md#当前交付摘要)。本批只完善验收与操作说明，不改 SDK、版本、原包或门禁，不触发远端 CI、不推送或公开发布，不增加或关闭新的 R 项。a6 原制品、历史失败和官网固定教程保持；下方维护与历史段落不覆盖当前范围。

**2026-10-24 当前维护：** 同步装配中断清理、连续教程版本和网站状态的 review 修复，属于 a6 后未发行源码，不关闭新的 R 项。冻结 a6 原制品、manifest 与历史成绩保持；官网已迁移并部署固定 a6 教程，SDK 的原生 AMD64／远端门禁及公开发行仍待验收。当前事实以[唯一交付摘要](implementation-status.md#当前交付摘要)为准；以下日期段落保持原批次语义。维护回归见[本次记录](../architecture/reviews/2026-10-24-alpha6-review-fixes.md)。

**当前a6入口迁移（2026-10-23）：** `relf-agent==0.1.0a6`统一Python导入`relf_agent`、CLI`relf`／`relf-*`。仅移动已有实现和公共入口，不扩功能；`RALF_*`、`.ralf`、数据库及协议标识保持。新旧任务使用独立版本环境，不提供自动History或指纹迁移。原a5及更早制品、记录和历史失败保留。当前独立制品、实际验收和待办见[a6说明](releases/0.1.0a6.md)、[a6清单](alpha6-validation-status.md)和[PyPI准备](pypi-publishing.md)。本轮只本地提交，不推送、触发远端CI、配置账号或公开发布。

以下a5及更早条目保留其各批次范围，不作为a6实际资格。

**当前维护（2026-10-23）：a5发行名统一。** `relf-agent==0.1.0a5`保留`ralf_agent`导入和`ralf`CLI，继承a4既有行为，只更新发行元数据、安装提示和发布校验；不关闭新的R项，不扩大能力或兼容承诺。实际范围见[a5清单](alpha5-validation-status.md)。原a4制品、Linux验收及所有历史失败保持；完整SDK CI的既有失败见[独立记录](../architecture/reviews/2026-10-23-sdk-ci-dependency-fix.md)。工程优化后置，本轮不推送或公开发布。

**前批a4维护（2026-10-23）：** 按授权准备包含 `210a79e` 公共契约修复及 `672d0cf` Coding 测试夹具修正的独立 `0.1.0a4`。准备提交 `b545aba` 已推送，并以该提交建立默认 `main`；官网入口已同步。本轮补齐a4原包的Linux ARM64／原生AMD64三Python版本固定门禁与取回证据复核，不扩功能、不关闭新的R项、不公开发布a4；账号配置、上传和公开安装待完成，工程优化后置。a2 公开入口及 a2／a3 原包和失败记录保持；a3 发布暂停，a4 使用自己的精确 SHA 与实际报告。进度和外部待办见[a4 清单](alpha4-validation-status.md)。

本批补齐Coding合成CLI准备与失败装配顺序，产品和原期限不改；最终完整离线 **14,089通过／891条件跳过／零失败与错误**，原五项全部通过。原五项失败及中间一轮Workspace超时保留，历史瞬态原因不追认；见[取证与完整复验](../architecture/reviews/2026-10-22-coding-regression-fixture-readiness.md)。该源码回归不新增R项完成资格，也不代签新a4安装、平台或原dev19所选S2资格；原a2／a3验收不改写。

**历史a2收尾（2026-10-22）：** 本轮首版交付事项已收口：a2原两包保持，原生AMD64／ARM64三Python基础门禁通过；原缺Temporal SDK的指纹单项已独立补齐；[GitHub Alpha](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a2)和匿名公开安装已完成。额外源码全量14,003通过／891条件跳过。PyPI、独立采用、完整M1及长期R01–R26仍单独开放，不自动扩展本轮任务。状态见[验证清单](alpha2-validation-status.md)，证据见[公开交付记录](../architecture/reviews/2026-10-22-alpha2-public-release.md)。原S2所选18/18和所有历史失败保持。

**历史dev13结果（2026-10-21）：** 同一私有a2.dev13（SHA `a4f5fec1ebd0a5783e88c839984f8e582ed24529fad47cf2f7c06769bfbdd8af`），442产品字节不变、不重建制品。用户仅将S2既有统一Activity80改90，其余期限保持，SDK默认不变。并行诊断1通过／374.414秒；首项1通过／436.114秒并清理后才运行剩余17项，结果15通过／2失败／零跳过，正式矩阵合计 **16/18通过**。矩阵并行图再次通过／352.956秒，原递归及冷交接第二Turn仍在ready80失败，关闭CloseIncomplete；两意外schema及hard-kill精确预期保留均保存，自有服务已停止、零停止错误。受影响源码及同包隔离安装各134通过／零跳过；本轮未重跑无筛选全量，前批13819通过／891缺配置跳过仅为历史证据。未找到可安全删去的重复校验，本轮没有追加产品修复，不将性能波动归因于单一配置或将旧失败报绿。**S2／P3-2／第三阶段仍开放**，不推送或公开发布；见[本批记录](../architecture/reviews/2026-10-21-s2-activity90.md)。

**S2五项修复复验（2026-10-20）：** 私有a2.dev5安装包定向复验3通过／2失败／零跳过：效果ACK、实际部署结束ACK和精确预期保留的hard-kill通过；递归正常组合在第二轮审批就绪80秒失败，第一轮完成且关闭／退休通过；递归冷handoff仍在初始就绪80秒失败，伴随CloseIncomplete，尚未进入目标交接窗口。该包没有重跑完整18项矩阵，不能与dev4的其他通过项拼成全绿。相关源码124项、默认材料／两旧History／两starter通过；dev5完整回归已主动中止，5800通过／139跳过不能当完整通过。S2／P3-2／第三阶段仍开放，原失败及本批两schema／原未知义务保留，自有服务已停止。见[修复与复验](../architecture/reviews/2026-10-20-s2-five-failures.md)。

**前批600秒门槛调整及结果（2026-10-20）：** 用户已将原360秒整链上限调整为600秒，其余四项故障300秒及所有单操作／关闭期限保持。未改产品的a2.dev4首项1通过／437.953秒；随后17项12通过／5失败／零跳过，正常组合合计12通过／1失败，五故障1通过／4失败。剩余递归审批就绪80秒及关闭、冷handoff、部署结束注入标记和PG连接析构告警等问题；硬崩溃预期保留与关闭责任待核对。效果ACK另行独立1通过，不覆盖矩阵失败。S2／P3-2／第三阶段仍开放，旧360失败、3个schema及失败容器／数据库保留，自有服务已停止；不推送或公开发布。见[修订验收记录](../architecture/reviews/2026-10-20-s2-600-second-gate.md)。

**前批360秒S2剩余项（2026-10-20）：** a2.dev4修复同一Coordinator自竞争查询及Session关闭启动阻塞，原360首项仍失败／JUnit398.311秒含收尾；本次4次写入、Session／Assembly关闭及两root退休通过，但完成采纳／会话收敛未在整链期限内结束。其余17项继续等待首项通过。History显示Activity排队很短，Tool与多层观察／核验仍较慢；重复通知可能包含必要停止事实，尚无安全合并证据，未修改该协议或继续盲调缓存。原失败、694配置跳过及夹具修正范围分别保留，见[本批记录](../architecture/reviews/2026-10-20-s2-query-buffer-and-session-close.md)。

首版剩余交付项以[Alpha收尾表](releases/0.1.0a2.md#首版收尾状态)为准；已选本地优化、外部前置条件和长期能力分开。最新维护记录见[公开交付](../architecture/reviews/2026-10-22-alpha2-public-release.md)，历史dev段落不作为新增排期。

当前交付与优先级统一见[唯一当前状态摘要](implementation-status.md#当前交付摘要)。基础SDK本轮范围已收口，第一／二阶段维持原冻结证据；下列R01–R26为长期清单，历史批次的“下一步”不覆盖当前排期。第三阶段仍按[冻结矩阵](phase3-support-matrix.md)推进，S2原失败与验收要求保留，性能专项已于2026-10-20获明确恢复并执行，原dev13按用户修订的Activity90及整链600秒复验为16/18；后续dev19已完成同包18/18，所选范围以当前摘要为准；可选CLI便利入口等不延长基础交付。

**2026-10-18收口：** [所选P3-3最小服务控制与必要恢复已验收](../architecture/reviews/2026-10-18-p3-3-closeout.md)。原始HTTP／容量／Coding记录及20组制品校验已归并；未封存Parent的必要取消与机械恢复由原History推进，已封存资源关闭复用完整原封存校验。随后P3-4／P3-5已按各原最小范围有限验收；原S2/P3-2、P3-A整体及长期目标仍开放，全部原失败和门槛保留。用户已允许独立候选验收，仅调整顺序，见[当前记录](../architecture/reviews/2026-10-18-candidate-verification.md)。

**P3-4冻结最小范围已验收：** 原认证／Scope路由、TaskControlBridge与资源交集保持；可替换[脱敏审计](service-audit.md)、双有效身份Local／Temporal所选越权拒绝、[Local工作消息压缩](local-retention.md)和[原封存树下PG冗余效果副本清理](temporal-retention.md)均有产品入口及有限验收。最终442产品包源码／安装各234 passed／22配置skipped，同包真实服务24 passed／零跳过；[逐项核对](../architecture/reviews/2026-10-18-temporal-effect-retention.md#p3-4门槛核对与后续)保留原制品、故障与恢复证据。主效果、冲突／未知、幂等和实际停止证明不删，实际DELETE后UUID不符回滚。审计仍是best-effort、维护不等于Run遗忘，未选Local复杂组合拒绝，不外推全矩阵／企业完整权限。

**独立限制与下一步：** SDK `drive` 的预查询可能与父级不可逆封存并发，随后收到 `definition_mismatch`；原状态和证据保留。最初4项Temporal输入夹具失败已在本次候选中定向修复，历史失败保留，最终完整离线回归13,374通过／891配置跳过，安装275项通过；首轮24项夹具失败及修复记录保留。P3-2/S2原360秒失败继续后置／开放；P3-5所选Local／Temporal／PG原数据恢复与版本回退已按[有限范围验收](../architecture/reviews/2026-10-18-framework-backup-restore.md)，原制品不变；P3-A整体仍未完成；用户已允许独立候选回归、安装、约定兼容及原服务核对，S2原门槛保持。长期R01–R26、外部采用、强制耐久合规审计与通用数据治理保持原范围。以下Dev段落为各自历史快照。

Dev118 已接通内部所选 Worker 的原 Run／Parent SDK 部署准入：实际 namespace UUID／原 epoch／Registry claim 和有界原 Parent 链先于业务派发，Agent／顺序／图／Team／Dynamic／嵌套后代共享一个根槽位。Activity carrier 保留原 handler 请求 SHA，受管理 Context、limits、completion 和 Session 写入阶段已有契约回归；默认发布保持兼容。冻结源码与独立安装各通过 814 项受影响检查、17 项实际 Service；最终验收出处以[本批登记](../architecture/reviews/2026-10-14-temporal-deployment-dispatch.md)为准，不替代阶段全量回归或模型质量证据。

批次 2 的必需下一项是公共 Engine／Profile 装配、不确定启动／重复回执恢复、Coding 物理关闭与 Session coordinator 准入，以及原树、零金额／unknown、辅助阶段和真实 handler 闭合后的幂等安全释放。当前公共入口与所选 Coding／coordinator 路径仍拒绝，held claim 没有释放操作；这些门槛不能因内部 SDK 派发通过而删去。完整所选矩阵验收、后续服务观察／控制、身份 ACL、保留与框架恢复继续开放。以下 dev 段落为历史范围。

Dev117 在原 CommandRegistry History 增加部署准入基础：固定完整策略与 namespace、部署隔离地址、Scope 命令身份、原子根限额，以及原根执行 epoch 身份登记。实际服务覆盖并发、容量拒绝无回执、重复命令、队列固定、Worker 重启与 History 重放；这些是登记协议证据，尚未验证业务 Run 的 SDK 绑定。公共 Engine／Profile 继续拒绝部署策略；原 Run／Parent 调度、子孙传播、不确定启动与物理安全释放仍需下一批实现，批次 2 未关闭。见[契约](../architecture/specs/temporal-deployment-admission-contract.md)和[验收登记](../architecture/reviews/2026-10-14-temporal-deployment-admission.md)。

Dev116 交付[Local 部署准入](deployment-admission.md)，在原 SQLite 权威固定全部署／每 Scope 根容量，原后代共用根占位；原 Profile 可通过 Builder 宿主参数继续恢复 legacy。槽位释放核对持久义务与真实工作，失败及恢复见[验收登记](../architecture/reviews/2026-10-14-local-admission.md)。下一必需门槛为 Temporal 原 History 部署准入与实际服务证明；其 command registry 累计记录容量、单 Run 并发和 Runner 容量均不能替代。批次 2、第三阶段与 R01–R26 仍开放。

Dev115 补齐[Local 持久期限](local-execution-policy.md)与原编排的审批到期、宿主计时诊断、实际线程保留及冷恢复；[验收登记](../architecture/reviews/2026-10-14-local-deadlines.md)区分实现、源码、安装与历史兼容。批次 2 的部署原子准入／容量尚待交付，服务观察、身份 ACL、保留及框架恢复仍按第三阶段矩阵继续开发。

当前执行依据为[第三阶段支持矩阵](phase3-support-matrix.md)。Dev114 首批补齐[Temporal 策略配置](temporal-execution-policy.md)：原期限／审批策略通过 SDK／JSON／TOML 与同步／异步工厂装配，内置非法配置提前拒绝，错误自定义返回值不得静默省略。本批[验收登记](../architecture/reviews/2026-10-14-temporal-policy-profiles.md)单独管理源码／安装、实际恢复与兼容；部署准入、服务控制／持久观察、身份／权限、保留与框架恢复仍待后续批次。

第二阶段已按[冻结支持矩阵](phase2-support-matrix.md)收口；R01–R26是长期路线图，安全拒绝的未选择组合不自动阻塞阶段。Dev113顺序／递归Temporal Coding的所选真实服务、安装、兼容与完整回归已通过，第二阶段随本地提交冻结；当前工作转入第三阶段服务化与企业治理。远程Facts联合索引／自动维护、其他Runner、跨宿主及完整daemon负向自动恢复继续保留，不能以历史批次未支持段落扩大当前必需项。

Dev112 补原 CREATE broker／两层单次 gate、真实处理器生命周期、固定源码与别名身份、持久回执和 `create_not_dispatched` 专用证明；原 Local／Temporal 采纳和实际排空后才释放容量。新选定20／21，旧18／19使用 immutable dev111 Worker，未选定默认保持。验收见[本批记录](../architecture/reviews/2026-10-14-coding-create-supervision.md)。CLI 监督与严格未发送窗口不再笼统列为未实现；可能已发送但 daemon 终态丢失、持久排队、公平性、跨宿主、嵌套／sequence Coding 及复杂真实质量仍开放，完整 R13／第二阶段未关闭。下述历史段落按各批次保留。

Dev111 补同物理 Runner 根容量、一原 invocation 等待、持久原义务、原 CID 冷控制恢复与所有权 CAS；新选定 Temporal18／19，旧16／17需要 immutable dev110 Worker。能力按[本批验收](../architecture/reviews/2026-10-14-coding-root-capacity.md)分层登记。create 空查询的负窗口、CLI监督、持久排队、公平性、跨宿主、嵌套／sequence Coding 与复杂真实质量仍开放，完整 R13／第二阶段未关闭。

Dev110 已验收直接 Agent 成员子集：实现原 Temporal 父 History 的一层 Agent Team／Dynamic Coding，固定有效成员绑定、物理停止与结算双重背压、replan 历史义务和 pending-only DAG patch。未选定默认字节保持；嵌套／sequence 成员、跨父容量、不确定 create／CID、跨宿主及复杂真实质量继续开放。验收按[本批记录](../architecture/reviews/2026-10-14-temporal-coding-orchestration.md)登记，不以实现或测试数量关闭完整 R13／第二阶段。

Dev109 接通固定 Responses 模型连接、延迟解析的可替换凭证源和 Local／Temporal 显式装配，继续复用原 Action／History 执行权威。dev109 当时选定 Temporal 发布为 native protocol 2／binding 14、静态组合 version 3／binding 15；旧选定发布需要匹配的 immutable Worker。安装包真实 DeepSeek 的三类有限 POSIX Coding 任务各重复三次，通过 9/9 次、78 项独立禁网容器检查；不代表通用 Coding 质量或 AgentScope 对齐。Temporal Team／Dynamic／嵌套 Coding、跨父全局容量、跨宿主和不可确定 create／CID 窗口仍开放，完整 R13／第二阶段未关闭。 见[连接指南](codex-model-connection.md)和[本批验收](../architecture/reviews/2026-10-14-codex-model-connection.md)。

Dev108 已验收有限 Temporal 有界静态 Agent 图 Coding：协议 13／组合版本 2，在原父 History 按有效 Runner 授权调度不同资源并行和共享资源背压；财务已结算但未证明物理结束的原子仍占槽。关闭尝试全部独立原叶、准确核对 PG／History 完整请求并重扫，失败保留资源；停止失败恢复不会重开取消中的业务。Team／Dynamic 的持久选择阶段、跨父全局 Runner 容量、嵌套／直接 Tool、专用认证和真实 Coding 质量仍开放，完整 R13／第二阶段未关闭。 见[并行指南](temporal-parallel-coding.md)和[本批验收](../architecture/reviews/2026-10-14-temporal-parallel-coding.md)。

Dev107 已验收有限 Temporal 串行 Agent 图 Coding：显式 `coding_composition=True` 依赖原 Coding 开关，协议 12 固定原父子请求、namespace UUID 和 SDK epoch；原 History 继续管理调度、审批、结果和预算，PG 只存证据。owned 关闭排空真实 SDK 提交、关闭已有提交准入，并采纳原后代的物理停止；未知效果与整个子 cap 保留。直接 Tool／并行／Team／Dynamic／嵌套 Temporal Coding、跨宿主、专用原生认证和真实 Coding 任务质量仍开放，完整 R01–R26／R13／第二阶段未关闭；dev99 四链路保持冻结。 见[组合指南](temporal-coding-composition.md)和[本批验收](../architecture/reviews/2026-10-14-temporal-coding-composition.md)。

Dev106 完成有限 Temporal Agent／顺序 Coding 的有限实现与阶段验收：原 History 管理阶段准入、原 Tool claim／进程 owner、结果和预算；同一个 PG EffectJournal 持久化资源意图及回执。SDK／JSON／TOML 的原 Runner 绑定与 owned 关闭重试已接通，真实原生控制使用精确 readonly 配置保护。最终交付检查以[本批登记](../architecture/reviews/2026-10-14-temporal-coding-delegation.md)为准。复杂 Temporal Coding、跨宿主接管、不可确定 create／CID 窗口、专用原生认证和真实 Coding 任务质量继续开放；固定进程 peer 的业务协议验证不代替真实模型质量。dev99 参考链路仍保持冻结。

Dev105 将有限 Coding 委托扩展到 Local 图 Agent／直接 Tool 节点、串行／有界并行图、Team／Dynamic 和嵌套成员。复杂发布使用 `local-11`／`local-bindings-19`、`delegated_composition_protocol=1`；根级 Agent／顺序的旧路径和默认未选择工具的字节保持。原子 Run／节点 Action 继续拥有审批、额度和阶段准入；父级取消等待原后代实际停止，unknown 效果与 escrow 不因此清空。并行节点视图核对原 Run／Action／索引／资源，已排除的工具不影响调度，拥有资源关闭仍保留原权威供停止与退出回执。Temporal Coding、专用认证、真实 Coding 任务质量及完整 R01–R26／第二阶段继续开放。见[复杂组合指南](coding-composition.md)和[本批记录](../architecture/reviews/2026-10-14-coding-local-composition.md)，dev99 冻结链路保持。

Dev104 将可选 `runner` 绑定和异步 `tools/codex-coding` 声明接入原 Local 根级 Agent／顺序 Workflow，支持一个 Profile 中多个独立 Runner、精确 `registered-tool` 借用和 owned 关闭重试。显式绑定使用 Descriptor 3／`local-bindings-18`，省略角色保留原 Descriptor 1／2 与默认发布；工具授权交集和原 Run／Action／预算／审批权威保持。具体资源在模型 I/O 前复核物理身份，owned 清理开始前隔离原 Engine，停止或关闭失败保留 Coordinator 和资源账本。图／Team／动态／嵌套与 Temporal Coding 继续拒绝，原生认证和真实 Coding 质量未验收。见[配置指南](coding-profiles.md)和[本批记录](../architecture/reviews/2026-10-14-coding-bindings-and-profiles.md)；dev99 冻结链路不重复评测，完整 R01–R26／G1–G8／第二阶段继续开放。

Dev103 将[有限 Coding 委托](local-coding-delegation.md)接入原 Local 审批、预算、Action、阶段准入、未知效果和停止采纳；公共待停止存储查询与 opt-in 原容器移除补齐冷关闭保护。首期仅 SDK 根级未绑定 Agent／顺序 Workflow，真实 Docker 停止／旧 argv 失效与结构化假服务的业务恢复分别登记。下一门槛是 per-Agent／声明接入、复杂父级编排及 Temporal 原 History 准入／控制／共享 PG 证据；专用原生认证、真实业务 Turn、完整 G1–G8／R13／第二阶段未完成。dev99 继续冻结，验收详见[本批记录](../architecture/reviews/2026-10-14-local-coding-delegation.md)。

Dev102 增加[保留环境与共享 PG 启动证据](codex-coding-environment.md)：同容器冷检查、实际整容器停止、原 EffectJournal 原意图事务与共享纯规则已实现，最终受影响源码 301 项零跳过、PG 初始化路由 P1／全循环取消 P2 已实际复验闭环。下一批接原 Action 审批／阶段 grant、旧 worker 启动失效、原 Local／Temporal 停止采纳与 History；原始 argv 仍可重启，不宣称 fence。专用认证、业务 Turn 与完整 G3／G5／G7／G8／R13 保持开放。[本批记录](../architecture/reviews/2026-10-14-codex-environment-journal.md)保留无效中断全量，独立安装同 301 项零跳过、实际无模型控制／停止／冷重开通过，dev99 冻结范围保持。

Dev101 已补固定候选的[配置／原生控制检查](codex-coding-preflight.md)及有限 namespace 命令／后继停止证据。dev102 补共享启动日志基础，下一步以[原 Action 委托契约](../architecture/specs/delegated-coding-action-contract.md)实现原准入、History 绑定、停止采纳和冷恢复；专用原生认证与真实模型 Turn 待验收。控制检查不授予执行权，完整 R13／第二阶段继续开放。

第二阶段首批新增 [Codex 协议／启动日志基础](codex-runner-foundation.md)。回执丢失禁止重发，通信／证据组件不增加执行权威。完整 Runner、真实业务工具隔离、Local／Temporal 停止门禁及真实模型 Codex 验收未完成；第一阶段 dev99 冻结证据和 R01–R26 保留。

当前按用户修订的[分阶段交付门槛](delivery-gates.md)推进：四条有限 Local 参考链路的安装／必要恢复／质量／文档验证已通过，随本地提交冻结后转入环境执行阶段；服务与企业治理随后推进。R01–R26 保留，非阻塞扩展不自动进入当前批次。默认模型配置、失败历史和真实质量范围分别登记，不以案例分数宣称完整框架或 M1 验收。

Dev98 自动 Facts 索引维护首期子集已验收：来源快照分代、原 Graph ToolAction、准确效果日志和 ready-only Agent 门禁；SDK／JSON／TOML、owned／borrowed 与可编辑 memory-index 模板接通原 Session／Profile 恢复。最终冻结源码 8298 passed／617 配置依赖跳过，两套安装各 163 项零跳过，12 种配置／32 个实际 Turn、六类进程窗口和旧 dev97 的 16 组 Run／Turn 双向兼容通过。349 产品模块一致，四项审查问题由同一审查者闭环。首期仅原生 SQLite／Hash；真实语义／模型质量、远程及 Temporal 维护、后台／增量物理清理／GC、两项 P3 严格输入观察、完整 R01–R26／H3／M1 和外部采用继续开放。 见[使用指南](fact-index-maintenance.md)与[验收记录](../architecture/reviews/2026-10-13-fact-index-maintenance.md)。

Dev97 模型替换与业务组合子集已验收：固定 model-provider core P01–P10／tools P01–P16、可编辑 SQLite 供应方、SDK／JSON／TOML、同步／异步与 owned／borrowed 装配接通 Agent／当前来源 RAG／规则 DAG Plan／Supervisor Team。最终源码 8183 passed／617 配置依赖跳过；独立核心／SDK 各 205 项零跳过，修复后的安装应用共 192 种配置组合通过。六项 P2 经同一审查者闭环；实际原响应、审批效果与遗失响应窗口、旧 dev96 的 16 组 Run／Turn 双向恢复、8 类原生模型方法与默认及 K/S/Facts 字节兼容通过。345 产品模块与安装包保持一致。新返回模型证据以 128 层容器为界，超限保留完成与结算，历史已接收记录保持。未重新验收真实模型、远程服务、Temporal 或独立采用；完整 R01–R26／H3／M1、路由、索引生命周期和质量目标继续开放。 见[验收记录](../architecture/reviews/2026-10-13-model-adapter-contracts.md)。

Dev96 Facts 存储契约子集已验收：core F01–F10／managed F01–F16，独立 SQLite 替换、SDK／JSON／TOML、同步／异步装配及原提炼／受管理恢复通过。最终源码 7989 passed／617 配置依赖跳过；独立核心／SDK 各 262 项零跳过，每套安装示例完成同一应用 24 种配置组合及实际原工厂恢复。旧 dev95 的 16 组 Run／Turn 双向兼容、80 个已回收子进程、原默认／方法／K/S 字节及 342 模块一致通过。一次独立审查的三项 P2 已由同一审查者闭环，含慢速／最长及空白 namespace、历史计数与审计快照修复。本批没有重新验收真实远程服务、Temporal、模型／语义质量或独立采用；其他角色、索引生命周期、完整 R25／R01–R26／H3／M1 继续开放。 见[验收记录](../architecture/reviews/2026-10-13-facts-adapter-contracts.md)。

Dev95 Session 存储契约子集已验收：core 固定 S01–S10，receipts 固定 S01–S14；独立可编辑 SQLite 替换、同步／异步 SDK／JSON／TOML 装配及原保存恢复通过。最终源码 7727 passed／617 配置依赖跳过；独立核心安装 272 零跳过，SDK 166／1 服务配置跳过，安装示例 13 个实际命令通过。旧 dev94 默认和原 Run／Turn 的 68 个进程兼容验证、338 产品模块一致、隔离／取消及示例地址审查修复通过。本批没有重新验收真实 Temporal 服务、外部远程适配器或模型质量。严格原始非法输入、其他角色 Suite、独立采用与完整 R25／R01–R26／H3／M1 继续开放。
见[本批验收](../architecture/reviews/2026-10-13-session-adapter-contracts.md)。

Dev94 已验收 R25 首个知识检索适配套件：零配置不运行、固定 K01–K12、独立可编辑外部实现、SDK／声明替换／安装及真实本地恢复。原生 Temporal 兼容另验，不认证任意外部适配器。未验证能力不折算完成，完整清单和质量目标保持。见[本批验收](../architecture/reviews/2026-10-13-knowledge-adapter-contracts.md)。

Dev93 的持久用户输入子集已验收：问题和答案沿原 Run／Turn 保存，回复具有
独立命令回执，动态规划消耗原修订额度而不重置预算。最终源码 7339 passed／
617 配置依赖跳过；独立核心 259／SDK 277 零跳过，源码和安装 Temporal 各 12 项、
24 Worker 实际等待、48 条 History 重放；旧 dev92 兼容与六项审查修复通过。
R01–R26／H3／M1 整体目标、真实模型质量与独立采用继续开放。
见[使用指南](user-input.md)与[本批验收](../architecture/reviews/2026-10-13-durable-user-input.md)。

Dev92 R10／H3 父级完成验证子集已验收：显式可替换policy、真实子Run／工具回执、Receipt／Inventory纯gate、受管理模型stage、Plan反馈和Team拒绝沿原Local／Temporal权威实现，提供SDK／Profile和安装后默认参考。最终源码7126 passed／605配置依赖跳过；独立核心522／SDK413零跳过，实际源码及安装Temporal各7项／各23条History重放；旧91默认及六类原Run双向兼容、旧Local／Worker业务I/O前拒绝、321产品模块一致和自有服务退出通过。一次fresh review及同一reviewer修复复验闭环五项Important，包括根Session写响应丢失后的原回执／真实结束证明恢复。原通用推荐版本1／2默认保持；真实模型质量、完整R10／H3／M1／R01–R26及外部采用继续开放。见[使用指南](parent-completion.md)及[本批验收](../architecture/reviews/2026-10-13-parent-completion.md)。

Dev91 显式 Responses 推理续接子集已验收：保留原有序 output／密文／phase 和工具原参数，复用原 ModelContinuation／ModelHistory 与 Local／Temporal 执行权威，接通 SDK／Profile／四类评测 CLI。最终源码6792 passed／598配置依赖跳过（856.08s），独立核心安装494 passed／零跳过，实际源码Temporal5／安装Temporal17通过；311产品模块一致，旧90四类原Run及默认字节兼容。一次审查3个P2与1个CI Minor已修复，另5项公共边界回归通过；自有服务正常退出0并等待。原默认和历史发布不迁移；真实模型质量、完整R05／H3／M1／R01–R26及独立采用继续开放。见[使用指南](responses-reasoning.md)及[本批验收](../architecture/reviews/2026-10-13-responses-reasoning.md)。

Dev90 思考模型适配子集已验收：新增显式 DeepSeekThinkingProvider／deepseek-thinking，复用原 ModelContinuation／完整历史及 Local／Temporal 执行权威，接通 SDK／Profile／四类评测 CLI。保留非思考默认和原 Run；最终源码6519 passed／593配置依赖跳过（993.63s），独立核心安装266 passed／零跳过，实际源码Temporal4／安装Temporal12通过；308产品模块一致，旧89四类原Run和默认字节兼容。唯一审查2个P2已修复；自有服务退出0并等待。真实模型质量、完整 R05／H3／M1／R01–R26及独立采用继续开放。见[接入指南](deepseek-thinking.md)及[本批记录](../architecture/reviews/2026-10-13-deepseek-thinking.md)。

dev89跨Session原生模型历史子集已验收：最终源码6317 passed／589配置跳过（746.39s），独立核心安装243 passed／零跳过，独立安装真实Temporal76及Local/Redis/PostgreSQL50项通过。显式session/frame、每Agent继承/ref/禁用、同步/异步Profile和通用无SQL publication端口已接通；原根成功、准确CAS回执、失败候选排除及真实处理器责任保持。唯一审查4个P2及1个Minor已修复并复核；旧88四类原Run/默认字节兼容、Schema13及实际旧Worker零Activity拒绝通过。外置128轮使用明确128MiB私有服务，原50MiB服务104个已接受Turn后终止的证据保留，Continue-As-New/长期治理不据此完成。完整H3/M1/R01–R26、真实模型质量、独立采用和对等比较继续开放。见[使用指南](model-history.md)与[本批验收](../architecture/reviews/2026-10-13-session-model-history.md)。

Dev88 完整已采纳模型历史子集已验收：最终源码6021 passed／463配置跳过（897.57s），独立核心安装368 passed／8可选SDK跳过，实际Temporal源码和安装各35项通过。新增可替换ModelHistoryPolicy/CompleteModelHistory、Local local6/Temporal joint7显式门槛、原final/签名保存、验证retry单次反馈和完整交互保护。原参数与实际默认值分离；预算不足明确失败，Artifact投影需显式许可，原参考opaque在投影前拒绝。五项Important及真实Worker未获许可读取窗口经RED统一修复；301产品模块字节一致、旧87原Run/默认兼容和三个真实Local进程恢复通过，自有服务已关闭并等待。跨Session Turn原生transcript、DeepSeek thinking/Responses reasoning、真实质量、完整H3/M1/R01–R26及外部采用继续开放。见 [使用指南](model-history.md)与[本批验收](../architecture/reviews/2026-10-13-complete-model-history.md)。

Dev87 模型续接与 Gemini 原生函数子集已验收：最终源码5882 passed／455配置跳过（818.09s），独立核心安装295；实际Temporal源码8新恢复＋17既有场景、安装25均通过，300产品模块一致；旧86默认与同一Run双向回执／完整快照兼容通过。Local原接收／采纳与Temporal joint6两阶段保持各自唯一执行权威，签名原参数与真实默认参数分离；SDK／Profile／中间件和RAG／Plan／Team显式接通。一次独立review的2Important及重新评级的名称范围问题经RED统一修复，自有服务已正常关闭并等待退出。真实Gemini质量、其他推理续接、完整H3／M1／R01–R26及外部采用保持开放。见[模型续接](model-continuation.md)与[本批验收](../architecture/reviews/2026-10-13-model-continuation.md)。

Dev86 端到端任务评测子集已验收：源码5681 passed／447配置跳过（830.34s）、独立核心安装161；源码三次重复RAG24/24、Plan15/15、Team15/15及安装CLI／SDK例子、旧85默认／原Plan回执兼容与298模块一致通过。复用原执行权威，新增最终模型请求可见引用、实际成员／工具回执、独立Embedding计量和观察式恢复；2项Important／1项Minor经有效RED统一修复。离线／MockTransport不构成真实模型质量；完整H3／M1／R01–R26及外部采用保持开放。见[任务评测指南](task-evaluation.md)与[本批验收](../architecture/reviews/2026-10-13-task-evaluation-chains.md)。

dev85 已验收：源码5520 passed／447配置跳过、核心安装171、旧84默认／Plan回执兼容和292模块一致通过。本批补齐版本 2 推荐 Plan 证据链与组件替换、重复评测摘要和评测边界修复；整批验收记录见[本批记录](../architecture/reviews/2026-10-12-default-chains-evaluation.md)。长期 R01–R26 目标及 H1–H5 门槛保持；旧版默认声明不迁移。下述 dev84 数字仅属于已验收历史基线。

最终源码5431 passed／447配置跳过（678.60s），核心104／SDK242安装、真实源码51／安装51（均零跳过）、旧83双向兼容／22原模板／旧Worker零Activity拒绝及291模块一致通过。九类Important经一轮34项有效失败复现统一修复；本任务Temporal PID12900／session19994实际退出0并已等待，用户Docker平台保留。完整R01–R26、远端／binary／GC／cache／治理与真实质量继续开放。

独立artifacts默认／替换／配置及恢复子集已验收，但R01/R18/H1/H3完整范围仍开放；原写者真实end证明不可由内容核验或PID wait替代。dev83 M1/M2继续延期。见[本批验收](../architecture/reviews/2026-10-12-artifact-bindings.md)。

## 1. 结论与判定方式

RALF 已有可运行的通用 SDK 预览：模型／工具循环、顺序与图编排、动态 DAG、
受管理多 Agent、远程数据适配及有限 Temporal 分布式执行。dev99四条参考业务链路与dev113第二阶段所选环境／执行组合已经验收。
历史第三阶段收尾曾只剩P3-2/S2与P3-A整体：当时S2原360秒门槛与后续矩阵未通过，用户于2026-10-19[记录后置](../architecture/reviews/2026-10-19-s2-fingerprint-validation-deferred.md)后，10-20明确恢复两项验证，当前见[恢复验证记录](../architecture/reviews/2026-10-20-s2-fingerprint-resume.md)；独立候选回归／安装／约定兼容当时已有限收口；后续dev19已补齐所选S2并以8e09ec7冻结，参见本页当前摘要。
原期限、所选最小服务控制／身份审计／安全保留及备份恢复已有各自有限验收，不能笼统再列为未实现；
完整企业治理、每Agent／Session及智能数据的高级可选组合继续按长期清单登记，不覆盖本阶段边界。
H1a–H1f、Local stateless H2a、同库原生／顺序 H2b1／复合会话 H2b2 和 Temporal 原生／顺序入口 H2c1／已注册高级编排入口 H2c2 已交付；完整 H1/H2 尚未完成，H3–H5 有可复用基础但未达到各自交付门槛。
完整 M1、AgentScope 目标业务链路对齐及企业正式可用均不能标为完成。

H1c 的[验收记录](../architecture/reviews/2026-10-08-session-capability-bindings.md)：
修复后 1998 passed／43 配置依赖跳过，安装包绑定契约 155 passed，
实际 Redis 1 passed／PostgreSQL 1 skipped。共享远程 Session 存储不提供跨独立执行权威租约。

H1d 的[验收记录](../architecture/reviews/2026-10-08-scoped-data-bindings.md)：
2055 passed／44 配置依赖跳过，安装包211 passed；Facts／Knowledge 宿主允许范围已交付。
[固定 DeepSeek 试验](live-model-quality-dev28.md)业务10/16、范围提取4/4。
六个修复任务未写入却回答 resolved。dev29 增加显式纯 CompletionVerifier、回执对应规则及耐久有界反馈；动态计划 PlanVerifier、受管理模型验证与完整质量门槛仍待验收。

dev29 H1e 增加[可替换完成验证](completion-verification.md)，[验收与审查记录](../architecture/reviews/2026-10-08-completion-verification.md)：最终2113 passed／44配置依赖跳过，实际安装包250 passed，dev28十类原审批兼容恢复。[固定 DeepSeek 试验](live-model-quality-dev29.md)八个业务任务单次全部通过，三个修复各发生一次审批写入。完整 AgentScope 对齐、重复质量基线和企业验收仍未完成。

dev30 H1f 增加[每 Agent 执行限制](agent-limits.md)：静态决策／上下文／工具动作 caps、不可移除的宿主约束、固定发布与有界批次采纳；并行投影、模型 Planner 和嵌套子 Run 保持父级已接受的成员上限。[验收记录](../architecture/reviews/2026-10-08-agent-limits.md)：2183 passed／44配置依赖跳过，实际安装包320 passed，dev29十三类原审批兼容恢复。分布式容量、真实费用和长期治理仍待交付。

dev31 H2a 增加 [Local Agent API](agent-api.md)：固定声明、独立执行托管、纯观察等待、嵌套原根控制与可重试 owned/borrowed 关闭。十类实际旧 wheel 审批兼容恢复已验证；完整 H2b 会话／Turn、Temporal Facade 和 H3 自动阶段继续待交付，见[实施审查](../architecture/reviews/2026-10-09-local-agent-facade.md)。

dev32 H2b1 增加[同库原生／顺序 Sessions](session-api.md)：持久身份、Turn 顺序与占用、原绑定固定、稳定 busy/mismatch 回执和 idle CAS rebind。最终2280 passed／44配置依赖跳过、实际安装包159 passed；九类 schema1 审批双向旧新 wheel 恢复及 schema2 旧代码拒绝／新代码单次效果恢复通过，见[验收与取舍](../architecture/reviews/2026-10-09-local-session-turns.md)。远程／复合会话和完整 H2b 仍未完成。

dev33 H2c1 增加[Temporal 原生／顺序 Agent 入口](temporal-agent-api.md)：共同 DTO／异步重连、RPC 固定组件派发、真实时间的已有快照超时和 detach 关闭。实际持久 Service／Worker 的三项审批／重连／观察取消／History 重放探针通过；该 dev33 边界在 dev34 扩展，Temporal 绑定／共享会话和完整 H2 继续待交付。

dev34 H2c2 接通已注册 Graph／Team／Dynamic／嵌套 Agent 入口；通过原父子命令／发布身份验证读取实际子 Run 控制，有界固定派发观察保留客户端取消和 detach。Temporal 绑定、远程／复合会话与完整 H2 继续待交付。

dev35 H2b2 接通同库 Graph／并行／Team／动态 Plan/DAG／嵌套 Session Turns：固定成员绑定、原子最终保存、真实子处理器／未知效果／缺失结果占用、idle CAS 跨种类 rebind。成功接受启用 schema3，dev34 在派发前拒绝；详见[验收与取舍](../architecture/reviews/2026-10-09-local-composite-session-turns.md)。远程共享会话、复合根 namespace、Temporal 绑定和完整 H2 待交付。

dev36 H2b3 增加宿主授权的同库复合根 namespace、独立根资源、原绑定派发校验和 schema4 兼容门槛。Profile 专用声明、远程共享会话、Temporal 绑定及完整 H2 尚待交付。见[验收记录](../architecture/reviews/2026-10-09-composite-conversation-namespaces.md)。

dev37 补齐授权根会话的 JSON/TOML Profile 声明及 sync/async Runtime 装配，提供可安装 sessions starter 与原 Profile/Turn 重连；远程会话及 Temporal 绑定仍待交付。

本清单对照[总架构](../architecture/design.md)、[通用能力清单](../architecture/viewpoints/framework-capabilities.md)、
[AgentHarness H1–H5](../architecture/viewpoints/harness-runtime.md)、
[建设顺序](agentscope-alignment.md)和[当前实现](implementation-status.md)，并核对 SDK 源码。
它汇总剩余工作，不新增执行架构，也不替代各项能力的版本化规格。

**子集已交付**表示有运行实现但目标范围未覆盖；**未交付**表示目标公共能力／
默认链路尚不存在；**验收未完成**表示有实现或试验，仍缺最终配置、故障、升级、
质量或独立采用证据。同一层可以同时具有这三种状态。
不按端口、模块、适配器或测试数量换算完成百分比。

以下能力已经实现，不能再次列为从零建设项：Redis／PG Session/Facts、
PG Knowledge/Inbox/Outbox、Qdrant、HTTP Embedding、Hybrid/RRF／基础重排、
文本摄取、动态 DAG／嵌套／团队、Redis Streams、A2A 轮询、Temporal 声明子集、
显式记忆提炼／受管理模型摘要／Temporal 纯自定义上下文、持久 Run 事件订阅。
已有实现只覆盖各自声明的范围。

## 2. 分层剩余清单

2026-10-16 状态校准：已交付范围依据[第一阶段冻结记录](../architecture/reviews/2026-10-13-phase1-business-chains.md)、[第二阶段矩阵](phase2-support-matrix.md)与[第三阶段矩阵](phase3-support-matrix.md)归并。历史 dev 段落中的“下一步／未交付”只描述当时状态；当前待办以本表及上述矩阵为准。所选子集验收不等于整项完成，基础使用验证见[基础能力清单](basic-capabilities.md)。

### 组合、入口、模型与编排

开发分支的 R08／R10 增量覆盖 Local 和 Temporal 静态图、动态 DAG 的成功数门槛。动态提案验收检查只读备选，CAS 与恢复保留获选分支和已派发输入。模型提出门槛默认需要显式启用。R09 逐记录数据流、真实模型规划质量和公开制品资格继续按各自验收范围记录。[动态 DAG 成功数门槛](dynamic-dag.md#动态-dag-的成功数门槛)

| ID／层 | 当前已交付基础 | 尚未完成的具体能力 | 阶段／状态 |
| --- | --- | --- | --- |
| R01 每 Agent 绑定 | dev83 Local／Temporal原生、顺序、Graph、Team、Dynamic及嵌套支持十三类版本化角色provider/context/knowledge/tool_set/stage_policy/facts/limits/verifier/decision_policy/session/workspace/skills/sandbox；固定成员路径、父子发布和Profile；Session树与Facts／Knowledge宿主namespace；Workspace／Skills／Sandbox选择只收紧原授权。dev84实现第十四类artifacts及纯Context派生、ref/disabled/inherit、host namespace选择，六组合SQLite/file已有子集证据；dev104可选runner schema3、根级Local Agent／顺序显式选择与原工具资源借用；dev105扩展图／Team／Dynamic／嵌套和原节点投影；dev106–113所选Temporal Agent／顺序／静态Agent图／Team／Dynamic及递归成员的Runner精确ref/disabled绑定与声明装配已验收；当前共十六类可选角色：十四类基础角色加显式model_history／runner，历史批次数量不改写 | 其余Artifact角色selector和组合契约；其余资源身份／selector／作用域视图与完整配置；Workspace append/delete/mkdir／subroot／权限／远端租约；其他受管理阶段、未选择的Runner组合及完整隔离治理 | H1：已有子集交付；dev84 Artifact子集已验收 |
| R02 Agent／Session 入口 | H2a Local stateless Agent/Runtime/AgentRun、RunRef/WaitResult；独立任务托管、纯观察等待、原根流程控制路由、owned/borrowed 关闭与 CloseIncomplete 重试、显式重连；保留旧 RunHandle DTO；H2b1 同库原生／顺序及 H2b2 图／团队／动态／嵌套及 H2b3 授权根 namespace、H2b4a 远程原生／顺序及 H2b4b 复合根保存意图／准确回执／终态只查询恢复、异步 Profile 配置，SessionKey／路由／Turn／busy／CAS rebind；H2c1 Temporal 原生／顺序共同入口、异步重连、固定 RPC 组件与客户端 detach；H2c2 已注册 Graph／Team／Dynamic／嵌套入口与实际子 Run 控制；H2c3 Temporal History Session／原 Namespace UUID／耐久 Turn／busy／启动意图／空闲 CAS，普通与 managed Conversation 及原后代静默证据；dev66 原生／顺序外置Root保存及 dev67 图／Team／Plan／DAG／嵌套根保存、稳定成员地址、原根／私有数据只读取一次、数据集身份与跨Turn召回；dev93原owner问题／答案、同Run/Turn续接、纯观察等待与SDK/Profile/CLI/A2A；dev114 Temporal策略配置、dev115 Local持久Run／审批期限；S1普通Session部署准入子集已验收；[scoped 原生与复合 Session Turn 绝对期限](temporal-sessions.md#为-turn-设置绝对业务期限) | 跨权威会话租约、Temporal推荐配置／其余绑定组合、移交与耐久FIFO；dev19已验收所选Coding Session／部署准入，原360秒失败保留；新Alpha平台资格另验 | H2a／H2b1／H2b2／H2b3／H2b4a／H2b4b／H2c1／H2c2／H2c3：子集已交付；完整 H2 未交付 |
| R03 Harness 与公共规则 | 纯 Harness/NativeHarness、ToolExecutor、共享决策／证据规则、dev88纯历史策略／dev89跨Turn原生历史、Workflow Compiler/Interpreter、固定声明的 AgentHarness 组合入口；Local 原生／顺序及高级实际 Agent、Temporal 的规则／模型选择记忆、历史摘要和数据上下文，独立来源／提案／意图／回执与 Run 额度 | 其余广义 Harness 受管理阶段及默认组合；逐步提取 RuntimeKernel 纯规则；Prepare/Verify/Memory 等阶段的身份、证据、取消和恢复协议。保持 Local/Temporal 各自唯一执行权威 | H1–H3：部分抽象已实现 |
| R04 配置与装配 | Local 版本 Profile/Catalog、JSON/TOML、工厂、sync/async 装配与历史路由；2026-11-03本地源码新增stream_updates/bounded策略声明；对齐源码提供[异步 streamed Provider 声明](agent-stream-updates.md#在-profile-中启用模型增量)；2026-11-04本地源码新增可选workflow_executors组件、identity默认工厂及原同步／异步工厂替换和owned／borrowed资源生命周期，见[节点指南](managed-async-nodes.md)；dev69 显式 Temporal Profile／十类绑定工厂、实际 Worker 排空与离线起步模块；dev70 多版本 Host、原队列 Run/Session 路由、共享资源全局排空与声明 PostgreSQL EffectJournal；dev71 普通启动参数纯预检与纠正重试；dev85版本2完整资源声明替换与互斥召回默认切换；dev106–113所选Temporal环境／Runner SDK/JSON/TOML声明及成员绑定、dev114执行策略工厂配置 | 复杂 SDK 对象语义的构造校验；配置迁移、未选择的环境角色／selector／组合及Temporal推荐组合配置；Temporal通用异步节点装配已在2026-11-05源码实现，源码／准确wheel各13项真实Service与各690项同组回归已通过，原整轮1项夹具失败已由源码／准确安装各8项定向闭环，未重跑整轮，见[验收](../architecture/reviews/2026-11-05-temporal-managed-nodes.md)；CLI/ProfiledEngine 异步工厂路由；插件显式安装／激活／兼容检查；配置／组件迁移、旧代码归档、部署版本管理；配置来源／监听按需分期 | H1／H5：子集已交付，完整R04开放 |
| R05 模型适配 | Chat Completions、DeepSeek 非思考／dev90显式思考原生续接、Anthropic 文本／工具、Gemini 文本／显式原生函数、stateless Responses/JSON/完整 SSE；dev91显式 Responses reasoning/phase 原生续接与配置／恢复子集；dev87原History两阶段，dev88完整已采纳历史，dev89跨Session原生Turn，dev90原推理与工具参数、配置和恢复子集；[显式跨厂商有序故障切换](model-adapters.md#按固定顺序切换模型)、[请求能力路由与可替换 SDK 策略](model-adapters.md#按请求能力选择模型)、[已确认拒绝的有界模型重试](model-adapters.md#对同一模型做有界重试) | 其余 Responses 范围及线上型号／任务兼容、DeepSeek思考线上兼容／质量及其余受限字段；能力／用量／错误／超时／重试一致性；按请求语义或负载选择、更广的故障与恢复契约；国内外及本地模型真实兼容矩阵。兼容 URL 不证明每个模型支持同一能力 | A1／H5：协议子集已交付，线上验收未完成 |
| R06 多模态／实时 | 开发 SDK 的原生 Agent 支持有界 PNG／JPEG／WebP 输入。Local 与 Temporal 可在审批后恢复送入同一图片，六个适配器显式启用，见[图片输入](vision-inputs.md)。Local 和 Temporal（普通及部署准入）的 Agent 与编排 [Session 可提交图片 Turn](vision-inputs.md#在-session-提交图片)，可[按 scoped Artifact 引用跨轮复用](vision-inputs.md#用-artifact-在后续-turn-复用图片)。Agent 与根编排可[通过 HTTP 提交内嵌图片](vision-inputs.md#通过-http-提交带图任务)，根[顺序 Workflow 可让首步读图](vision-inputs.md#用顺序-workflow-检查图片并生成报告)，根[静态图可指定读图节点](vision-inputs.md#在图-workflow-中指定读图节点)，根[Team 可指定读图成员](vision-inputs.md#在-team-中指定读图成员)，根[动态 Workflow 可为计划成员固定图片权限](vision-inputs.md#在动态-workflow-中指定读图成员) | 媒体对象存储与生命周期治理、自动跨 Turn 图像历史、图像输出、音视频、真实型号验收；Realtime／TTS／高级压缩后置 | 图片输入子集已有实现和本地证据，完整 R06 未验收 |
| R07 Agent 能力包 | 原生循环、可定制 AgentSpec、规划／团队／RAG starter、dev47 显式 semantic-knowledge／memory-recall／Plan／Team 默认组合；dev85显式版本2规则DAG结果串接；dev86安装后RAG与Plan／Team完整有限任务执行器；dev99四条固定参考链路的安装、替换、恢复和真实模型重复任务已验收 | 更完整 Search／业务 Plan／Team 与 Coding 能力包；默认 verifier／上下文／工具、替换示例、诊断及业务验收。Coding 依赖环境／Runner | H3／H4：有限参考默认组合已验收；完整能力包未交付 |
| R08 静态 Workflow | 顺序、串行／有界并行 Graph、条件／映射、Agent/Transform/Tool 节点及嵌套；2026-11-04本地源码新增GraphNode.executor与版本化NodeExecutor注册，Local纯lower到原v2／v3 Tool计划，沿原Action审批／预算／回执／恢复支持串并行及嵌套图，见[本批记录](../architecture/reviews/2026-11-04-managed-async-nodes.md)；开发源码已支持静态图的字段 reducer、祖先状态视图、Schema 与原节点记录恢复，见[共享状态](static-workflows.md#共享状态与字段合并)；静态并行图支持[首次成功与成功数门槛](parallel-workflows.md#首次成功与成功数门槛)，固定下游选择，保留已派发分支的收尾责任；[静态图失败备用路径](parallel-workflows.md#按已确认失败走备用节点)使用已确认的只读失败、原审批和回执。[静态图写入补偿](parallel-workflows.md#对已确认的写入执行补偿)绑定原写入证据与独立补偿审批；[Temporal 公共部署准入](temporal-managed-nodes.md#在部署准入下运行节点)可显式启用无会话 executor 图及 Team／动态 Workflow 嵌套；[普通和部署准入 History Session](temporal-managed-nodes.md#在-history-session-中运行节点)可显式采用同样的节点组合；[外置 Session 树](temporal-managed-nodes.md#在外置-session-树中运行节点)已验收 SQLite 混合图及普通 Team 嵌套；[混合图跨轮原生历史](temporal-managed-nodes.md#在混合图中续接原生模型历史)覆盖普通和部署准入的 History／SQLite 会话；[父级完成验证](parent-completion.md#校验自定义节点回执)可核验 Team／动态 Workflow 内成员图的 executor 回执 | Temporal无会话通用executor图及嵌套已通过源码／准确wheel各13项真实Service故障恢复及各690项同组回归，原整轮1项夹具失败已由源码／准确安装各8项定向闭环，未重跑整轮；外置 Session 其他存储组合／跨 Turn 原生历史的其他组合／Coding 等节点组合；其余 HumanInput／Planner／Verifier 节点与 Retrieve 外部组合验收；受限循环；可注册 reducer／阈值合并的主动停止策略与动态 DAG 支持。继续复用审批、预算与恢复，不新增执行权威 | G1/G2／H5：子集已交付，完整R08开放 |
| R09 流式 Workflow | 开发源码的 Local／Temporal 游标记录流支持有界 Source／Operator／Sink、页内逐记录执行、页间背压、原动作恢复、同一根 Run 内有界跨窗口续接、固定分区并发调度、持久 Inbox 支持的跨根 Run 续接及宿主后台调度。固定 Redis Stream 来源和 PostgreSQL 可核验写入已有实现；消费者组另可对单条业务消息使用有界接收、原 Run 恢复、成功后确认，并可显式转移或经专用消费者重放已结算的失败投递。见[游标记录流](record-streams.md)和[Workflow 消费](remote-handoff.md#消费消息并等待业务成功) | 长运行推送通道、动态分区发现与再均衡、失败投递的业务补偿和完整运维、调度注册与服务端运维、历史保留及其他外部组件组合验收 | G5：有界续接、固定分区、拉取和消费子集已实现，完整 R09 继续开放 |
| R10 动态规划／验证 | Rule/Model Planner、Plan/Revision、动态 DAG/CAS 修订、受限 execute/verify/replan；Local Agent纯CompletionVerifier；dev92父级原回执gate／库存默认、可替换受管理模型stage、真实Plan反馈／Team拒绝及Local／Temporal恢复；dev93显式needs_input／ModelPlanner input_requests、固定回复Schema、自身澄清和原修订续接；dev99固定三次Plan参考任务15/15；开发源码已有宿主声明的[动态 DAG 共享状态](dynamic-dag.md#动态-dag-的共享状态)、固定写入顺序的 CAS 与按轮重建；[动态 DAG 的失败分支](dynamic-dag.md#动态-dag-的失败分支)支持模型提案显式启用与失败资格保护。[动态 DAG 协调写入补偿](dynamic-dag.md#动态-dag-的写入补偿)绑定原回执、修订和补偿审批；[只读异步执行器验证阶段](parent-completion.md#用只读执行器复核父级结果)由 Local／Temporal 原验证子 Run 管理；[普通 Temporal 的 Worker 失联恢复](../architecture/reviews/2026-12-02-executor-verifier-worker-loss.md)已验证原回执采纳及单次 DAG 修订；[无 Session 的公共部署准入](../architecture/reviews/2026-12-02-deployment-verifier-worker-loss.md)已验证 Worker 失联后的额度保留与回收；[公共验证检查](parent-completion.md#查看验证阶段和裁决)覆盖 SDK、CLI 和可选 HTTP | 更多领域 oracle、带 Session 的部署准入 Worker 失联与其他外置 Session 组合与非 literal 来源证明；复杂重规划、依赖、参数、拒绝与停止的真实模型实测。Schema合法不等于业务正确 | H2／H3／A4：子集已验收，有限参考质量已验收；完整规划质量未验收 |
| R11 多 Agent | Sequential/Router/Supervisor、子Run、隔离Session、递归预算／取消和恢复；[主 Agent 原生函数专家调用](orchestration.md#让主-agent-调用专家)；dev83 Local／Temporal六类实际Agent的十三角色成员绑定和节点回执完成验证；dev84新增独立artifacts成员存储／namespace；dev99固定三次Team参考任务15/15；当前开发源码支持显式路由、接收方输入 Schema、新根 Run 和 Temporal Session 新建／重绑的 Schema 引用预检、有限回访及逐次子 Run 审批与恢复的[成员交接](orchestration.md#由成员发起的交接)；开发源码已有按成员字段授权、稳定批次顺序和原回执恢复的[团队共享状态](orchestration.md#团队共享状态)；有限回访可按单次调用校验原回执，支持独立模型复核，见[回访完成验证](parent-completion.md#验证回访的原始回执)；Local／Temporal 支持[轮转审阅](orchestration.md#按顺序轮转审阅)、有界逐次结果窗口和指定成员提前结束，以及[受管理模型选人](orchestration.md#用模型选择下一位成员) | 其他角色／领域候选策略／受管理阶段；可注册 reducer；按需Debate/Critic；跨权威关联、停止和未知远端效果；全局容量及团队质量验收。普通消息不能作为成功回执 | H1／H4／H5：基础团队已交付，完整范围未完成 |

### 工具、上下文、记忆与知识

| ID／层 | 当前已交付基础 | 尚未完成的具体能力 | 阶段／状态 |
| --- | --- | --- | --- |
| R12 工具接入／工具包 | typed Python/Schema/默认参数、[SDK／Profile 工具组合](managed-tools.md#在一个-profile-组合多个工具来源)、[按请求筛选工具](managed-tools.md#按请求减少发送给模型的工具)、async ToolSource、MCP stdio／HTTP JSON／POST SSE、[同会话 GET 续接原响应](mcp-http.md#续接中断的-post-响应流)、[同实例跨调用会话复用](mcp-http.md#在发现和多次调用之间复用会话)、[服务间 OAuth](mcp-http.md#服务间-oauth-鉴权)、A2A ToolSource、固定命令 JSON CLI ToolSource/async 声明/实际进程停止；固定POST HTTP ToolSource（2026-11-03本地源码补GET／参数映射）与CLI完整示例、授权／审批／核验；dev103显式SDK Coding工具与根级未绑定Local Agent／顺序原Action委托；dev104原Runner绑定、多资源声明工厂和owned停止／关闭重试；dev109固定模型连接与有限真实认证基线；dev110直接Agent Team／Dynamic组合；dev111同物理根容量与仅控制原CID的create恢复；dev112原CREATE两层gate监督、真实处理器排空与严格未发送证明（按本批证据验收）；dev113所选Temporal顺序与Team／Dynamic递归成员Coding子集已验收 | MCP 跨进程 Session 和游标续接／交互 OAuth 与自动发现；其他外部CLI／Runner、跨宿主容量与企业凭证治理；通用凭据引用；语义工具检索与模型原生延迟加载；搜索／文件／浏览器工具包；有状态工具租约和停止证据 | H4：子集已交付 |
| R13 Workspace/Skills/Sandbox/Runner | 可信 Python、MCP 受管理进程生命周期；Runner 目标契约；Workspace Port／文件／内存默认和受管理读工具；dev77 WritePort／CAS／稳定回执／单根租约和原受管理写工具子集已验收；dev78 Skills Catalog／Memory／固定File和原读工具；dev79每Agent Skills固定ref/disabled原授权交集子集已验收；dev80标准文档解析／固定File声明子集已验收；dev82被动目录选择／原Knowledge自动Context子集已验收；dev81真实Temporal原生阻塞写取消／关闭／租约与显式结束子集、dev83本地Docker受限临时命令／成员Sandbox绑定子集；dev100–108固定Codex协议／控制、保留环境／共享PG启动证据和有限Local原Action Coding委托、opt-in原容器移除与冷停止门禁；dev104原Runner绑定、JSON／TOML多资源声明和owned关闭隔离；dev105复杂Local编排、原后代停止与节点权限／资源投影；dev106有限Temporal Agent／顺序原History准入、共享PG资源意图与回执、固定Runner绑定和owned关闭重试；dev107显式串行Agent图、原父子SDK身份、实际提交排空、未知cap与独立物理停止；dev108单层静态Agent图有界并行／共享Runner背压、完整PG对应和全部原后代关闭恢复；dev109固定模型连接／延迟凭证源／非敏感SDK/JSON/TOML、原审批恢复和有限真实POSIX Coding基线；dev110原History直接Agent Team／动态计划、物理停止与结算双门、固定修订及pending-only DAG patch；dev111同物理根容量／一原invocation等待、持久原义务、create正向原CID恢复及所有权CAS；dev112原CREATE监督、固定源／别名、原处理器结束与专用未发送证明（按本批证据验收）；dev113所选Temporal顺序及递归Team／Dynamic成员Coding、原审批／取消／owned关闭恢复子集已验收；dev19所选Coding部署Session S2已按原包18/18验收，资格不扩至新包／其他平台 | Workspace append/delete/mkdir／subroot selector／文件权限／跨主机租约；语义selector／自动正文阶段／插件激活；远端Sandbox／持久文件／Artifact传输与完整隔离治理；持久容量排队与跨宿主恢复、可能已发送create的daemon负向完成屏障、复杂真实Coding质量、多模型与多语言质量、企业凭证代理，其他外部Runner验收。普通子进程不是安全沙箱 | H4：读写子集已交付，其余目标未交付 |
| R14 上下文 | ContextBuilder/Counter/Budgeter/Summarizer、完整工具组／近期召回／摘录、实际快照；显式独立模型摘要；Temporal 纯自定义 Context；Local 原生／顺序及高级编排受管理规则／模型摘要与引用摘录／产物投影；Temporal History 受管理摘要／Knowledge 摘录／产物阶段；最新完成反馈及其后工具证据原子保留；dev54可替换TextTokenizer、字节默认／可选tiktoken及canonical输出预留 | 模型协议完整计量、实际模型词表与长上下文验收；Session／RAG 语义压缩和质量；覆盖／来源失效策略和辅助失败恢复；不同模型长上下文事实保留实测。UTF-8 token 估算不是精确用量 | H3：确定性与显式路径已交付 |
| R15 短期／长期记忆 | memory/SQLite/Redis/PG 的 sync/async、CAS/去重/TTL/分页/来源；opt-in MemoryPipeline 规则／模型字段选择；原生／顺序及高级实际 Agent 的受管理规则／模型字段选择阶段、原节点／子 Run 证据恢复与 JSON／TOML 默认工厂；Temporal History 自动规则／模型选择、准确CAS核验与根子证据恢复；dev47 有界候选词项相关排序；dev49 有界原生候选语义排序／任务查询与有序上下文组合；dev56 memory/SQLite/Redis、dev57 PostgreSQL 全库扫描、可替换 CAS Catalog、分阶段索引／激活与权威召回；dev58 Temporal有界Facts绑定／namespace／纯planner／原Context采纳；dev98原Graph／Session有界自动刷新、来源分代／准确历史效果与SQLite／Hash配置及恢复子集 | PostgreSQL/Qdrant等远端联合索引组合验收；自动增量／修复／删除传播；自由合成；语义冲突／修订／撤回／遗忘／可信度策略和多事实原子采纳；最终 Session append 大历史效率；导出／迁移／保留；真实记忆利用。追加来源观察不是自主信念修订 | H3／H5：存储和显式提炼已交付 |
| R16 摄取／知识生命周期 | text/Markdown Parser；dev51 HTML／dev52 DOCX 正文／dev53 可选文本 PDF Parser 与摄取模板；字符／段落与 dev54 可替换 token Chunker；memory/SQLite/PG 原子文档／块／词项／回执 | PDF OCR／布局与兼容语料、其他 Office、网页／业务连接器及游标／增量；语义分块及模型词表兼容；来源目录／ACL；后台索引、修复、删除传播和版本重建。knowledge_committed 不代表向量就绪 | H3／H5：基础已交付 |
| R17 检索／Embedding／向量／重排 | HTTP Embedding、Hash 基线、本地 cosine/Qdrant/[PostgreSQL pgvector](remote-data.md#在-postgresql-中使用-pgvector-混合检索)、词法／向量／Hybrid、RRF/保序/词项重排、来源回读、dev47 显式 HTTP 语义组合、dev48 HTTP 语义重排适配；dev49 替换式查询改写及默认字面 aliases；dev50 显式模型改写适配；dev99固定可选本地语义模型／资产与安装后参考RAG，固定三次真实模型任务24/24 | 本地模型更广适配；自动查询策略；pgvector 大规模召回与部署矩阵、其他向量库逐项验收；索引发布／修复／迁移；端到端召回、答案和引用质量。Hash/TokenOverlap 不证明语义质量 | H3／G4：有限参考链路质量已验收；完整检索范围未闭环 |
| R18 Artifact／缓存 | Scope 隔离的内存、SQLite、POSIX 文件与 [PostgreSQL JSON 产物](context-artifacts.md#让-worker-共用-postgresql-artifact)，提供摘要、TTL、读取限额和事务容量。Local 与 Temporal 的受管理上下文可自动卸载、预览并记录原意图和回执。支持每 Agent 资源和 namespace 绑定、关闭卸载、自定义同步或异步后端。向量检索可选[精确查询缓存](hybrid-retrieval.md#缓存重复查询的向量) | S3 对象存储、二进制传输、引用保留、孤儿清理、全局磁盘限额、其他缓存域和显式失效。语义答案缓存后置 | H3／H5：JSON 产物、每 Agent 绑定和精确查询向量缓存已实现，R18 完整范围仍开放 |

### 执行、通信、服务与验收

| ID／层 | 当前已交付基础 | 尚未完成的具体能力 | 阶段／状态 |
| --- | --- | --- | --- |
| R19 执行模式／后端一致性 | Local 单 Coordinator/SQLite；Temporal 独立 History，原生 Agent/sequence 与显式发布的 Agent-node Graph/Team/Dynamic/嵌套、RAG；scoped Facts/Knowledge 与 opt-in History Sessions／原生顺序及显式高级根／成员外置数据保存；2026-11-09新默认节点有界容量timer见页首，所选源码／安装Service及完整轮通过；开发源码的公共部署准入 v2 可选受管理异步节点，原审批、作用回执和根额度继续由原 History 结算 | 单 Coordinator 多 Process Worker；Temporal 其余环境绑定角色／selector、完整配置／数据迁移、其他受管理 Harness 阶段及直接 Tool/Transform 图节点等组合；2026-11-05无会话executor图及嵌套的源码／准确wheel有限Service与安装验证已通过，原整轮1项夹具失败已由源码／准确安装各8项定向闭环，未重跑整轮、其余组合仍开放；共同能力／故障／升级门禁；Continue-As-New、部署版本及长期容量。PG Facts/Knowledge 不等于 PG ExecutionStore/分布式调度 | H5／C1：分布式子集已交付 |
| R20 MQ／A2A | memory/SQLite/Redis Streams、Inbox/Outbox、PG 共享回执；开发源码支持原子待确认容量、业务成功后确认及 Outbox 失败投递转移与受控重放；A2A JSON-RPC0.3 文本/数据 polling、async controls；原权威的[运行树分页与续读](http-events.md#follow-a-managed-run-tree)；opt-in RALF HTTP原审批／核验／恢复控制及持久事件游标，Local与普通公有2 Temporal／PG宿主重启子集；dev93显式输入扩展展示公共根Task原问题／ownerTaskId；[A2A 1.0 JSON-RPC](http-events.md#use-the-built-in-10-client) 支持原生上下文、单问题回复、历史及列表；服务端和内置客户端的 [HTTP+JSON 核心操作](http-events.md#通过-httpjson-提供-a2a-10)支持同一 Task | 保留／压缩／失败投递运维与 failover 认证；额外 Broker 按需；A2A 1.0 已有显式范围的 Webhook 推送，跨宿主托管、文件输出、gRPC、跨服务长流程及真实停止约定待交付。跨系统业务去重仍依赖下游支持 | H4／H5：子集已交付 |
| R21 控制／审批／预算／容量 | 幂等命令与 DAG patch、local policy、固定动作、[拒绝后的模型反馈](managed-tools.md#审批拒绝后的模型反馈)、unknown holds／父子额度；每 Agent 固定决策／上下文／工具Action caps；Temporal timer/审批期限、dev114 Profile/SDK/JSON/TOML 与可替换执行策略工厂；dev93幂等send_input、无预算重置的原输入续接；[A2A 根 Task 的待操作目标与等待](http-run-controls.md#discover-human-controls-across-a-run-tree)；dev115 Local持久Run／审批期限；[scoped Temporal Run 和 Session Turn 的绝对期限](temporal-agent-api.md#set-an-absolute-business-deadline)；dev116 Local全DB／每Scope持久根准入；dev119普通Temporal公共v2准入与安全退休、dev120所选Coding公共v3准入与物理关闭；所选普通Run／图父子、scoped人工证明、原end、公有begin／seal、原Registry根退休及公有原Action强人工证明及原单Coding Run必要取消／恢复容量子集，精确范围见[当前审查](../architecture/reviews/2026-10-16-phase3-control-evidence-audit.md) | 鉴权续接；not-executed/in-progress 核验证据；业务资源别名规范化；真实费用／共享账户；其余独立并发／工作区额度／背压，真实调用未退出仍占容量；其余未选部署Session及Temporal＋PG组合验收；dev19所选S2已闭环 | H2／H5：基础已交付 |
| R22 事件／展示／观察 | 耐久 Run 事件／游标／分页、pull 订阅、SSE 编码、只读 CLI、opt-in middleware；Local／Temporal [失败链与审批拒绝诊断](agent-api.md#inspect-a-failed-run-after-reconnecting)及[父级验证修订检查](parent-completion.md#查看验证阶段和裁决)；受管理HTTP有限分页／断连续接；[HTTP SSE 原游标续读](http-events.md#follow-a-run-with-server-sent-events)；[远端 SDK 同类型增量](http-events.md#consume-from-the-python-sdk)；[运行树逐 Run 续读](http-events.md#follow-a-managed-run-tree)；[人工停点与游标续读](agent-stream-updates.md#在需要人工处理时暂停观察)；P3-4 best-effort脱敏审计；高层订阅、2026-11-03本地源码增量策略JSON／TOML声明、opt-in类型化模型文本／显式异步工具JSON、原响应／回执结束事实及观察取消／重连；原生Agent真实Temporal正常／限额／审批期间Worker重启及History重放；本机服务已验证 Chat Completions 与 OpenAI Responses 的[工具参数增量](agent-stream-updates.md#观察模型工具参数)和原游标重连；2026-11-09只读关闭诊断见[指南](close-diagnostics.md)，本轮所选源码／安装Service及完整轮通过；当前对齐工作区支持[模型／工具／核验 OpenTelemetry span](middleware-and-events.md#trace-live-invocations-with-opentelemetry)；可选 [Local 持久 Run trace、Temporal Client／Worker 与子 Workflow 传播](middleware-and-events.md#follow-traces-across-approval-and-recovery)；[实际调用、模型 token 和 SDK 等待指标](middleware-and-events.md#export-runtime-metrics)；[按显式 Run 样本统计端到端耗时、状态和 Scope 根准入容量](middleware-and-events.md#sample-run-timing-and-admission-capacity) | 高级组合增量、在途Activity故障、响应／回执独立窗口及真实写／Journal的Service验收；reasoning／其他协议工具参数／多模态展示、长期服务部署与流并发治理、WebSocket；按生命周期阶段拆分耗时、部署全量容量与运行指标、通用跨Run关联与强制耐久合规审计。展示不得丢失业务证据 | H2／H5／B2：观察与增量子集，原生Agent实际后端追加；完整项开放 |
| R23 Service／交互／作业 | packaged 本地 HTTP/A2A service、owned shutdown、remote CLI、二十八种已验收 wheel starter（含user-input、adapter-contracts、session-contracts、facts-contracts、model-contracts、memory-index） | 统一 Agent Service/sessions/资源库、默认托管／共享池、TUI/Web 基础控制台；渠道／定时／后台／唤醒／索引；完整审批／核验／恢复管理平台（原SDK／HTTP控制入口已有）。现有模板不是完整应用平台 | H5／B1/B2：有限服务已交付 |
| R24 企业身份／运维 | 宿主认证映射Scope、原资源授权交集、本地授权、版本固定和部分容量保护；P3-4所选双身份越权拒绝／脱敏审计、SQLite工作消息压缩和原封存树下PG冗余效果副本清理，原效果／幂等／停止证明保留；P3-5所选原数据恢复与匹配版本回退子集 | OIDC/企业 actor、通用ACL管理、凭据代理、工作区配额；其余数据保留／迁移／备份／恢复、升级回滚、健康／HA/故障演练、自部署文档和控制面。可信宿主适配不等于完整认证体系 | H5／C2：P3-4最小范围已验收，完整企业目标未交付 |
| R25 扩展验收／首用 | SDK/API/教程/恢复/发布/贡献文档、wheel starter 和旧新兼容；dev94知识角色v1固定黑盒Suite、独立可编辑外部Source、配置／生命周期／原真实进程恢复子集；dev95 Session core／receipts、独立替换与原保存恢复子集已验收；dev96 Facts core／managed、独立替换及原提炼／受管理恢复子集已验收；dev97 ModelProvider core／tools 和原 Agent／RAG／Plan／Team 配置与恢复子集已验收；dev98原生Facts索引维护默认配置／实际恢复子集已验收；dev99四条参考链路的安装后首用／替换／恢复子集已验收；2026-11-09新增NodeExecutor v1 core读取型检查、CLI与独立参考，所选源码／安装验证通过（完整源码回归通过）；当前基础配置与恢复检查见[基础能力](basic-capabilities.md) | 远程／Temporal Facts 索引及完整生命周期／严格非法输入与其余完整组合；其余模型协议组合与工具等其余角色Suite；Session 严格非法输入和其余完整替换／恢复组合；独立开发者换模型/库/工具/节点；性能／升级矩阵、稳定 API 弃用策略。GitHub a2公开发行／安装已验收；PyPI及外部独立采用未验收。后续维护修复未写入原包 | 横向验收：知识／Session／Facts／模型角色及Node读取型core子集，完整源码回归通过，完整R25未完成 |
| R26 真实质量／M1／比较 | 冻结 20 案例规划、八案例业务执行器；dev21 真实小试验；独立 response/receipt 窗口和 Worker 故障证据；dev85重复任务摘要与评测边界修复；dev86八类RAG来源oracle及五类库存Plan／Team回执、实际可见引用评分与私有报告；dev99四条有限参考链冻结：单Agent复用同配置dev98的24/24，语义RAG 24/24，最终JSON mode关闭的Plan／Team各15/15；原dev98 Plan／Team各3/15、dev99 JSON mode开启各14/15失败历史保留；已有[RELF／LangGraph 本地审批及写效果恢复对照](recovery-comparison.md)，含无去重及查询接口的待核验与人工确认。[写入补偿对照](recovery-comparison.md#本地写入补偿与跨进程核验)覆盖真实进程退出后的审批、核验与账本校验（30/30）；[RELF／AutoGen 多 Agent 本地对照](team-comparison.md)验证离线轮转、模型选人、澄清及正常退出后的跨进程续接（18/18）；[RELF／OpenAI Agents SDK 类型化交接对照](handoff-comparison.md)验证接收范围、非法路由和跨进程审批（30/30）；[主 Agent 调用专家对照](agent-tool-comparison.md)覆盖原增量、类型化专家输入和跨进程原审批（24/24 配对、3/3 独立探针） | 其他任务／配置的重复业务／规划／记忆／RAG引用质量；M1 20 类原型完整 fixture/评分器；成组窗口／Temporal 契约报告；独立首次采用；同真实模型／工具／服务的 AgentScope、LangGraph、AutoGen 和 OpenAI Agents SDK 任务质量对照 | A4／M1／D：有限参考质量已验收，完整验收未完成 |

每层的完成条件都是：公共契约、最小默认、另一实现替换、配置／注入、身份／错误／
生命周期、安装包场景和必要的真实证据。缺少必需能力应在准入前拒绝。
维护经过验收的组合矩阵，无需先实现所有数据库与全部角色的笛卡尔积。

### SDK CI 待办（2026-12-06）

以下条目来自 `fddaef6` 的 [SDK CI](https://github.com/RalfNick/relf-agent/actions/runs/47609621761)，状态核对于北京时间 14:56。

- [ ] Local Session 检查点分支。Python 3.11 的
  `test_graph_turn_checkpoint_creates_independent_session_and_recovers_approval[None]`
  返回 `SessionBusy`。核对原 Turn 的完成确认与后续会话操作之间的时序。
  [作业](https://github.com/RalfNick/relf-agent/actions/runs/47609621761/job/145956067416)
- [ ] Temporal 上下文恢复。`history-context` 分片的
  `test_actual_history_restores_summary_before_adoption_after_worker_kill[sqlite-parallel]`
  在 Worker 重启后仍观测到 `running`。复查摘要恢复、采纳与状态观察。
  [作业](https://github.com/RalfNick/relf-agent/actions/runs/47609621761/job/145956067459)
- [ ] Python 3.12 全量回归。`python -m pytest -q` 已运行超过两小时，
  状态仍为进行中，等待最终结果与日志。
  [作业](https://github.com/RalfNick/relf-agent/actions/runs/47609621761/job/145956067189)

## 3. 沿既有架构继续的顺序

~~~mermaid
flowchart LR
    H1a[H1a 已交付] --> H1b[Local H1b 已交付]
    H1b --> H1c[Local Session H1c 已交付]
    H1c --> H1d[Local 数据范围 H1d 已交付]
    H1d --> H1e[Local 纯完成验证 H1e 及执行限制 H1f 已交付]
    H1e --> H1f[Local 执行限制 H1f 已交付]
    H1f --> H2a[H2a Local stateless 入口已交付]
    H1f --> H1[H1 剩余绑定与资源身份]
    H2a --> H2b1[H2b1 同库会话已交付]
    H2b1 --> H2c1[H2c1 Temporal 原生入口已交付]
    H2c1 --> H2c2[H2c2 已注册高级 Temporal 入口]
    H2c2 --> H2b2[H2b2 同库复合会话已交付]
    H2b2 --> H2b3[H2b3 授权根 namespace 已交付]
    H2b3 --> H2[H2 剩余会话与绑定]
    H1 --> H2
    H2 --> H3[H3 推荐智能数据链路]
    H3 --> H4[H4 环境与协作]
    H4 --> H5[H5 后端与服务治理]
    Q[真实质量与共同案例] -.贯穿.-> H1
    Q -.贯穿.-> H3
    Q -.贯穿.-> H5
~~~

1. **H1/H2 闭环组合与入口。** R01–R04，以及 R10/R21/R22 的续接与等待。
   H2a 已有 Local stateless 入口与独立托管，H2b1 已有同库原生／顺序 Session／Turn 占用及稳定绑定，H2c1 已有 Temporal 原生／顺序共同入口，H2c2 已接通已注册高级编排、H2b2 已接通同库复合会话；继续完成跨权威会话与 Temporal 其余绑定角色。
   旧审批、原发布恢复及 caller/HTTP 断连共同验收；H2b 首期忙碌拒绝，耐久 FIFO 后续 opt-in。
2. **H3 做三个可安装、可替换的参考组合。** Local Basic、Local Knowledge、Managed Memory；
   补 R07/R14–R18 的受管理阶段、自动卸载、语义可选组件和明确失败降级。
   复用已有摘要／提炼，不能在纯 Context/Harness 方法隐藏模型 I/O。
3. **H4 补环境与工具。** R11–R13/R20 的 Workspace、Skills、Sandbox、CLI/MCP HTTP、
   Coding/Runner 和协作，验收隔离、真实停止、租约、交接及未知效果。
4. **H5 做长运行和正式部署。** R19–R25 的多进程、Temporal 扩展、容量、保留、
   服务流式、身份、迁移／备份与恢复管理。R09 流式 Workflow 独立交付，UI 流式不替代它。
5. **真实质量贯穿；比较另行形成结论。** R26 固定最终配置与完整任务，报告业务、规划、
   引用、记忆及外部采用；对等实验不由功能数量推导优越性。

这些是分期依赖，不是一次重写计划。保留原 AgentSpec/Profile/Release/command 身份，
由各自执行权威采纳受管理阶段；新增 Facade 不创建第三套 Run 状态机。

## 4. 实现与证据的区别

既有真实 Redis/PG/Qdrant、Temporal Worker/History 故障证据已经记录，
远端版本矩阵、长期负载、failover、完整组合和运行治理仍需分别验收。
受支持版本以[远程数据](remote-data.md)及历史记录为准，不将既有测试重复列为从未执行。

[dev21 真实模型试验](live-model-quality.md)保留 38 次调用：原业务配置 0/8、
选定规划 3/6、摘要与来源字段选择各 3/3、修订指令子集 3/4、JSON 缺失输入子集 3/3。
它们使用不同阶段配置，不能拼成最终配置 8/8，也不证明通用摘要、事实真值或跨框架优越性。

[M1 协议](m1-acceptance.md)仍缺完整真实任务、独立接收窗口成组报告、Temporal
契约映射及外部采用。单项故障回归已有通过证据；缺成组重复／升级／采用报告时，
标为验收未完成。已有[本地 LangGraph 故障恢复对照](recovery-comparison.md)，同一真实模型下的 AgentScope／LangGraph 任务质量仍待比较。

dev25 审计时，127 个 SDK 模块与已测试快照一致；历史回归为 **1902 passed、42 skipped**，安装包契约测试为 **60 passed**，见[H1a 记录](../architecture/reviews/2026-10-08-agent-capability-bindings.md)。
dev26 已实现 Local 高级编排绑定；修复后完整回归 **1959 passed、42 skipped**，安装包契约 **117 passed**，原生／H1a 实际旧 wheel 升级及新复合发布降级拒绝已验证。验证与独立审查见[H1b 记录](../architecture/reviews/2026-10-08-composite-agent-bindings.md)。未调用真实模型或发布远端。
skipped 不计为通过，测试数不替代剩余功能和验收。

## 5. 范围与维护

v1 目标业务链路包含 SDK/CLI/API/基础控制台、General/RAG/Plan/Coding、
三种执行模式及企业私有部署。持续公网群聊、拖拽编排、公共插件市场、
运行中热迁移、语义答案缓存和高级 Realtime/TTS 等按原设计后置。
配置监听、额外 Broker/向量库及团队策略按需扩展，不用适配器数量定义成熟度。

后续更新对应 ID 的实际范围和证据，并同步实现状态；保留 dev9/dev20 历史基线，
明确其日期。完成子集不表示整层完成，只有目标范围和验收均满足才关闭该项。

### dev34 H2c2 verification

Registered advanced Temporal entry is delivered; full H2 remains open. Final
2352passed56skipped,231 installed contracts and12+12 actual Service/Worker probes
pass. Actual dev33 old/current7 histories and Local schema1/schema2 wheel recovery
retain original evidence. [Review/rulings](../architecture/reviews/2026-10-09-temporal-composite-agent-facade.md) records the pruning/import/bookkeeping fixes; old marker-less histories retain their original evidence rules.


### dev35 H2b2 verification

Final2393 passed/56 explicit service/optional skips; outside-checkout wheel259 passed.
Actual dev34↔dev35 native/sequence schema1/schema2 approval recovery passes4 cases
each direction; six composite schema3 cases preserve Turns/receipts/manifests and
one effect per Action. Old read-only/writable SDKs refuse3 before dispatch. A real
COMMIT failure and failed rollback were independently reproduced and fixed in one
RED→GREEN pass. [Review/evidence and all rulings](../architecture/reviews/2026-10-09-local-composite-session-turns.md)
records installed/package gates and remaining full H2/H3 scope.

### dev36 H2b3 verification

Authorized colocated composite root namespaces are delivered through SDK/factory
assembly; dedicated Profile declaration, remote Sessions and full H2 remain open.
Independent Run admission evidence also protects configured None selection while
genuine legacy Turns retain their original behavior in mixed schema4 databases.
[Review/evidence and all rulings](../architecture/reviews/2026-10-09-composite-conversation-namespaces.md)
records original approval/recovery, actual old/new wheels and final gates.


dev38 H2b4a 接通 Redis／PostgreSQL 原生 Agent／顺序 Workflow 持久 Turn；
Scope 内保守地址准入、schema5 原子激活、独立原绑定证据、保存意图和准确
回执支持丢失响应及终态只查询恢复。远程数据与 Local 执行权威保持分离，
没有跨库原子性、跨权威共享会话或真实模型质量的新验收结论。


dev39 H2b4b 已接通 Local 远程复合根会话及 JSON／TOML 异步装配；保存
未知时直接恢复已采纳结果，保持原唯一执行权威与成员绑定。schema6 前向
激活、元数据缺失拒绝、审批重启单次效果及终态只查询纳入验收。完整 H2
仍缺跨权威共享租约、Temporal 绑定／Session、FIFO／续接／deadline，
H3 自动阶段、默认智能组合及企业治理继续沿原清单推进。


dev40 H3a 首期接通 Local 原生／顺序自动规则记忆；每 Agent 可继承、选择、关闭
宿主写目标。来源是已验证结果观察，提案／预算／意图／回执由原 Run 权威保存；
丢失确认和终态只查询恢复不重复模型、业务工具或已确认事实。新阶段使用 schema7；
默认关闭且旧发布身份保留。Graph／Team／动态／嵌套／Temporal 阶段、模型自动
选择、ContextPipeline 和默认智能组合仍按原清单推进。见[接入与边界](managed-memory-stages.md)。


dev41 H3b1 接通原生／顺序同 Run 完整遗漏历史组的受管理规则／模型摘要；
每 Agent 复用 context 绑定与 JSON／TOML managed-summary 工厂。原 Engine 保存
来源／意图／响应／快照与独立预算证据，未知调用保留额度且不重试，
终态恢复不发起模型调用。新能力原子启用 schema8，默认身份与旧 schema 保持。
Session／RAG 自动摘要、产物卸载、Graph／Team／动态／嵌套／Temporal 阶段、
模型提炼、默认智能组合和真实质量门槛仍未完成。见[使用与边界](managed-context-stages.md)。


dev42 H3a2 接通 Local 原生／顺序的自动模型字段选择，复用已有 stage_policy
与 sourced-memory(-async) JSON／TOML 工厂。原 Run 保存选择请求／响应／字段和
独立预算，未确认调用不重试、非法输出不写事实；已完成结果值由宿主取回。
新语义9原子准入，默认与schema1–8保持。自由合成、语义修订、Session／RAG
压缩、产物卸载、推荐默认组合、高级／Temporal阶段与完整H3仍待交付。
见[接入与边界](managed-model-memory-stages.md)。

### dev43 H3 recommended combinations

[推荐组合与恢复](recommended-harness.md)交付版本化 Local Basic／Local Knowledge／Managed Memory、确定性引用压缩与原 Run 大结果产物投影。Schema10 opt-in；仅原生／顺序 Local。执行日志保留完整效果证据，不声称减少总存储、语义质量或完成 H3。高级／Temporal 自动阶段、远程产物／GC 继续待交付。

[dev43 架构审查与实际恢复证据](../architecture/reviews/2026-10-10-h3-default-data-context.md)记录三项独立审查修复、四个进程退出窗口和 dev42↔dev43 的 Schema1/8/9 实际审批恢复。

最终 dev43：2773 passed／66 skipped；Ruff、格式和 Git 空白检查通过。最终 wheel 安装后150契约测试；实际四个进程退出恢复窗口、Schema1/8/9 双向旧新 wheel 审批及三个推荐组合的双 Turn／重启通过。未调用真实模型，完整 H3／M1 质量验收仍待完成。

### dev44 H3 高级与 Temporal 数据上下文

[高级编排与 Temporal 指南](composite-temporal-context.md)：Local 图／并行／Team／动态／嵌套 Agent 复用原协议，Schema11 opt-in；并行节点证据与摘要预算隔离。Temporal 显式 temporal-2 注册，以原 History 分阶段持久计划、产物读／写派发／核验、摘要回执与快照采纳；默认 temporal-1 身份与分支保持。写／摘要单次派发，未知保留额度和远程不确定性。

准备完成后的外部模型／摘要／产物写由原 History 原子准入；取消先接受时拒绝新派发。产物写超时的不确定性不会被后续成功工具清除；并行根 Action 存在而 execution 投影丢失时明确拒绝恢复／查询。

Basic／Knowledge 数据上下文已扩展；高级／Temporal 自动记忆写入、每 Agent Temporal 绑定、语义引用压缩、远程产物默认适配／GC、真实质量与完整 H3 仍未完成。卸载不减少原库／History 体积。

最终 dev44：2809 passed／72 skipped；真实 Temporal 7 passed（五类 Worker 恢复、读取期间取消、原纯上下文与父子 History replay）；安装后 93 契约、六项推荐组合高级入口、dev43↔44 六项审批恢复及旧版 Schema11 拒绝通过。Ruff／格式／空白检查通过。此轮未调用真实模型。[验收记录](../architecture/reviews/2026-10-10-h3-composite-temporal-context.md)

### dev45 H3 Local 高级自动记忆

[高级记忆与恢复](composite-memory-stages.md)：原规则／模型字段选择支持 Local 图／并行／Team／动态 flat/DAG／嵌套实际 Agent；Schema12 原子准入，原生／顺序 Schema7/9 与策略类保持。并行事实固定 workflow_node、额度与记录留在原 Run；每成员可选择宿主授权写目标。推荐 managed-memory 已验证同步／异步装配和统一入口重连。

纯观察不做恢复；显式终态根 resume 通过原有子 Run 锁恢复已结束 Agent／嵌套子 Run 证据，再结算父额度，不新增模型或 CAS。未知且不可证明的事实继续保留。Temporal 自动记忆写入、自由合成／语义修订、真实质量与完整 H3 未完成。

最终 dev45：2877 passed／72 skipped；安装后 186 契约通过，24 个进程退出窗口、dev44↔45 十项实际审批恢复、旧版 Schema12 拒绝与原 Policy 类不变通过。独立审查无阻塞问题；Ruff／格式／空白检查和 wheel／sdist 构建通过。[验收记录](../architecture/reviews/2026-10-10-composite-memory-stages.md)

### dev46 Temporal 自动记忆与每 Agent 绑定

[Temporal 指南](temporal-memory-bindings.md)：temporal-3 发布复用 AgentDefinition／BoundDefinition 与 scoped catalog；provider／context／knowledge／tool_set／stage_policy 五类选择沿原声明子树进入各实际 Agent。History 分阶段保存来源、选择响应、字段采纳、CAS 与核验，选择／写只有一次尝试。显式根 drive 通过原有子 Run 控制恢复未知事实；无法证明的效果／远程停止继续持有父额度。

旧 temporal-1／2 发布保持；未支持角色／selector、共享 Session、语义修订／遗忘、真实模型质量和完整 H3 仍待完成。

最终 dev46：2919 passed／92 skipped；真实 localhost Temporal 26 passed，安装后 151 契约通过；旧协议六项双向审批 JSON 快照恢复、原 manifest 相等与旧 wheel 拒绝 temporal-3 通过。独立 review 三项 Important 由七项 RED→GREEN 测试修复，无待办 Minor。Ruff／格式／空白检查与 wheel／sdist 构建通过。未调用真实模型，完整 H3／M1 继续待验收。[证据与决策](../architecture/reviews/2026-10-10-temporal-memory-bindings.md)

### dev47 H3 智能数据与编排起步组合

新增显式 HTTP 语义知识组合、相关事实／完整近期 Session 选择，以及使用原 Spec／AgentHarness 的 Plan／Team 默认和可替换成员；保留旧三个 Profile 及 ManagedDataContext 的版本身份。混合来源从正相关 Facts 开始交替 Knowledge，保存源选择用于摘要恢复，不改变原执行权威。

最终 2972 passed／92 skipped，安装后 75 契约、八个进程退出窗口、六项 dev46↔47 原审批与准确 Manifest 恢复、旧 wheel 拒绝新工厂及两示例通过；wheel／sdist、Ruff／格式／空白检查通过。独立审查的三项召回问题由七项 RED→GREEN 用例修复，文档矛盾同步校正，无延后 Minor。本轮未调用真实生成／Embedding 模型，未重新运行远程数据库／Temporal 服务；完整 H3／M1 与真实质量仍待验收。[指南](h3-intelligent-combinations.md)、[验收及决策](../architecture/reviews/2026-10-10-h3-intelligent-combinations.md)。

### dev48 H3 显式 HTTP 重排

R17 增加原 AsyncReranker 的 indexed-results HTTP 适配、原候选ID／分数／明确计量报告，
复用 Hybrid 来源前后校验；语义组合可显式启用，Hash+HTTP 需独立异步工厂。
原排序、七类推荐声明和运行权威保持。真实传输／响应流失败或取消清理可重试，不以 HTTPX 标志判定已释放。

最终3019 passed／92 skipped，安装103契约、12次双向审批与2次语义身份恢复通过；
旧 wheel 在建库前拒绝新适配器；构建／静态检查通过。准备中断仍可能重复付费检索，
dev48验收时，真实语义质量、本地语义模型、query transform、索引治理和完整 H3／M1 仍待验收；query transform 在下述dev49交付。
[使用指南](http-reranking.md)、[验收及完整决策](../architecture/reviews/2026-10-10-h3-http-reranking.md)。

### dev49 H3 Query transform 与语义 Facts

R17 提供 sync/async QueryTransform、确定性默认和原 Retriever 组合；R15 提供有界候选语义 Facts 召回、TaskRecallPlanner、有序引用选择与显式语义记忆 Profile。保留原来源、CAS、引用快照和执行权威；原七类默认声明及旧 Embedding 类保持。Query Knowledge 可显式注册 Temporal，语义 Facts 目前只在 Local；候选窗口外的全库索引、生成改写默认适配、语义修订／遗忘、真实质量和完整 H3/M1仍待验收。

[指南](query-and-semantic-recall.md)、[验收与完整决策](../architecture/reviews/2026-10-10-query-semantic-recall.md)。

最终3105 passed／92条件依赖跳过，安装86新增契约；dev48↔49的12组审批恢复及2组语义Knowledge身份恢复、旧wheel的3类声明建库前拒绝通过。审查的3项Important以TTL／同标识原生资源替换／校验输入变异回归修复，无延后Minor。构建、静态与文档链接检查通过；只做本地提交。


### dev50 H3 显式模型查询改写

R17 增加 ModelQueryTransform，复用已装配的 async ModelProvider，严格限制无工具的 JSON 查询提案。R15 的 Local 语义 Facts 与原 Knowledge 组合均可显式选择命名 Provider；作用域、原始正文与来源仍由原数据权威管理。旧八类 Profile 不自动启用模型改写。检索准备在接受前可能重复付费；Temporal 只覆盖 Knowledge，不宣称 Facts 召回。全库索引、自动查询策略、本地语义模型、质量与完整 H3/M1 仍待验收。

[指南](model-query-transform.md)、[验收记录](../architecture/reviews/2026-10-10-model-query-transform.md)。

最终冻结回归3168 passed／92 skipped，529.76s；Ruff／格式／Git 空白检查通过，wheel／sdist 构建通过。
安装后64项新增契约，dev49↔50八类默认16组身份恢复（12组实际审批／单次效果、4组语义身份-only）、旧 wheel 三项 model 声明建库前拒绝及187模块打包一致性通过。一次独立审查发现的 Facts 提案后读顺序问题由12项 RED→GREEN 修复；无延后 Minor。


### dev51 H3 HTML 摄取

R16 增加可替换纯 HTML Parser 和 ingest 模板 .html/.htm 支持，复用原分块／来源／原子回执。原文本默认保持兼容；新回执保存解析后位置。SDK 重启和两个 SQLite 实际进程退出窗口验证原子性；真实 PostgreSQL、本轮线上模型质量未重新认证。PDF/Office、网页连接器、CSS/语义解析、来源生命周期与完整 H3/M1 仍待交付。

[指南](html-ingestion.md)、[验收](../architecture/reviews/2026-10-10-html-ingestion.md)。

最终冻结回归3197 passed／92 skipped，533.12s；Ruff／格式／Git 空白检查通过，wheel／sdist 构建通过。
安装包82项解析／摄取契约、188模块打包一致性、三组旧新回执／默认 pipeline 兼容及旧版未提交 HTML 拒绝通过。独立审查4个 Important／1个 Minor 经11项复现用例在一轮修复闭环，无延后 Minor。

### dev52 H3 DOCX 正文摄取

R16 增加纯 DocxDocumentParser 与 ingest 模板 .docx 支持，复用原知识／分块／词项／回执。正文段落和表格文本保持来源、空白和解析文本位置；ZIP/XML 预算及无效包在提交前拒绝。完整 Word 排版／样式、图片、页眉脚注、PDF／其他 Office、连接器和知识生命周期仍待交付。验收见[记录](../architecture/reviews/2026-10-10-docx-ingestion.md)。

dev52 最终验收：3230 passed／92 skipped，实际安装包115 passed；189个 Python 模块工件一致。旧新文本／HTML回执双向恢复与旧版重读已提交 DOCX 已验证；未提交 DOCX 在旧版拒绝且无写入。审查1个 P2与常见文本结构共五项复现经一轮 RED→GREEN修复。

### dev53 H3 可选文本 PDF 摄取

R16 增加可替换 PdfDocumentParser 和 ingest 模板 .pdf 支持；核心安装不依赖 pypdf，需显式 pdf extra。原知识权威／来源／分块／回执保持。原子恢复与身份边界见[验收](../architecture/reviews/2026-10-10-pdf-ingestion.md)；OCR／布局、复杂字体与实际语料兼容、来源／索引生命周期仍待完善。

dev53 最终验收：3256 passed／92 skipped，实际安装包141 passed；190模块工件一致。实际无 pypdf 环境的核心／文本首用／既有 PDF 回执重读通过；三种旧 Parser 与默认 pipeline 双向旧新恢复兼容。审查 P1 Form 静默缺失和 P2 RTL 身份经八项复现在一轮修复闭环，详见验收记录。

持续执行状态：2026-10-10 用户要求不中断推进；当前执行目标 active。批次与依赖接续见[持续队列](continuous-development.md)，不以本地提交或测试数量宣布全能力完成。

## dev54 token 计量与分块增量

沿既有 Counter／Chunker 接入 TextTokenizer、UTF8ByteTokenizer、可选 TiktokenTokenizer、TokenizerMessageCounter、TokenChunker；budgeted／managed 声明显式 byte counter 和输出预留。默认字符身份与摄取模板不变。中文／emoji／特殊标记、惰性结果、原子失败／进程中断、Local 审批重启与 Temporal 状态采纳见[使用边界](tokenization.md)。实际模型词表、真实 Temporal 新组合、语义分块、协议完整计量和长期上下文质量仍待独立验收。

[dev54 最终验收](../architecture/reviews/2026-10-10-tokenization.md)：3296 passed／92 配置依赖跳过，安装包127项通过，192源码模块一致；独立核心无 tokenizer/pdf extra 和实际 cl100k_base 均通过。持续目标 active，下一批文件 Artifact。


## dev55 文件 Artifact 增量

R18 增加 FileArtifactStore、SDK／JSON/TOML 配置和 owned 关闭，默认 SQLite 保持。
沿用原 Scope／引用／digest／TTL／读取限额／namespace 容量与 Local／Temporal 受管理阶段。
正文与索引分离；先 fsync 正文／目录再提交索引；孤儿重提也重新同步，不把缺失或损坏确认为成功。
真实进程发布窗口／多进程容量、Local 图／Team／动态 DAG／嵌套卸载恢复有测试；
Temporal runtime/state 与真实 Worker/History 的证据分开，详见[验收](../architecture/reviews/2026-10-11-file-artifacts.md)。
文件后端不是云对象存储；GC／引用保留／全局磁盘限额继续开放。

最终3343 passed／98配置依赖跳过、实际安装包117项及193模块一致、独立 core venv 和 dev54↔55 原回执兼容通过。后续另行验证实际本机 Service：安装 dev55 wheel 的 file6及原SQLite6实际 Worker/History 全部通过；98配置跳过仍是原全量结果，不作为真实服务验收。

## dev56 全库事实索引增量

R15/R17 的显式 full-corpus 构建基础扩展 FactScanner、EmbeddingProvider、VectorIndex 与 CAS 元数据端口。
默认 SQLite/Hash、SDK sync/async 注入、JSON/TOML 独立 role 工厂及 Qdrant 配置；旧 bounded semantic-recall 和默认声明不自动升级。
四个实际进程窗口验证已接受 embedding 复用、向量 ACK 丢失幂等 upsert 和完整 active publication。
Redis 实际本地服务验证超过256条事实、原始大整数／Unicode／过期、snapshot 拒绝与客户端及 SQLite 向量重开。
Qdrant 新组合先验证 HTTP fixture 协议与生命周期，不替代真实服务验收。
每次事实写入后显式 rebuild；查询为全库向量排序的前256候选分页，不承诺枚举所有匹配项。
总记录／单页／输入／回执额度限制的是索引工作，不是模型账单上限。
PostgreSQL 新扫描、Temporal Facts绑定、自动增量／信念修订／遗忘、全局容量／GC／修复及真实语义质量仍未验收。
最终3397 passed／98配置依赖跳过、74安装包契约、197模块一致、独立core venv和dev55↔56原回执兼容通过。证据见[dev56 验收](../architecture/reviews/2026-10-11-fact-indexing.md)，不关闭整个 R15/H3/M1。

## dev57 PostgreSQL 原生索引增量

R15 补齐 PostgresMemory 的 native snapshot/scan_facts，复用原事务／advisory writer 锁，新增 epoch 表；有界 named server cursor 不将整页大正文装入 libpq。
真实 PostgreSQL16.15 覆盖Unicode／大整数／expired、key/value截断、无遗漏byte分页、270条索引／连接重开、四个真实进程窗口和配置Agent/owned关闭。
CI远程契约明确纳入Redis／PG新索引测试。PG/Qdrant联合组合、Temporal Facts绑定、自动维护／修复／质量仍开放。
最终3436 passed／68服务依赖跳过、安装73／模块198一致／core-only、原回执及真实PG56↔57升级通过。证据见[dev57验收](../architecture/reviews/2026-10-11-postgres-fact-indexing.md)；不关闭整个R15/H3/M1。

## dev58 Temporal Facts 绑定增量

在原 temporal-3/Context Activity/History 中加入 Facts 读链路、scoped namespace、MemoryRecallPolicy/纯 planner 和固定原生资源。
Knowledge/Facts 的校验与来源分类分开，普通/managed采纳固定证据；多页维持游标query身份与总预算。
默认关闭，不新增第三权威。原生/顺序/高级实际Agent兼容原子树投影；实际服务、安装、升级及质量证据见[dev58验收](../architecture/reviews/2026-10-11-temporal-facts.md)。
Temporal其他角色、Knowledge selector、共享Session、索引自动生命周期及完整H1/H3/M1继续未验收。

最终dev58：3417 passed/119未配置服务跳过；真实Temporal新增12＋原组合16、安装新增12、安装94契约／200模块一致、core-only／57↔58默认Run与Temporal manifest兼容、真实Redis/PG Activity探针通过。全量已固定版本并完成。仅本地提交；完整能力与质量门槛继续开放。


## dev59 Temporal Knowledge 绑定增量

新增 KnowledgeBindingResource 宿主 namespace selector，原 Context History 采纳具体 Scope／namespace／版本／文本摘要，保留原路径与实际 Agent 子树。
原生 SQLite/PG 资源、Lexical/Vector/Hybrid/Query 组合、方法和 HTTP client 固定；最后来源 await 在 History admission 前。
原 raw/global Knowledge 发布保持；新 scoped 发布启用 knowledge_protocol=1。SDK borrowed 工厂装配，未新增独立执行状态机。
恢复／安装／兼容证据见[dev59验收](../architecture/reviews/2026-10-11-temporal-knowledge.md)。共享 Session、其余绑定角色、自动 Temporal Profile、索引生命周期和真实语义质量继续开放。

最终dev59：3436 passed/131未配置服务跳过；真实源码Temporal12+原组合28、安装Temporal12+独立63、202模块一致、core-only与58↔59原默认/raw发布兼容、真实PG Activity探针通过。两项review P2已闭环，服务正常退出。仅本地提交，不将子集验收当全能力完成。

## dev60 Temporal History Session 增量

H2c3 复用共同 DTO／异步入口；实际 Namespace UUID、原绑定修订、串行 Turn、稳定 busy／mismatch、先接受后启动与空闲 CAS。Conversation 保存在协调 History，业务 Run／Parent 独占 Action／审批／预算；独立原根与后代静默证据才释放，普通／managed 上下文保持本轮 Knowledge/Facts 查询。
[指南](temporal-sessions.md)及[验收](../architecture/reviews/2026-10-11-temporal-sessions.md)分别记录实际恢复、安装及兼容证据。
此为 History Conversation 默认子集；Temporal 外置 SessionStore、其余角色、输入续接／FIFO、迁移／保留／Continue-As-New 和完整 H2/H3/M1 继续开放。

最终dev60：3466 passed/146未配置服务跳过（536.83s）；真实源码Temporal27＋最终入口3，最终安装Temporal15＋103契约，207模块一致。独立core安装和59↔60默认发布／原回执／21 starter、旧Worker新发布拒绝通过；四项P2闭环，自有Service停止。全能力目标继续active。

## dev61 Temporal Agent limits 增量

R01/H1f 接通可替换纯 LimitsPolicy、强制 host/Spec 交集、原 History 逐 Agent 节点采纳、决定／上下文／工具 Action caps 与整批拒绝。详情和恢复证据见[限制指南](temporal-agent-limits.md)及[验收记录](../architecture/reviews/2026-10-11-temporal-agent-limits.md)。其他 Temporal 角色／外置 Session 数据、全局容量、H3 质量及完整 M1 继续开放。

最终dev61：全量3492/164（523.45s、56122 exit0），源码实际12恢复+6超限、最终安装18真实Temporal/85契约、209模块、core-only与60→61→60原审批/回执/一次测试工具兼容。宿主入口P2、沙箱异常身份P2与错误码Minor已闭环，自有Service83761 exit0且stopped；只做本地提交。完整能力目标继续active。

## dev62 Temporal 纯完成验证

沿 R01/H1e 复用 CompletionVerifier 与 ToolReceiptVerifier，Worker 提出纯 verdict，原 Run History 固定当前节点原输入与已提交回执并一次采纳。accept 才进入原记忆和完成链路；retry 保留原额度、审批和受保护反馈，reject 明确失败。宿主／每 Agent inherit/ref/disabled 支持原生、顺序、图、Team、动态及嵌套。实际十八项恢复／取消／重放通过；最终交付证据见[验收记录](../architecture/reviews/2026-10-11-temporal-completion-verification.md)。模型验证、DecisionPolicy／外置 Session 和其他环境角色、H3 质量及完整 M1 继续开放。

最终dev62：全量3519 passed/182 skipped（537.24s，8978 exit0），源码实际Temporal18/133.86s、最终安装18/133.40s及163契约；212模块、core-only与61→62→61原审批／回执／一次工具兼容。只读review140通过且无待办P1/P2/Minor；两处控制／反馈P2已RED→GREEN。自有Service25330正常exit0且stopped。未调用真实模型、未重验远端数据库；只本地提交，完整R01–R26目标继续active。

## dev63 Temporal DecisionPolicy

沿 R01/H1 公共纯 Harness 的 prepare/propose，提供宿主默认／每 Agent inherit/ref；固定实际方法、编译器 super 闭包及原 Scope。实际模型请求与原响应/提案证据由原 Run History 一次采纳；不改变审批、Schema、limits、完成规则和记忆责任。Temporal 九类绑定已接通，外置 Session/环境角色、完整 Profile/服务治理和真实质量仍待交付。见[指南](temporal-decision-policy.md)和[验收](../architecture/reviews/2026-10-11-temporal-decision-policy.md)。

最终dev63：全量3563 passed/198 skipped（485.75s，95622 exit0）；冻结源码实际16/125.73s、最终安装实际16/126.11s及195契约。214模块、core-only与62→63→62原审批／回执／一次工具兼容通过。独立审查2项P2由2RED→195GREEN闭环，无待办Minor。自有Service75051正常exit0且stopped。未调用真实模型／重验远端数据库；仅本地提交，完整R01–R26继续active。

### dev64 默认精确 Session 回执

R01/R02/R14 增加默认 memory/SQLite 的准确消息核验和 threaded sync 桥接；Local 独立资源使用既有远程保存权威，同库仍原子保存。原生/Team 的真实进程写前/写后恢复、七类复合根与 borrowed 生命周期有测试。完整 Temporal 外置 Session 读/写/完成门禁仍待实施，见[目标契约](../architecture/specs/temporal-session-data-contract.md)和[指南](session-receipts.md)。不把默认 SPI 当作第十类 Temporal 绑定、跨权威租约或完整 H1/H2/H3。


## dev65 Temporal Session 有界读依赖

R01/R02/R14：host／每 Agent session 选择接入原 Context/managed History，支持 native/sequence stateless 私有地址。源码、安装包和真实服务证据见[验收](../architecture/reviews/2026-10-11-temporal-session-data-reads.md)。外置持久会话尚无自动保存／稳定跨 Turn 路由，不能作为完整第十类绑定或 H1/H2 完成；高级组合与 History Sessions 选中外置源时接受前拒绝。下一步继续原写意图／精确回执／完成门禁、根和成员持久地址，再推进其他 R01–R26 能力。

PostgreSQL 的新 Session 读取固定 initialize 解析的表 schema；旧 Facts／Knowledge 发布的跨 schema 恢复身份及迁移仍须独立验收，不能以本批读取固定推断已有发布格式已升级。


### dev65 最终结果

最终全量3642 passed/204 skipped（620.69s，44944 exit0）；安装140契约及独立相关39项（有重叠）、真实安装服务7及最终源码/安装各4个Temporal窗口、217模块一致、freshcore/文档例子及实际64↔65默认/审批/History兼容通过。Ruff/格式/空白通过；三项自有服务全部关闭。只本地提交，无真实模型或完整H1/H2/H3/M1质量宣称。后续按完整外置Session写/持久路由继续，不关闭R01–R26目标。


## dev66 Temporal 原生／顺序外置保存与持久 Turn

R01/R02/R14 接通原 History 保存门禁和实际 Namespace／数据集 UUID；原 CAS/message_id、收到回执与独立采纳、真实处理器和消息通知拥有关系保持。普通／managed Context 只注入外置会话一次；顺序源必须一致，idle rebind 不迁移。高级根／成员仍接受前拒绝，完整目标保持开放。

最终源码3686 passed/226 skips（519.28s），安装150契约／25真实服务，源码真实65、fresh core-only、实际65↔66默认／审批／History兼容通过。4项独立P2和派发前超时fence修复已RED→GREEN，模块／制品／关闭证据见[验收](../architecture/reviews/2026-10-11-temporal-session-data-writes.md)。尚未证明真实模型质量、完整配置或完整H1/H2/H3/M1；下一批继续高级持久地址与原 Parent 最终保存，不关闭R01–R26。


## dev67 Temporal 根／成员会话树（本批验收通过）

R01/R02/R14/R19 的显式 `CompositeSessionTopology` 接通原 Parent 根读／聚合保存与
原 Agent 私有保存。根 SessionKey 不迁移；成员以根身份、绑定修订、结构化声明路径和
Agent 声明固定独立地址。可替换纯拓扑必须保留原 Scope／namespace／generation。
原 History 接收源快照、消息回执和真实处理器结束证据；Coordinator 仍只持有 Turn。
SQLite／Redis／PostgreSQL、History-only 根加远程私有源、混合 namespace 已有实际证据。
自动上下文压缩、大结果卸载、RAG 和规则／模型记忆复用原阶段，并保留每 Agent 绑定。

唯一独立审查发现根读超时处理器未结束仍可释放 Turn；已以状态和真实线程 RED→GREEN 修复，
单次读尝试、真实 Future 和原结束 Update 共同保留占用。最终源码3801/267，安装198契约与实际41项；core-only、226模块与真实旧新兼容通过，
详见[本批验收](../architecture/reviews/2026-10-11-temporal-session-trees.md)。
完整 Temporal Profile／starter、跨权威租约、FIFO／输入续接、其余环境绑定、
全量原生读者生命周期治理、容量／保留／迁移、真实模型与外部首用仍开放。

## dev68 Temporal Context 实际读取生命周期（本批验收通过）

R01/R02/R14/R19：显式 context_reads=True 固定可替换处理器 Owner，并由原 Native
History 分别采纳许可、响应和准确结束证明。普通 Context 与 plan/read/verify/finalize
只读阶段实际线程、async 与通知尚未结束时保持原后代非静默／Turn busy。
默认 False 不改变旧发布；新 binding2 由 dev67 接受前拒绝。Redis/PG、七类组合、
摘要／产物／自动记忆及真实 Worker kill+wait/restart 已有测试，最终源码3940/306、安装241契约与39真实服务、231模块和 core-only、
旧67↔新68默认／save-v1兼容已通过。根读取、Session 保存、模型／工具／写效果保持独立责任。

完整 H1/H2/H3/M1、R01–R26、Temporal Profile 装配、其他环境角色、自动监督恢复、
跨权威会话租约、治理与真实质量继续开放。见[指南](temporal-context-read-lifetime.md)与[验收](../architecture/reviews/2026-10-11-temporal-context-read-lifetime.md)。

## dev69 Temporal Profile 装配子集

新增不可变声明与单客户端／单队列 Assembly，原 Scope、Release、数据集与实际 Activity 身份固定。模型／工具／摘要／写入和 Context／Session 原通知排空后才关闭 Worker 与工厂资源；启动、取消、失败和重试保留责任。高级裸 Runtime 只能在执行前明确移交。

真实服务验证含七类编排的独立 Worker／两Turn／重启与原 History replay、Redis／PostgreSQL 根及选择私有 Session、四类处理器关闭窗口和审批重复命令；最终冻结版本、安装包、旧新兼容及独立 review 结果以[dev69 验收](../architecture/reviews/2026-10-11-temporal-profile-assembly.md)为准。文档与接口实现不代替最后门槛。

完整 R04/H1/H3/H5/M1 仍开放：多版本路由、SDK／环境绑定角色、EffectJournal 声明工厂、跨权威租约、容量／保留／迁移、真实语义质量与独立采用。见[配置指南](temporal-profiles.md)。

## dev70 Temporal 多版本 Host

R04/H1/H5 沿原 Assembly、SDK History/Registry/Coordinator 增加显式 Catalog 全预检、最多32个固定版本、原发布确定队列与 Scope/namespace UUID 路由。默认切换只影响新 Facade；原 Run、Session、Turn 与回执必须保留原版本，空闲 CAS rebind 仍显式。共享 owned 对象全局排空后只关闭一次，SDK Client 借用。配置可声明既有 PostgreSQL EffectJournal，业务写审批与恢复不需要自造 journal 装配。

实际独立进程、完整 Worker 间隔、默认切换、原审批／重复回执、native/graph Session idle rebind、History replay、缺失 Registry 队列和真实异步／线程关闭已验收。最终冻结全回归／安装／旧69兼容／审查证据以[dev70 记录](../architecture/reviews/2026-10-11-temporal-profile-host.md)为准。没有新的执行索引或状态机。

完整 R01–R26/H1–H5/M1 继续 ACTIVE。配置监听／代码归档／部署迁移、环境角色、跨权威租约、自动监督、容量／保留、企业身份和真实质量／外部采用均未由本子集完成。

最终dev70：4060 passed/328 configured skips（650.66s）；冻结源码原服务53/453.23s与Host9/47.04s，安装同组62/504.83s（1项离线）；安装104契约/1未配置服务跳过、core90/31可选SDK跳过和恢复50项通过，组间有重叠。241模块完全一致，旧69双向默认/native save-v1/Local兼容、自有服务停止通过。独立4Important由9RED→72GREEN统一修复；SDK启动选项预检Minor保留，见[完整判断与代价](../architecture/reviews/2026-10-11-temporal-profile-host.md)。完整目标继续active。

## dev71 启动选项纯预检（本批验收通过）

R04/H5 在原 Host 入口补齐字段／普通数值／基础 Worker 参数与全部 build_id 的无 I/O 校验，纠正后允许重试。共享 timeout 规则保持直接 Engine 默认与旧发布，真实 SDK 验证cache=0/slot=1与重启回执。复杂插件对象仍借用并交给 SDK，未由纯预检保证其语义。最终审查／冻结全量／安装／兼容门槛见[验收](../architecture/reviews/2026-10-11-temporal-startup-preflight.md)，最终源码4114 pass／329配置跳过、安装136契约／7必需服务、旧70双向兼容与242模块一致已通过；3项Important修复、极端数值Minor延后。完整 R01–R26继续active。

## dev72 CLI 工具子集

沿 R12/H4 复用原工具与执行协议，新增固定命令 JSON stdin/stdout、实际进程／线程停止、async 声明工厂和 cli starter。最终4159项源码回归、安装契约、真实Temporal＋PG及旧71兼容通过，服务已停止；异常cwd预检、空argv参数和完整read/plan示例继续开放；[记录](../architecture/reviews/2026-10-11-cli-tools.md)。普通进程不是 Sandbox；MCP HTTP、其余环境绑定、外部 Runner 和主 CLI async 工厂继续开放。

## dev73 固定业务工具（本批验收通过）

CLI三项使用缺口、读取／规划／审批示例与HTTP固定POST沿原Action／效果协议接入。最终源码4225／333配置跳过、核心及扩展安装、真实源码／安装各4项、实际72兼容、250模块一致与服务退出门槛通过；[验收](../architecture/reviews/2026-10-11-fixed-business-tools.md)。MCP HTTP、映射／凭据代理、Workspace／Skills／Sandbox／Runner与完整R12/R13仍开放。

## dev74 MCP HTTP（子集验收通过）

原工具协议已接入固定目标JSON／POST SSE、async声明、真实线程／Client关闭和原未知效果核验。最终源码4304／337配置跳过、核心79／扩展320安装、真实源码和安装各8项、旧73双向兼容、22原模板与254模块一致通过；3项Important修复，自有服务停止并等待实际退出。[验收](../architecture/reviews/2026-10-11-mcp-http.md)保留完整边界。完整R12/R13及全框架能力继续开放。

## dev75 只读Workspace（子集验收通过）

可替换Port和POSIX／Memory默认、三项原工具与async装配、声明Scope准入及实际读取拥有已实现。最终源码4431／339配置跳过，核心127／扩展191安装、真实源码和安装各2项、旧74双向恢复／22模板与258模块一致通过。8项Important闭环，1项C1路径Minor延后，自有服务停止并等待退出。[验收](../architecture/reviews/2026-10-11-workspace-read.md)保留完整边界。Agent.workspace绑定、写入、Skills／Sandbox／Runner和完整R13／H4保持开放。

## dev76：每Agent只读Workspace绑定（子集验收通过）

R01/R13共享纯工具授权交集、固定原Source身份、借用Registry及Profile registered-tools复用；原Engine／History负责实际读取、审批和恢复。最终源码4501／345配置跳过，核心59／扩展160安装、真实源码及安装各6项、旧75恢复／22模板／259模块一致及真实旧Worker Activity前拒绝通过；1项Important闭环，1项错误分类Minor延后，自有服务已停止。[本批记录](../architecture/reviews/2026-10-11-workspace-bindings.md)。完整R01–R26目标保持进行中；文件写入、Skills／Sandbox／Runner和企业治理并未由本子集交付。

## dev77：受管理Workspace写入

R01/R13沿原ToolSource／Action／History接入可替换WritePort、Memory／POSIX默认、CAS／稳定效果键、单根租约、下游意图／回执与保守inode核验。最终源码4615／351配置跳过、核心100／SDK214安装、真实源码及安装各6项、旧76兼容及独立审查修复通过；原服务停止并等待。实际原生取消窗口延期。[使用指南](workspace-writes.md)／[本批证据](../architecture/reviews/2026-10-12-workspace-writes.md)区分目标剩余能力，完整清单继续开放。

## dev78：Skills目录与受管理加载

R13接入同步可替换目录和Memory／JSON+Markdown File默认，原SkillToolSource读Action和声明工厂。最终源码4757／357配置跳过、核心142／SDK204安装、实际7项与旧77兼容通过；四项Important已修复，原服务停止并等待。[指南](skills.md)／[证据](../architecture/reviews/2026-10-12-skills-catalog.md)。专用R01角色、完整YAML、异步加载／自动目录阶段、Sandbox／Runner和R01–R26仍开放。

## dev79：每Agent Skills绑定

R01/R13沿原借用工具目录、授权交集和Local/History接入显式ref/disabled；正式116、实际六类6及旧78Worker Activity前拒绝通过。最终源码4823／364配置跳过、核心55／SDK127安装、真实源码与安装各6、旧78兼容和实际执行前拒绝通过；两项Important闭环，自有服务停止并等待。[指南](skills-bindings.md)和[证据](../architecture/reviews/2026-10-12-skills-bindings.md)。selector／自动目录阶段、asyncLoader／Sandbox／Runner和完整目标仍开放。
