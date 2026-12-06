# Implementation status — Local SDK Alpha

**记录流运行中容量与排空（框架对齐源码）。** 平衡调度器可以发布人工上限，
也可按宿主采样与滞回策略调整容量。排空保留成员登记，按原租约、RunRef 和
Inbox 游标交接。
[容量与探针配置](record-streams.md#运行中调整容量与排空)

**记录流跨宿主容量分配（框架对齐源码）。** 可选平衡调度器通过共享 PostgreSQL
成员目录计算分区配额，支持成员加入及失联后的重新分配。接任宿主沿原 Inbox 和
分区租约续接批次。
[按宿主容量分配记录流](record-streams.md#按宿主容量分配记录流)

**记录流跨宿主租约（框架对齐源码）。** 调度器可借用 PostgreSQL 租约端口，
按 Scope 和持久序列进行准入。租约到期后可由其他宿主按原 Inbox 和 RunRef 接管。
[接入与故障恢复](record-streams.md#使用-postgresql-租约接管原批次)

**记录流动态目录（框架对齐源码）。** 宿主后台调度器可定期读取版本化目录，
运行中接入或退场序列。原 Inbox 游标、RunRef 与审批继续由原执行权威处理。
[接入与退场](record-streams.md#在调度期间更新分区目录)

**XLSX 逐行知识摄取（框架对齐源码）。** 可选 `xlsx` 依赖支持普通工作簿，
通过 SDK 或 `ingest` starter 保存工作表名和原始物理行号。沿用知识库原子回执、
版本更新和词法引用。
[安装与边界](document-ingestion.md#摄取并引用-excel-工作表行)

**无请求体的 OpenAPI DELETE（框架对齐源码）。** 显式选中的删除操作支持路径
和查询参数、受审批的写策略、原 Action 作用键请求头，以及 JSON 200 或空 204。
[接入与恢复](managed-tools.md#导入无请求体的-delete)

**长期事实按版本撤回（框架对齐源码）。** 宿主可通过 `retract_fact` 撤回指定
Scope、namespace、key 和版本的事实。沿用既有 Facts CAS 和有效期，支持同步、
异步存储端口；索引重建后排除该事实。
[SDK 用法与恢复边界](managed-memory.md#retract-a-versioned-fact)

**OpenAPI 对象查询参数（框架对齐源码）。** 显式选中的 GET 或 JSON 写工具
可导入 `deepObject` 平面筛选条件，沿用原 HTTP Source 的审批和恢复。
[配置与边界](managed-tools.md#导入对象筛选条件)

**后续工具筛选（框架对齐源码）。** Local 和 Temporal 可按当前 Agent
已确认的工具结果，为下一轮优先提供宿主声明的后续工具。候选继续受有效工具
集合、审批和预算约束，模型重连使用原请求与已采纳回执。
[SDK 与 Profile 配置](managed-tools.md#按已确认结果选择下一轮工具)

**路由读取目录保护（框架对齐源码）。** 内存、SQLite 和 PostgreSQL 可配置读取槽位。
切流事务核对每个槽位的有效租约及目标绑定，读取时按原持有者接入。
[用法](hybrid-retrieval.md#确认各读取进程具备候选目录)

**索引目标退役（框架对齐源码）。** 内存、SQLite 和 PostgreSQL 按当前路由和租约
判断旧消费者可否退役，保留切换与退役回执并解除旧消费者的日志保留约束。
[用法](hybrid-retrieval.md#退役已经下线的索引目标)

**查询索引切流（框架对齐源码）。** 内存、SQLite 和 PostgreSQL 可在原知识事务内
检查目标进度和预期路由版本，确认切换并保存命令回执。查询按一次读取的持久路由选目标。
[用法](hybrid-retrieval.md#让查询按持久路由切换索引)

**基线重建中止（框架对齐源码）。** 内存、SQLite 和 PostgreSQL 可查询重建进度，
并在原租约释放或到期后中止。中止回执保留，清理程序可以回收该消费者原来保护的变更。
[用法](hybrid-retrieval.md#查看或中止基线重建)

**新索引分页基线（框架对齐源码）。** 内存、SQLite 和 PostgreSQL 通过原具名位置
固定扫描起点、保护并发变更，并用相同租约保存文档页。完成后由原消费者续接增量。
[用法](hybrid-retrieval.md#为新索引重建基线)

**知识变更日志保留（框架对齐源码）。** 内存、SQLite 和 PostgreSQL 支持宿主显式清理
已被所有具名消费者确认的有限记录。保留最晚序号和原业务回执，过期游标会产生明确错误。
[用法](hybrid-retrieval.md#按已确认位置保留变更日志)

**持续知识索引（框架对齐源码）。** SDK Worker 和 hybrid starter 可持续读取原变更流，
复用具名检查点、租约和完整向量证据。短暂失败限次重试，宿主可等待当前页完成后停止。
[用法](hybrid-retrieval.md#持续更新索引)

**知识索引消费租约（框架对齐源码）。** 内存、SQLite 和 PostgreSQL 为
具名消费位置提供短租约。SDK 与 hybrid starter 在页处理期间续租，原知识库
只接受当前持有者提交的游标。进程退出后，下一 Worker 从已保存位置接管。
[使用](hybrid-retrieval.md#让知识库保存索引位置)

**具名知识索引检查点（框架对齐源码）。** 内存、SQLite 与 PostgreSQL 在
原知识库保存绑定后的消费位置。SDK 和 hybrid starter 在整页索引完成后更新
位置，跨进程重试复用原发布证据。
[用法](hybrid-retrieval.md#让知识库保存索引位置)

**知识变更与分页索引续接（框架对齐源码）。** 内存、SQLite 和 PostgreSQL
将摄取和带命令 ID 的删除变更写入原事务。SDK 和 hybrid starter 可按原
顺序重放，并复用版本校验、发布验证与删除清理。
[用法](hybrid-retrieval.md#从知识变更续接索引)

**按摄取回执发布向量（框架对齐源码）。** SDK 和 hybrid starter 可固定
原摄取版本发布。内存、SQLite、Qdrant 与 pgvector 从索引验证原块身份与内容摘要，
已完整发布的请求可恢复确认。[用法](hybrid-retrieval.md#按摄取回执发布向量)

**版本化向量发布与清理（框架对齐源码）。** 内存、SQLite、Qdrant 与
pgvector 支持按文档版本清理。重建先发布当前版本；旧删除命令可按原回执
清理旧点并保留重新创建的文档。[用法](hybrid-retrieval.md#重建和清理向量索引)

**知识文档删除回执（框架对齐源码）。** 内存、SQLite 与 PostgreSQL 支持
版本化删除、相同命令重提及只读回执。已删除和旧版本向量命中通过原知识版本
校验过滤。[接入](document-ingestion.md#删除文档并找回原回执)

**OpenAPI 查询参数与 JSON 写入（框架对齐源码）。** 选定的 POST、PUT 和
PATCH 可同时声明路径、查询、JSON 正文和原 Action 幂等键。SDK 和 Profile
均沿原 HTTP ToolSource 与执行记录恢复。
[接入](managed-tools.md#导入带查询参数的写入)

**MCP 进度流（框架对齐源码）。** MCP HTTP 与 stdio 可显式启用标准
进度通知，并沿原工具 Attempt 展示。Local 和 Temporal 继续由原回执确认结果。
[使用](mcp-http.md#展示-mcp-原调用进度) · [验收](../architecture/reviews/2026-12-03-mcp-progress.md)

**MCP 资源与提示模板（框架对齐源码）。** HTTP 与 stdio 支持目录发现和
读取。Local 与 Temporal 可将固定条目装配成原只读工具并恢复审批。
[使用](mcp-http.md#读取-mcp-资源与提示模板) · [验收](../architecture/reviews/2026-12-03-mcp-content.md)
同一诊断包已补跑 PostgreSQL 写效果组，源码与隔离安装的
Temporal／PostgreSQL 用例各 **15 项通过**。
[补验](../architecture/reviews/2026-12-03-mcp-content.md#原写效果用例补验)

**已采纳计划预览（框架对齐源码）。** Local CLI 从原 Run 读取和对比动态
DAG 版本。Local 与 Temporal SDK 可使用同一拓扑差异报告和 Mermaid 渲染。
[使用](dynamic-dag.md#查看已采纳的计划版本) · [验收](../architecture/reviews/2026-12-03-adopted-workflow-preview.md)

**编排预览（框架对齐源码）。** SDK 和 `relf preview` 提供 JSON、文本和
Mermaid 拓扑，读取静态依赖、动态成员、每 Agent 显式绑定及可选 Profile 声明。
[使用](static-workflows.md#提交前预览编排) · [验收](../architecture/reviews/2026-12-03-workflow-preview.md)

**多节点循环反馈（框架对齐源码）。** 有界循环可从原任务设置
首轮输入、从已采纳的上一轮结果选择反馈字段，并通过原有子 Run 审批恢复。
[使用](bounded-loop-workflows.md#声明跨轮反馈) · [验收](../architecture/reviews/2026-12-03-loop-feedback.md)

**Team Python reducer（框架对齐源码）。** 团队可按已采纳的成员调用 ID
归并业务结果。Local 与 Temporal 复用原字段权限、审批与子 Run 回执。
[使用](orchestration.md#用-python-reducer-归并成员结果) · [验收](../architecture/reviews/2026-12-03-team-state-reducer.md)

**动态 DAG Python reducer（框架对齐源码）。** 宿主显式注册归并成员，Planner
选择有序依赖。Local 与 Temporal 沿原字段权限、审批和采纳回执恢复。
[使用](dynamic-dag.md#在动态-dag-中使用-python-reducer) · [验收](../architecture/reviews/2026-12-03-dag-state-reducer.md)

**Python reducer 节点（框架对齐源码）。** 静态图可注册同步 Python 函数，
使用已有 NodeExecutor 折叠原状态与显式来源。Local 与 Temporal 保存采纳结果，
观察和 History 回放可复用原结果。
[用法](static-workflows.md#注册-python-reducer-节点) · [验收](../architecture/reviews/2026-12-03-managed-state-reducer.md)

**共享状态字段重置（框架对齐源码）。** 静态图、动态 DAG 和 Team 可在声明
允许后清空或替换累积字段，后续更新继续使用原 reducer。原权限、检查点和审批
恢复继续有效。
[使用](static-workflows.md#显式重置共享状态字段) · [验收](../architecture/reviews/2026-12-03-state-overwrite.md)

**条件 reducer（框架对齐源码）。** 静态图、动态 DAG 与 Team 可按字段比较旧值
和节点更新，选择引用或固定值。支持原审批恢复和 Temporal History 回放。
[用法](static-workflows.md#按业务条件合并字段) · [验收](../architecture/reviews/2026-12-03-conditional-reducer.md)

**ToolSource Temporal 回执验收（框架对齐源码）。** 可选
`tool-source/temporal-receipts` 使用显式服务 fixture，覆盖 Worker 替换后的原审批、
原效果键核验、EffectJournal 确认以及 History 回放。
[用法](tool-source-adapter-contracts.md#使用-temporal-验证) · [验收](../architecture/reviews/2026-12-03-temporal-tool-source-adapter-contract.md)

**ToolSource 扩展验收（框架对齐源码）。** `tool-source/core` 与 `receipts`
复用 SDK 和 CLI 检查入口，覆盖注册、参数、审批、重开原库及原效果回执。
缺少 fixture 时列出未验证项。
[用法](tool-source-adapter-contracts.md) · [验收](../architecture/reviews/2026-12-03-tool-source-adapter-contract.md)

**Workflow 名单条件（框架对齐源码）。** 静态图、动态 DAG 和有界循环
支持 `BranchMembership`。可使用固定数组或原输入与上游结果中的数组。
模型 Planner 可显式声明对应 Schema。
[用法](static-workflows.md#按名单选择分支) · [验收](../architecture/reviews/2026-12-03-workflow-membership.md)

**数值分支（框架对齐源码）。** 静态图、动态 DAG 和有界循环共用
`BranchComparison`，支持固定阈值及双引用。模型 Planner 可显式声明数值
谓词 Schema。两侧引用沿用原依赖与恢复契约。
[用法](static-workflows.md#按数值阈值选择分支) · [验收](../architecture/reviews/2026-12-03-numeric-workflow-conditions.md)

**A2A 多轮托管委派（框架对齐源码）。** Profile 可显式选择
`contextual = true`，SDK 可使用 `A2AContextToolSource`。父 Agent 可发起或
续接远端 Context，每轮沿原 Action 审批。原回执查询同时复核 Context。
[用法](http-events.md#continue-a-managed-a2a-conversation) · [验收](../architecture/reviews/2026-12-03-managed-a2a-context.md)

**A2A 委派 Profile（框架对齐源码）。** Local 和 Temporal 的异步装配支持
`tools/a2a`，可独立声明或放入 tool bundle。默认批准后提交；响应丢失时沿原
效果键只读核验。环境变量提供凭据，客户端由装配生命周期管理。
[配置](http-events.md#configure-a2a-delegation-in-a-profile) · [验收](../architecture/reviews/2026-12-03-a2a-profile-delegation.md)

**ToolSource 的原回执核验（框架对齐源码）。** 托管执行器在核验前后检查工具来源
身份。来源变化时拒绝采纳结果，待核验 Action 可在恢复原来源后重试。存量工具
Manifest 和实现摘要兼容。
[用法](managed-tools.md#4-独立替换与生命周期) · [验收](../architecture/reviews/2026-12-03-tool-source-recovery-identity.md)

**A2A 1.0 图片接纳回执（框架对齐源码）。** 可选的原回执查询也覆盖
无状态图片提交。Inbox 保存原 Message 和执行接纳的摘要。原 Task 已接纳时，
LocalEngine／SQLite 和 TemporalEngine 可在 Inbox 完成前查询原回执。
作用域内的待处理信封仍需原执行记录佐证。
[接入](http-events.md#delegate-with-native-a2a-submission-receipts) · [验收](../architecture/reviews/2026-12-03-a2a-image-receipt-recovery.md)

**A2A 1.0 接纳已完成但 Inbox 回执丢失（框架对齐源码）。** 文本和数据
提交可按固定 Scope、命令和原请求查询 Local 或 Temporal 的原接纳证据。
独立 Run 与 Session Turn 共用原回执入口。只有 Inbox 信封或原请求不匹配
时，效果继续待核验。
[接入](http-events.md#delegate-with-native-a2a-submission-receipts) · [验收](../architecture/reviews/2026-12-03-a2a-admission-recovery.md)

**A2A 1.0 托管委派与原回执（框架对齐源码）。** 宿主与客户端可选用
`message-receipts:v2`。原工具效果键绑定远端提交 ID，丢失响应后通过原
Inbox 与原 Task 只读核验，继续由父 Run 采纳。发现时校验对端能力，
0.3 工具继续沿原登记。未完成 Inbox 回执的调用仍待效果核验。
[接入](http-events.md#delegate-with-native-a2a-submission-receipts) · [验收](../architecture/reviews/2026-12-03-a2a-native-receipts.md)

**A2A 1.0 任务 Webhook（框架对齐源码）。** JSON-RPC 和 HTTP+JSON 支持宿主显式启用的范围内回调注册、查询及删除。后台从原 Task 读取状态，待发快照和确认位置持久化后可重启续送。[接入](http-events.md#a2a-10-任务-webhook)

**A2A Webhook 状态转换补发（框架对齐源码）。** 可选模式读取原 Run 的保留事件。按序推送支持的历史状态，逐条确认后推进游标。已有快照订阅保持原模式和回执。[接入](http-events.md#补发耐久状态转换)

**A2A Webhook 工作流树（框架对齐源码）。** 可选模式读取根 Run 及已验证父链的子 Run，从各自的原事件序列发送状态。子状态通过根 Task 的产物更新呈现，回执确认后推进耐久树检查点。[接入](http-events.md#补发工作流树中的子-run-状态)

**A2A Webhook 多宿主接管（框架对齐源码）。** 可选 PostgreSQL 投递存储协调同一订阅的发送和确认。连接失联后由其他宿主按同一待发消息和投递键恢复，三个模式沿用原 Run 权威及各自的游标。[接入](http-events.md#用-postgresql-在多个宿主间分担投递)

**A2A Webhook 本机宿主生命周期（框架对齐源码）。** `LocalA2AService` 可显式管理投递启停，关停等待已开始的投递。关闭等待被取消时清理继续，重开保留待发回执。[接入](http-events.md#由本机-a2a-服务管理投递)

**内置 A2A 1.0 JSON-RPC 客户端（框架对齐源码）。** `A2AClient` 可显式选择
1.0，用同一 SDK 提交、续读流、接续 Context、回复原 Task、查询历史、
分页和取消。通过 RELF 服务与官方 Python SDK 1.4.0 独立服务的回环
验证。原 0.3 客户端及托管工具回执契约沿用原入口。
[接入](http-events.md#use-the-built-in-10-client) · [验收](../architecture/reviews/2026-12-03-a2a-native-client.md)

**A2A 1.0 Task 问答历史（框架对齐源码）。** Local、scoped Temporal 与
public deployment Session 从原 Run 投影用户消息、同 Task 的问题和已接纳回复。查询、列表和提交使用
同一视图，按最近消息条数及响应字节限制返回。拒绝的回复、子 Run 内容和
模型内部消息不进入公开历史。公开部署模式已验证跨 Worker 原 Task 恢复、
同 Context 新 Turn、列表与 History 回放。
[接入](http-events.md#read-a-native-a2a-tasks-question-and-reply-history) · [验收](../architecture/reviews/2026-12-03-a2a-task-history.md)

**A2A 1.0 原生 Task 澄清（框架对齐源码）。** Local 和 scoped Temporal
以原 Run 接受单一同 Task 待答问题。标准 `status.message` 和 SSE
展示问题，可只用 `taskId` 回复。Inbox 固定首次接纳的原问题；回复重试
保持原目标。SQLite 和 PostgreSQL 都提供按 Scope 读取原入箱记录。
[接入](http-events.md#answer-a-native-a2a-task-question) · [验收](../architecture/reviews/2026-12-03-a2a-native-input.md)

**A2A 1.0 多轮 Context（框架对齐源码）。** Local 和 scoped Temporal 可用
`contextId` 在原 Session 内接纳下一 Turn，保留原占用、作用域和去重逻辑。
查询、列表和流式提交可返回有界的原用户消息与已确认答复。
[接入](http-events.md#continue-a-native-a2a-context) · [验收](../architecture/reviews/2026-12-03-a2a-context.md)

**Temporal A2A 1.0 任务发现（框架对齐源码）。** scoped 和公共部署的
独立根 Run 通过原 Registry 发现，状态与排序时点从原 Workflow 查询。
详情仅加载当前页与预读项。本机验收覆盖 scoped 双身份分页和公共部署
双宿主重连。[接入](http-events.md#list-native-a2a-tasks) · [验收](../architecture/reviews/2026-12-03-temporal-task-list.md)

**A2A 1.0 任务发现（框架对齐源码）。** Local／SQLite 可显式启用
`ListTasks`，在已认证 Scope 内按最近提交的状态修订分页，支持状态、上下文、
时间过滤及可选产物。
[接入](http-events.md#list-native-a2a-tasks) · [验收](../architecture/reviews/2026-12-03-a2a-task-list.md)

**A2A 1.0 JSON-RPC 核心操作（框架对齐源码）。** 显式开启后，官方 Python
SDK 通过 1.0 Agent Card 选用原生提交、读取、取消和 Task 流。0.3 与 1.0 共用原
Scope、Inbox 和执行权威。其他传输按能力清单继续验收。
[接入](http-events.md#use-native-a2a-10-json-rpc) · [验收](../architecture/reviews/2026-12-03-a2a-native-jsonrpc.md)

**A2A 1.0 HTTP+JSON 核心操作（框架对齐源码）。** 同源 REST 可显式开启，
支持提交、查询、分页、取消、流式提交和续订。官方 Python SDK 1.4.0
使用 REST 与 Local 互操作。公共 Temporal／PostgreSQL 场景覆盖 HTTP
宿主重启后的原审批、产物和游标。安装后 starter 可用 `serve --rest` 开启。
内置客户端可显式选择 `transport="rest"`，可通过独立官方服务提交并观察任务，
也可用原 Task ID 重连。受管委派的消息回执扩展沿用 JSON-RPC。
[服务端接入](http-events.md#通过-httpjson-提供-a2a-10) · [客户端接入](http-events.md#使用内置-httpjson-客户端)

**A2A 0.3.0 标准 Task 流（框架对齐源码）。** 显式开启后，`message/stream`
和 `tasks/resubscribe` 使用原 Task、Scope 和写入回执，支持 Task 状态、已完成产物与
连接续接。官方 Python SDK 0.3.26 和 1.4.0 已通过本地 0.3 JSON-RPC
互操作测试，包含流打开前的类型化错误。 [接入](http-events.md#use-standard-a2a-task-streaming) · [实现验收](../architecture/reviews/2026-12-03-a2a-task-streaming.md) · [客户端验收](../architecture/reviews/2026-12-03-a2a-official-interoperability.md)

**公共 Coding Session Turn 绝对期限（框架对齐源码）。** 公共协议 4 的原绑定可保存 `deadline_at`。Registry／Coordinator 固定原 Turn 和回执，原生停止与未知效果继续约束会话和根额度。 [用法](temporal-sessions.md#为-turn-设置绝对业务期限) · [验收](../architecture/reviews/2026-12-03-temporal-coding-session-deadlines.md)

**公共 Coding Run 绝对期限（框架对齐源码）。** 公共协议 3 的独立 Agent、顺序 Workflow 和绑定协议 23 的编排可固定 `deadline_at`。原 Registry、父子身份和停止证据继续管理在途调用及未知效果。 [用法](temporal-deployment-coding.md#为公共-coding-run-设置绝对期限) · [验收](../architecture/reviews/2026-12-03-temporal-public-coding-deadlines.md)

**scoped Coding 树绝对期限（框架对齐源码）。** 图、Team、动态 DAG 和递归成员共享原有效截止时间。原 Registry、父子身份和物理停止证据继续约束已启动的工作。 [用法](temporal-coding-orchestration.md#为-scoped-coding-树设置绝对期限) · [验收](../architecture/reviews/2026-12-03-temporal-coding-tree-deadlines.md)

**scoped 独立 Coding Run 绝对期限（框架对齐源码）。** 独立 Agent 和顺序 Workflow 接受 `deadline_at`。截止时间、Action 及回执归原 History，只有原生围栏及实际结束证据才能完成停止。 [用法](temporal-coding.md#为-scoped-coding-run-设置绝对期限) · [验收](../architecture/reviews/2026-12-03-temporal-coding-deadlines.md)

**公共部署 Session Turn 绝对期限（框架对齐源码）。** 协议 4 的非 Coding 原生、顺序、图、Team 和 DAG Turn 接受 `deadline_at`。Registry 与 Coordinator 固定原截止时间及 Turn，实际处理器、后代效果和退休证据结算后才释放会话。 [用法](temporal-sessions.md#为-turn-设置绝对业务期限) · [验收](../architecture/reviews/2026-12-03-temporal-public-session-deadlines.md)

**普通公共部署 Run 绝对期限（框架对齐源码）。** 原生、顺序、图、Team 和 DAG 的独立 Run 接受 `deadline_at`。原 Registry 固定期限和回执，真实处理器与效果结算后才退休。 [用法](deployment-admission.md#公共部署-run-的绝对期限) · [验收](../architecture/reviews/2026-12-03-temporal-public-deadlines.md)

**Temporal scoped 复合 Session Turn 绝对期限（框架对齐源码）。** 图、Team 和动态 DAG Session 接受 `deadline_at`。原后代继承截止时间，实际执行和效果结算继续约束会话占用。旧 Update 的回执和回放语义保留。 [用法](temporal-sessions.md#为-turn-设置绝对业务期限) · [验收](../architecture/reviews/2026-12-03-temporal-composite-session-deadlines.md)

**Temporal scoped 复合 Run 期限（框架对齐源码）。** 图、Team 和动态 DAG 可通过原 Facade 固定 `deadline_at`。原子 Run 继承有效期限和父执行身份，跨 Worker 保留原停止及预算证据。 [用法](temporal-agent-api.md#set-an-absolute-business-deadline) · [验收](../architecture/reviews/2026-12-03-temporal-composite-deadlines.md)

**Temporal scoped Session Turn 绝对期限（框架对齐源码）。** 原生 Agent 和顺序 Workflow Session 接受 `deadline_at`。原接纳与原子 Run 使用同一截止时间，会话占用按原静默证据结算。 [用法](temporal-sessions.md#为-turn-设置绝对业务期限) · [验收](../architecture/reviews/2026-12-03-temporal-session-deadlines.md)

**Temporal scoped Run 绝对期限（框架对齐源码）。** 原生 Agent 与顺序 Workflow 可通过 Facade 指定 `deadline_at`。绝对时间计入原命令，Worker 用原 History 计时和恢复。 [用法](temporal-agent-api.md#set-an-absolute-business-deadline) · [验收](../architecture/reviews/2026-12-03-temporal-absolute-deadlines.md)

**Local Session Turn 业务期限（框架对齐源码）。** 会话提交可固定 `deadline_at`，重试复用原命令和有效期限。到期后原 Run 负责取消及结算，实际工作结束前继续占用会话。 [用法](session-api.md#set-a-business-deadline-for-a-turn) · [验收](../architecture/reviews/2026-12-03-local-session-deadlines.md)

**A2A 动态计划读取与修订（框架对齐源码）。** 宿主可独立开启两项入口，客户端使用原 Task、Scope 与已采纳修订。Local 与 Temporal 返回原权威回执，响应丢失后可用原命令重试。 [用法](http-run-controls.md#inspect-and-patch-an-adopted-dynamic-dag) · [验收](../architecture/reviews/2026-12-03-a2a-plan-controls.md)

**动态 DAG 人工停点与计划修改（框架对齐源码）。** 单节点成员使用原 Workflow 声明，`AgentRun.patch_plan()` 复用原修订校验和回执，保留已派发的问题。 [用法](dynamic-dag.md#在动态-dag-中接收人工回答并修订计划) · [验收](../architecture/reviews/2026-12-03-dynamic-human-workflow.md)

**静态图人工输入节点（框架对齐源码）。** Local 与显式启用的 Temporal 使用原问题授权、答复 Schema 和 Run 回执，答案可直接传给下游节点。 [用法](user-input.md#在静态图中直接等待人工输入) · [验收](../architecture/reviews/2026-12-03-workflow-human-input-node.md)

**Local 模型原生历史的检查点分支（框架对齐源码）。** 同库 SQLite 静态图和动态 DAG 复用原审批、固定模型历史前缀和分支独立写入，首次成功接纳激活 Schema 17。 [使用](session-api.md#从-local-session-turn-的检查点建立分支) · [验收](../architecture/reviews/2026-12-03-local-native-session-checkpoint-forks.md)

**Temporal 模型原生历史的检查点分支（框架对齐源码）。** 分支续接源 Turn 入场时已发布的完整工具调用、回执及模型续接内容，按成员路径及 Provider 身份匹配。分支新往返进入独立历史流。 [使用](session-api.md#从模型原生历史创建-temporal-分支) · [验收](../architecture/reviews/2026-12-03-native-temporal-session-checkpoint-forks.md)

**Temporal 成员私有会话的检查点分支（框架对齐源码）。** 源子 Run 已采纳的有界私有页面随分支保留。Context 按成员路径和存储绑定隔离页面，目标写入保持独立版本校验。 [使用](session-api.md#从外置根会话建立-temporal-分支) · [验收](../architecture/reviews/2026-12-03-member-temporal-session-checkpoint-forks.md)

**外置根会话的 Temporal 检查点分支（框架对齐源码）。** 分支从原 History 继承已采纳的有界根页面，后续 Turn 保留该上下文并使用自己的存储 CAS 和写入回执。 [使用](session-api.md#从外置根会话建立-temporal-分支) · [验收](../architecture/reviews/2026-12-03-external-temporal-session-checkpoint-forks.md)

**公共 Temporal Session Turn 检查点分支（框架对齐源码）。** 非 Coding 的 Registry 4 History 会话可在原静态图或动态 DAG Turn 退役后分支，容量不足可用原命令和回执恢复。 [使用](session-api.md#从公共-temporal-session-turn-建立分支) · [验收](../architecture/reviews/2026-12-03-public-temporal-session-checkpoint-forks.md)

**Scoped Temporal Session Turn 检查点分支（框架对齐源码）。** History 托管的静态图和动态 DAG 可复用源 Turn 的会话快照及节点结果，在新 Session 中启动分支并恢复原审批。[使用](session-api.md#从-scoped-temporal-session-turn-建立分支) · [验收](../architecture/reviews/2026-12-03-scoped-temporal-session-checkpoint-forks.md)

**Local Session Turn 检查点分支（框架对齐源码）。** 同库 SQLite 会话的已结算静态图与动态 DAG 可从节点检查点建立新 Session，继承原 Turn 之前已确认的会话回复。新 Session 的首个 Turn 复用节点值，并独立处理下游审批。 [使用](session-api.md#从-local-session-turn-的检查点建立分支) · [验收](../architecture/reviews/2026-12-03-local-session-checkpoint-forks.md)

**公共部署检查点分支（框架对齐源码）。** 普通公共部署协议 2 与 Coding composition 协议 3 支持独立静态图和动态 DAG 分支。分支提交回执、根容量与退休由各自原 Registry 管理。 [使用](deployment-admission.md#从检查点启动公共部署分支) · [Coding 验收](../architecture/reviews/2026-12-02-coding-checkpoint-forks.md)

**动态 DAG 检查点分支（框架对齐源码）。** `fork_from_checkpoint(node_id, plan_revision=...)` 支持 Local 和 scoped Temporal 保留的当前及退役 DAG 版本。两侧分别从原执行存储与 History 取得证据，新分支由对应调度器推进。 [使用](dynamic-dag.md#从历史计划启动独立分支) · [验收](../architecture/reviews/2026-12-02-temporal-dag-forks.md)

**静态图检查点分支（框架对齐源码）。** `AgentRun.fork_from_checkpoint()` 从已结算的 Local 或 scoped Temporal 静态图启动独立分支。分支沿用原计划和已采纳值，拥有独立回执、预算和审批。Temporal 分支从源 Workflow 复核采用证据，并记录在新 History。 [使用](static-workflows.md#在-local-和-temporal-从检查点启动独立-run) · [Temporal 验收](../architecture/reviews/2026-12-02-temporal-graph-checkpoint-forks.md)

**A2A 订单审批示例（框架对齐源码）。** `relf init --template a2a` 的可选审批模式可在本机提交订单、查看节点检查点、重启服务和重复提交原审批。使用原 Run 和效果回执，以独立 SQLite 台账核对写入次数。 [使用](remote-handoff.md#试跑可恢复的订单审批)

**A2A 节点采纳检查点（框架对齐源码）。** 可选 HTTP 接口按原 Run、节点和计划修订号读取 Local 或 Temporal 已采纳的证据，沿用宿主 Scope 认证和响应大小限制。 [使用](http-run-controls.md#read-the-checkpoint-for-a-node-adoption)

**静态图节点采纳检查点（框架对齐源码）。** 同一 SDK 入口覆盖 Local 串行与并行图、远程 Session 发布意图和 Temporal 图。查询省略计划修订号，保留原内联／子 Run 身份。 [使用](static-workflows.md#读取节点当时的状态) · [验收](../architecture/reviews/2026-12-02-static-node-checkpoints.md)

**动态 DAG 节点采纳检查点（框架对齐源码）。** 通过 `AgentRun.node_checkpoint()` 可从原节点事件的版本及节点身份定位已采纳进度和共享状态。SQLite 与 Temporal 使用各自原提交，重连时读回固定证据。 [使用](dynamic-dag.md#从节点事件读取采纳检查点) · [验收](../architecture/reviews/2026-12-02-workflow-node-checkpoints.md)

**动态 DAG 状态检查点（框架对齐源码）。** `AgentRun.plan_checkpoint()` 读取补丁或重规划前的节点进度、结果摘要和已采纳共享状态。Local 从原事务保存，Temporal 从原 History 重建。 [使用](dynamic-dag.md#查看共享状态检查点) · [验收](../architecture/reviews/2026-12-02-workflow-plan-checkpoints.md)

**动态 DAG 版本观察（框架对齐源码）。** `AgentRun.plan_revision()` 可读取 Local 与 Temporal 的原采纳版本、拓扑和摘要。审批重连后可比对原计划及后续改动。 [使用](dynamic-dag.md#查看已采纳的计划版本) · [验收](../architecture/reviews/2026-12-02-workflow-plan-revisions.md)

**组合 Workflow 节点目录（框架对齐源码）。** SDK 的 `NodeExecutorRegistry.combine()` 和 Profile 的 `workflow_executors/bundle` 可混合默认和自定义节点。保留原注册身份、审批和发布策略，装配器处理资源生命周期。 [接入](managed-async-nodes.md#组合多个节点工厂) · [验收](../architecture/reviews/2026-12-02-workflow-node-bundle.md)

**受管理 Knowledge 检索节点（框架对齐源码）。** SDK 和 Profile 可直接注册只读检索节点，在 Local 和 Temporal 用原节点 Action 发布已校验的版本化引用。 [接入](managed-async-nodes.md#直接使用-knowledge-检索节点) · [验收](../architecture/reviews/2026-12-02-workflow-retrieval-node.md)

**A2A 编排进度读取（框架对齐源码）。** 宿主显式开启后，`A2AClient.get_workflow_progress()` 读取原 Scope 下的静态图与动态 DAG。使用 Local 或 Temporal 的紧凑视图及现有响应限额和脱敏审计。[接入](http-run-controls.md#read-workflow-progress) · [验收](../architecture/reviews/2026-12-02-a2a-workflow-progress.md)

**紧凑编排进度读取（框架对齐源码）。** `workflow_progress()` 使用原 Local 事务或 Temporal 单次只读查询读取节点元数据。旧 Worker 保留兼容读取。[验收](../architecture/reviews/2026-12-02-compact-workflow-progress.md)

**可续读节点事件（框架对齐源码）。** Local 和 Temporal 的静态图／动态 DAG 在原 SDK 事件流中展示节点调度、结果采纳、已确认失败路由和跳过。图成员沿原运行树路径展示。[使用](agent-stream-updates.md#读取静态图和动态-dag-的节点事件) · [验收](../architecture/reviews/2026-12-02-workflow-node-events.md)

**编排进度视图（框架对齐源码）。** Local 与 Temporal 的 `AgentRun.workflow_progress()` 提供统一的静态图／已采纳动态 DAG 节点状态、成功数门槛选定的依赖和原托管 Run ID。 [使用](static-workflows.md#重连后查看图节点进度) · [验收](../architecture/reviews/2026-12-02-workflow-progress.md)

**恢复后的父级完成验证（框架对齐源码）。** Local 和 Temporal 可验证采用备用分支或达到成功数门槛后的 Team 成员图和动态 DAG。父级读取已采纳结果及原工具回执，验证规则仍可要求特定节点提供证据。 [使用](parent-completion.md#从备用分支恢复后验证结果) · [验收](../architecture/reviews/2026-12-02-recovered-parent-evidence.md)

**图节点输出 Schema 失败路由（框架对齐源码）。** Local 和 Temporal 对静态图、动态 DAG 的可替代只读节点采用一致结果校验。备用分支可读取原失败，成功数门槛只统计校验通过的结果。 [验收](../architecture/reviews/2026-12-02-routed-node-output.md)

**普通 Tool 图的 Session 与部署准入（框架对齐源码）。** 直接 Tool 节点可使用 History 会话、外置会话树及原公共部署准入。同一 Turn 的审批、去重和结果发布沿原执行权威。 [接入](temporal-managed-nodes.md#在-session-中运行普通工具) · [验收](../architecture/reviews/2026-12-02-direct-tool-sessions.md)

**普通 Tool 图节点（框架对齐源码）。** Local 和 Temporal 可使用同一 ToolRegistry 与图定义。Temporal 显式启用后经过原审批、默认参数、效果核验及输出发布。 [使用](temporal-managed-nodes.md#直接运行普通工具节点) · [验收](../architecture/reviews/2026-12-02-direct-graph-tools.md)

**受管理节点和父级验证的工具结果发布（框架对齐源码）。** Local／Temporal 共用固定发布策略。节点原回执与工作流结果分别校验，父级按子模型实际收到的工具内容取证。[接入](managed-async-nodes.md#发布给后继节点的结果) · [验收](../architecture/reviews/2026-12-02-managed-node-publication.md)

**工具输出发布（框架对齐源码）。** 普通工具可配置固定 Schema 和字段投影。Local／Temporal Agent 使用发布结果，原 Action 与效果回执保留。Local 图的普通 Tool 节点同样使用发布结果。[接入](harness-guards.md#工具输出发布策略) · [验收](../architecture/reviews/2026-12-02-tool-output-policy.md)

**按工具校验实际入参（框架对齐源码）。** Local／Temporal 可对登记的普通 Tool 配置版本化同步规则，校验默认值解析后的请求，沿原审批和派发路径使用。[使用](harness-guards.md#工具入参校验)

**统一候选（2026-12-01）。** SDK `0.1.0a8+unified.20261201.1` 包含开发分支编排与工具能力、Temporal 会话和回放维护、十批交互与 Coding 及资料助手审批预览修复。准确制品及本批验证状态见[当前交付](current-delivery.md)。

**专家派发前审批（框架对齐源码）。** 可选 `SpecialistApproval` 包装单个专家，批准前保持原专家未启动，拒绝结果由主管按原函数调用 ID 接收。Local／Temporal 复用图与审批 Action。[使用](orchestration.md#在专家启动前审批) · [验收](../architecture/reviews/2026-12-02-specialist-approval.md)

**专家流式交互（框架对齐源码）。** 运行树展示主 Agent 原生模型增量、专家工具进度，并可在已提交事件排空后返回原待操作目标。本地 SDK 和 A2A 可按游标续读。[使用](orchestration.md#跟读主-agent-与专家的进度) · [验收记录](../architecture/reviews/2026-12-02-agent-tool-stream-interaction.md)

**主 Agent 调用专家（框架对齐源码）。** `AgentToolTeam` 和 `AgentToolModelProvider` 支持原生函数选择、参数 Schema、并行专家子 Run 及主 Agent 汇总答复。直接 SDK 与 Local／Temporal Profile 使用同一组合。[接入](orchestration.md#让主-agent-调用专家) · [验收记录](../architecture/reviews/2026-12-02-agent-tool-team.md)

**A2A 人工交互与 Plan 恢复（框架对齐源码）。** 根 Task 可一次发现问题、审批和核验目标，回复使用原所有者与可选状态修订。Temporal 顺序 Plan 的默认结果为最后一步，已执行历史保留原结果。[使用](http-run-controls.md#discover-human-controls-across-a-run-tree) · [验收记录](../architecture/reviews/2026-12-02-a2a-interaction.md)

**A2A 运行树事件（框架对齐源码）。** Local／Temporal 原 Run 树可经可选 HTTP 扩展分页、持续读取并按逐 Run 游标重连。已验证真实回环 HTTP、SQLite 重开、Worker 替换和原 History 回放。源码与隔离 wheel 各通过同组 134 项。跨宿主服务矩阵独立验收。[读法与配置](http-events.md#follow-a-managed-run-tree) · [验收记录](../architecture/reviews/2026-12-02-a2a-run-tree-events.md)

**Temporal DAG 默认完成结果（框架对齐源码）。** 新执行采用和 Local 相同的 DAG 输出绑定，并在进入验证时固定候选。旧完成记录按 History 标记回放。[结果与修订](dynamic-dag.md#默认完成结果与修订) · [验收记录](../architecture/reviews/2026-12-02-temporal-dag-result-binding.md)

**组合条件（框架对齐源码）。** 静态图、动态 DAG 和有界循环可显式声明嵌套的 `BranchGroup`。引擎从原输入和已采纳结果顺序求值。[分支配置](static-workflows.md#组合分支条件) · [验收记录](../architecture/reviews/2026-12-02-compound-workflow-conditions.md)

**人工输入成员（框架对齐源码）。** `UserInputProvider` 可在普通 Agent、Team、静态图和动态 DAG 中等待原持久回复。Local／Temporal 复用原输入 Action、Schema 和命令回执。[组件接入](user-input.md#无需模型的人工输入成员) · [验收记录](../architecture/reviews/2026-12-02-human-input-member.md)

**Claude 思考续接（框架对齐源码）。** `anthropic-thinking` 通过原模型续接保存 Claude 的签名和 redacted 块。Local 与 Temporal 可在原审批后恢复。真实在线型号和任务质量待验收。[适配与配置](model-adapters.md#claude-自适应思考和工具续接) · [验收记录](../architecture/reviews/2026-12-02-anthropic-thinking.md)

**按 ID 更新共享状态（框架对齐源码）。** 静态图、动态 DAG 和 Team 可选用 `GraphState` 的 `merge_by_id` 保存有序记录，支持新增、整条更新及显式移除。Local 和 Temporal 从原节点结果重建快照。示例与部署顺序见[共享状态指南](static-workflows.md#按-id-合并记录)。 源码与隔离安装各通过同组 128 项，两版 Temporal SDK 共同回放 94 份 History。[验收记录](../architecture/reviews/2026-12-02-keyed-graph-state.md)

**调用观测（框架对齐源码）。** Local 和 Temporal 可由宿主注入 OpenTelemetry，为实际业务模型、工具调用及核验记录耗时和调用结果，并关联脱敏后的 Run／Action／attempt。原持久事件和效果回执继续负责恢复。本机真实 Temporal 1.32.0 服务与 Python SDK 1.37.0 下，源码和隔离安装的同组 113 项均通过，包含 Worker 替换、审批恢复和 History 重放。另有 3 份原 History 在隔离安装中回放通过。装配与覆盖范围见[观测指南](middleware-and-events.md#trace-live-invocations-with-opentelemetry)。

**Run 追踪传播（框架对齐源码）。** 通过 `propagate_runs=True`，Local 可在 SQLite 重开后沿用原 trace，Temporal 可在 Client、Worker、子 Workflow 之间传递 W3C `traceparent`。本机 Temporal 1.32.0／Python SDK 1.37.0 下，源码 179 项和隔离安装 180 项全部通过，包含跨 Worker 审批恢复、Team 子 Run 与客户端和两个 Worker 独立进程的验证。SDK 1.34.0 的原生 Run／Team 子 Run 两项专项也通过。首轮的三项父子取消回放失败及上一轮包复现记录保留。同一份 History 使用 SDK 默认 `ReplayNamespace` 可重现 `TimerCanceled`，传入原 namespace 后两版 SDK 均通过。修订夹具的回放参数后按原断言复验。另 3 份原 DAG History 回放通过，Local 引擎与编排补充回归在源码和隔离安装中各通过 133 项。[装配与边界](middleware-and-events.md#follow-traces-across-approval-and-recovery)

**运行指标（框架对齐源码）。** `OpenTelemetryMetrics` 可独立配置，覆盖 Local／Temporal 的真实模型、工具和核验调用次数、耗时和结果，以及提供方报告的 token 和 SDK 等待结果。人工审批暂停、观察超时、观察取消与实际调用分别计量。本机 Temporal 1.32.0／Python SDK 1.37.0 的源码及隔离安装同组各 183 项通过，另有各 159 项离线回归和 SDK 1.34.0 四项指标测试通过。首轮 Temporal 客户端漏记等待指标的失败记录保留，统一入口后复验通过。旧 History 三份回放通过，基础导入无需 OpenTelemetry。[装配和指标契约](middleware-and-events.md#export-runtime-metrics)

**Run 耗时与根准入容量（框架对齐源码）。** Local 随 SQLite 原状态保存时间戳，Temporal 由原 Workflow 时钟与 History 恢复。可按显式 RunRef 样本读取状态和端到端耗时，并查询当前 Scope 的根准入占用。源码与隔离安装同组各 189 项真实服务相关回归及各 253 项离线回归通过，Temporal SDK 1.34.0 的四项生命周期专项通过，另有六份原 History 校验并回放通过。早期 SQLite 记录的缺失时间保持未知，新旧 SDK 的回执恢复通过。首轮 SQLite 原对象保存、消息压缩白名单及隔离文档夹具失败记录保留。[使用与口径](middleware-and-events.md#sample-run-timing-and-admission-capacity)

**有序模型切换（框架对齐源码）。** `FallbackModelProvider` 支持显式顺序、共同能力预检、SDK 与 Profile 装配及拒绝前的流式切换。标准 HTTPX 连接前故障或 HTTP 429 可尝试备选，原 Action 继续采纳结果和管理工具审批。源码与隔离安装同组各 738 项离线、144 项真实 Temporal 相关测试和另 2 项原响应拒绝测试通过。隔离包另通过本机真实 SSE 限流及部分输出负向验证、文档 Profile 装配与三份原 History 回放。首轮配置夹具及流关闭边界失败记录保留；调整后原用例复验通过。直接 HTTP Provider 身份一致，已固定到旧入口指纹的包装依赖其历史包。[配置和边界](model-adapters.md#按固定顺序切换模型)

**请求能力路由（框架对齐源码）。** `ModelRouter` 按工具、图片与请求字节筛选无状态 Provider，支持 SDK 可替换策略和 Local／Temporal Profile。选中路由可复用有序主备切换，最终采用的路由名随原模型回执保存。源码和隔离 wheel 各通过 738 项离线回归及同一组 179 项真实 Temporal 相关测试，实际服务组覆盖两项离线时跳过的模型回执测试。隔离安装另验证文档装配、流取消和三份原 DAG History 回放。比对确认原有序切换身份一致，两批冻结制品的 SHA-256 均核验通过。本批使用模拟模型响应，真实厂商组合及语义、负载路由仍待独立验收。[配置与边界](model-adapters.md#按请求能力选择模型)

**有界模型重试（框架对齐源码）。** `RetryModelProvider` 可显式启用，在已确认拒绝后按固定间隔重发原请求。Local 和 Temporal 分别查验原 Run 和 Workflow 后再重试，原 Action 负责回执与恢复。源码和隔离 wheel 各通过 738 项离线回归及同组 257 项本机 Temporal 相关测试（SDK 1.37.0），同一个 wheel 在 SDK 1.35.0 下通过 16 项重试测试，包含审批恢复和退避取消。两版 SDK 回放同一组 3 份原 DAG History 通过。隔离安装还验证了本机 HTTP SSE 的 429 和部分输出、SDK 和 Profile 装配。中间版本的 Local 取消后二次发送和 Temporal 旧请求缺少作用域记录保留。最终实现保留原路由和有序切换组件指纹，旧 Coding Release 需匹配其固定源码和 Worker。已校验两批原制品，真实厂商限流组合仍待验证。[装配和范围](model-adapters.md#对同一模型做有界重试)

**框架对齐审查修订（.91 候选）。** Local 并行审批拒绝保留待答写入的原效果义务，SQLite
按规范 JSON 匹配同参数写入。Temporal 表单区分首轮准入、实际处理结束和业务核验。
运行树按交付推进游标，并在执行结清及末次扫描后确认结束。SDK 与资料助手从同一份源码
构建配套制品。发布边界见[当前交付](https://github.com/RalfNick/relf-agent/blob/3ead6ec67c279162ced61928411e4d87c5d0f1c2/docs/current-delivery.md#框架对齐本机试用)。

**MCP 2026-07-28 Temporal 受管理表单（框架对齐源码）。** 默认 Tool Activity 和 PostgreSQL EffectJournal 下原生等待、答复和续传。每轮由原 History 准入，保留 Action 和写入效果键。Worker 替换、取消及响应丢失纳入专项验证。[接入](mcp-http.md#在-temporal-run-等待-mcp-表单)

**MCP 2026-07-28 Local 受管理表单（框架对齐源码）。** Agent 和 Workflow 的受管理 HTTP 工具可在原 Action 上等待输入。跨重启复用原审批、效果键及预算预留，丢失续传响应进入核验。SQLite 对同参数的在途写入继续提供保护。[接入](mcp-http.md#在-local-run-等待-mcp-表单)

**MCP 2026-07-28 HTTP 单轮表单续传（框架对齐源码）。** 受信宿主可持久化表单检查点并在替换客户端续传一轮。恢复前会核对原 Scope、Action、参数、工具与策略。服务端状态可验证是跨服务端实例的前提。宿主负责提交准入和未知结果，Local 和 Temporal 另有受管理工具模式。[接入](mcp-http.md#由宿主保存表单并续传)

**MCP 2026-07-28 宿主表单补输入（框架对齐源码）。** HTTP 和 stdio 可用版本化宿主回调，为工具、资源与提示模板提供受限的表单往返。原参数、审批、效果键和取消责任仍由原执行管线管理。需要耐久挂起时，HTTP 工具可使用受管理模式。[接入](mcp-http.md#接管服务端表单补输入)

**MCP 2026-07-28 目录与资源订阅（框架对齐源码）。** HTTP 和 stdio 支持
按原订阅 ID 核对已确认的工具、提示、资源目录和指定 URI 的更新。
退出上下文或关闭 Transport 时释放原流或子进程。目录变化可供下次发现，
正在执行的任务保留原工具版本。[接入](mcp-http.md#订阅工具与资源目录变更)

**MCP 2026-07-28 stdio 与声明装配（框架对齐源码）。** SDK 和 Profile 可为
POSIX 子进程使用新版协议。装配固定版本、工具描述、环境变量引用和宿主策略。
取消关联原请求 ID，关闭等待实际工作进程退出，写入继续沿用原 Action 的回执与核验。
[接入](managed-tools.md#用-profile-接入-mcp-stdio)

**MCP 2026-07-28 Streamable HTTP（框架对齐源码）。** SDK 和 Profile 可显式使用逐请求版本与能力声明。原工具描述固定、资源／提示读取、JSON／SSE 和已关联进度持续可用。参数路由头从固定 Schema 提取，连接中断沿原写效果恢复契约处理。[接入](mcp-http.md#连接-mcp-2026-07-28-服务)

**MCP HTTP 响应续接（框架对齐源码）。** 可显式启用同会话 GET 续接。原 SSE 提前结束时，传输检查事件游标并遵守服务端指定的等待时间，每条原 RPC 最多续接一次。取消、错误游标或回执仍未知沿原执行契约处理。源码和隔离 wheel 在本机 Temporal 1.32.0／SDK 1.37.0 及 PostgreSQL 环境中各通过同组 240 项。包括 SQLite 重开批准后的单次写入、Temporal Worker 替换后的单次写入与回执续接，以及 GET 失败后保留未知效果和外部核验。两项 Temporal 写恢复用例在同一 wheel 的 SDK 1.35.0 下复验通过。原默认工具源身份、两批原制品和三份旧 DAG History 均已核验。跨操作持久会话和外部服务兼容矩阵仍待验证或扩展。[接入指南](mcp-http.md#续接中断的-post-响应流)

**MCP HTTP 会话复用（框架对齐源码）。** Local 和 Temporal 可显式启用同一可信 Scope 内的跨调用 Session 复用，并与 GET 续接组合。实际线程串行占用会话，每次调用前复核工具声明。失效时退役会话，新的独立操作才协商新会话。源码和隔离 wheel 在本机 Temporal 1.32.0／SDK 1.37.0 与 PostgreSQL 下各通过同组 248 项，覆盖远端状态保留、Scope 失配、取消排队、关闭等待重试、SQLite 审批重开和 Worker 替换。隔离 wheel 的 Worker 替换专项在 SDK 1.35.0 下也通过。默认模式与单纯启用 GET 续接的旧工具源身份一致，两批原制品校验通过，三份旧 DAG History 回放通过。跨进程会话继续作为独立能力。[接入指南](mcp-http.md#在发现和多次调用之间复用会话)

**MCP HTTP 服务间 OAuth（框架对齐源码）。** Local 与 Temporal 可通过固定 HTTPS 端点使用预注册的 OAuth Client Credentials，支持可信 Scope、环境变量密钥、并发令牌获取、内存过期和失效处理。收到 401 时结束原操作，后续独立操作可重新鉴权。源码与隔离 wheel 在本机 HTTPS、Temporal 1.32.0／SDK 1.37.0 和 PostgreSQL 下各通过同组 266 项，覆盖真实 TLS、SQLite 重开审批、Worker 替换及同会话 GET 取回原写响应。同一 wheel 的 OAuth 写恢复专项在 SDK 1.35.0 通过。初次 MockTransport 夹具使用已消费的响应体，调整为流式夹具后原断言通过。原 MCP 身份、两批冻结制品和三份旧 DAG History 均已核验。旧 Coding Release 继续使用匹配的原制品与 Worker。外部授权服务矩阵、交互授权和服务发现继续开放。[配置与边界](mcp-http.md#服务间-oauth-鉴权)

**多来源工具组合（框架对齐源码）。** SDK 的 `ToolRegistry.combine` 和 Local／Temporal Profile 的 `tools/bundle` 可组合原 Python、MCP、HTTP、CLI 及自定义登记。同步和异步来源沿原 Builder 装配，重复名称拒绝，保留原 Schema、处理器、审批、效果核验与关闭顺序。源码和隔离 wheel 在本机 HTTP、MCP、Temporal 1.32.0／SDK 1.37.0 与 PostgreSQL 下各通过同组 235 项。混合 Agent 的 SQLite 重开和 Worker 替换均保留原读回执，批准后只发送一次业务写入。同一 wheel 在 SDK 1.35.0 下通过 Worker 替换专项。原模型包装与 MCP 身份一致，三份旧 DAG History 回放通过，两批原制品校验通过。受管理 Codex 保留独立 Profile 契约。[装配示例](managed-tools.md#在一个-profile-组合多个工具来源)

**按请求筛选工具（框架对齐源码）。** SDK 的 `LexicalToolSelectionHarness` 和 Profile 的 `lexical-tools` 从原 Agent 授权中按最近用户消息排序，提供有限工具描述。Local、Temporal 模型 Activity 和原 History 按已保存的准备请求检查实际提供的工具，保留被拒绝的模型回执。源码和隔离 wheel 在本机 Temporal 1.32.0／SDK 1.37.0 与 PostgreSQL 下各通过同组 337 项，覆盖 Provider 改写输入、纯历史证据、审批恢复和原生续接。同一 wheel 在 SDK 1.35.0 下通过原生续接的允许与拒绝专项。默认 Harness 与 Temporal 发布清单一致，三份旧 DAG History 回放通过，两批原制品校验通过。语义工具检索及外部模型的筛选效果继续待验收。[配置](managed-tools.md#按请求减少发送给模型的工具)

**按节点原始任务筛选工具（框架对齐源码）。** `TaskToolSelectionHarness` 和 `task-tools` 可用于 Local 和 Temporal，以当前节点原始任务排序已授权工具。RAG、长期记忆及反馈继续进入模型请求。恢复按原模型回执和实际提供的工具集合检查；已有 `lexical-tools` 运行沿用原配置。[配置与版本迁移](managed-tools.md#按请求减少发送给模型的工具)

**Agent 输入 Schema（框架对齐源码）。** `AgentSpec.input_schema` 在 Local 和 Temporal 的直接提交、Session Turn 和受管理成员派发时校验原业务输入。顺序步骤验证上一步结果，静态图验证绑定后的输入。省略声明时沿用原定义编码。[Agent 输入指南](agent-api.md#validate-agent-input)

**专家写入中断后关闭与重连（框架对齐源码）。** Local Team 保留原子 Run 的待核验效果。原子任务实际停止且仍有可操作的核验控制时，Runtime 可登记根 Run 供重连并关闭。核验前保留原 Action 和额度。[中断对照与复现](agent-tool-comparison.md#专家写入提交后的进程中断)

**按参数豁免工具审批（框架对齐源码）。** Python 工具及声明式 HTTP／CLI／MCP 工具可为原审批固定 `approval_exemption`。当有效参数匹配规则时，Local 及 Temporal 的 Agent／直接 Tool 节点可直接派发。规则和有效参数沿原 Release 与 Action 恢复。[配置与边界](managed-tools.md#按工具参数决定是否审批)

**工具参数纠正（框架对齐源码）。** `AgentSpec.max_argument_corrections` 允许 Local 和 Temporal Agent 在已授权的工具批次参数不符合 Schema 时，请模型限次重新提议。原模型响应仍可审计，整批调用在创建 Action 前停下。新提议使用已有授权、审批、决策上限与预算。默认关闭。[配置与边界](managed-tools.md#工具参数不符合-schema-时重新提议)

**CSV 行级摄取（框架对齐源码）。** `CsvDocumentParser` 和 `CsvRowChunker` 可用于原子摄取。安装后的 `ingest` starter 支持按列名保留单元格，并在查询引用中返回原文档版本及数据行号。SDK 可独立选择解析和分块组件。[使用与边界](document-ingestion.md#摄取并引用-csv-数据行)

**精确查询向量缓存（框架对齐源码）。** 混合检索可显式启用有界内存或 SQLite 缓存，也可注入同步或异步 `EmbeddingCacheStore`。每次仍执行当前索引查询及来源复核。源码与隔离诊断 wheel 在本机 Temporal 1.32.0／SDK 1.37.0 各通过同组 278 项，零跳过，覆盖 SQLite 重开、Worker 替换、重复命令复用原 Run、来源更新后剔除旧命中，以及两份新 History 回放。首轮本机 Temporal 夹具把 `RunSnapshot.result` 写成 `output`，保留 277 通过与 1 失败记录。默认发布清单、索引 namespace 及两批原制品校验一致，三份旧 DAG History 回放通过。跨机器缓存与真实供应商性能仍待验证。[配置与边界](hybrid-retrieval.md#缓存重复查询的向量)

**PostgreSQL pgvector 混合检索（框架对齐源码）。** Local／Temporal 可用 `postgres-pgvector-hybrid` 共用一个 PostgreSQL 数据库和知识存储连接。SDK 可单独注入 `PostgresVectorIndex`。适配器提供限定集合和 Scope 的精确余弦排序、批量事务与维度校验，来源仍按原 `KnowledgeStore` 回读。源码和隔离诊断 wheel 各通过同组 375 项，零跳过，使用 PostgreSQL 16.16／pgvector 0.8.1、Qdrant 1.19.2、Temporal 1.32.0／SDK 1.37.0。覆盖重开、旧索引命中过滤、批量失败回滚、Worker 替换后的重复审批和单次实际调用。首次夹具读取不存在的 Assembly 属性，随后切换 Worker 时改变固定 Profile 的 `initialize`，原 Action 拒绝派发。失败记录保留，最终以独立数据库预配和相同 Worker Release 复验通过。既有 SQLite 混合检索身份、Temporal Release 和两批冻结制品校验一致，三份旧 DAG History 回放通过。大规模性能、远端部署矩阵与真实语义模型效果仍待验收。[配置与边界](remote-data.md#在-postgresql-中使用-pgvector-混合检索)

**轮转审阅（框架对齐源码）。** `RoundRobinTeam` 按声明顺序运行独立子 Run，向成员提供有界的已确认结果窗口，可配置成员以结构化指令提前结束。源码与隔离诊断 wheel 使用本机 Temporal 1.32.0／SDK 1.37.0、PostgreSQL 16.16 和 Qdrant 1.19.2，分别通过同组 238 项测试，零跳过，覆盖 SQLite 重开、Temporal Worker 替换、重复审批原回执、取消、单次工具调用及根与子 Run 回放。初次 Local 夹具使用了不存在的便捷构造方法，改用公开 `Runtime.from_profile` 后复验通过。隔离安装的 Team starter 仅需调整 JSON／TOML 即可完成四轮并重放原命令。原 Team 请求和默认／Handoff Release 对比一致，七份旧 History 回放成功，两批原制品校验一致。按模型选择成员与真实协作质量继续开放。[配置与使用](orchestration.md#按顺序轮转审阅)

**受管理模型选人（框架对齐源码）。** `ModelSelectorTeam` 用已注册的无工具子 Run 提议候选成员或结束，以已采纳的业务结果构建有界窗口。按宿主候选名单校验提议，已完成的选择从原有子 Run 回执恢复。首轮隔离包的回环 Chat Completions 验证发现默认指令缺少 JSON 模式所需的显式说明，失败记录已保留。修正默认指令并补充前置校验用例后，同一回环脚本在隔离安装完成五次模型协议调用，复用原命令回执。最终源码及隔离诊断 wheel 使用本机 Temporal 1.32.0／SDK 1.37.0、PostgreSQL 16.16 和 Qdrant 1.19.2，各通过同组 250 项，零跳过。验证覆盖拒绝名单外提议、SQLite 重开、Worker 替换、重复审批和工具单次执行，以及根和子 Run 回放。原默认／Handoff／轮转 Release 与既有 Team 声明对比一致，七份旧 History 回放成功。真实供应商的选人及任务质量待验收。[配置与使用](orchestration.md#用模型选择下一位成员)

**RELF／LangGraph 本地审批恢复对照。** 固定单个订单写入、共用 SQLite 业务接口，三种恢复配置各重复三轮，共 27 项通过。RELF 与 LangGraph 的回执查询配置在提交后进程退出的场景中各发出一次写请求，LangGraph 幂等回放配置发出两次，三种配置各产生一次业务变更。独立核对错误审批、重复命令及原业务回执。RELF 邻近回归另有 43 项通过。实验范围为固定本地故障窗口，真实模型质量、并发与生产分布式验收仍开放。[复现与结果](recovery-comparison.md)

**无去重和查询接口的效果恢复对照。** RELF 使用受管理写节点与原人工确认 API，LangGraph 应用使用同步意图 checkpoint、进程内派发许可和人工确认。实际退出发生在业务写入前或提交后，两个配置均在连续重开后保持原动作待核验。提交后场景可通过人工提供的原回执完成，重复确认保留同一回执，错动作和冲突命令均被拒绝。三轮 12 项通过并独立复核，RELF 邻近回归 14 项通过。原可查询用例和冻结制品的哈希核验一致。[复现与结果](recovery-comparison.md#无去重和查询接口的写入)

**RELF／AutoGen 多 Agent 本地对照。** 使用同一套离线任务规则，验证固定轮转、模型选人和缺少输入时的澄清。两种审阅流程均在首稿完成后跨进程继续，RELF 重开原 Run 并批准原 Action，AutoGen 加载已导出的 Team 状态。三轮共 18 项通过，独立复核 30 个子进程。实际模型选人、非预期崩溃及 Temporal 回归另行验收。[复现与结果](team-comparison.md)

**内置 Team 交接 Schema 预检。** Local 根 Run 和无会话 Temporal 根 Run 可在成员启动前拒绝无法解析的接收方 Schema 引用，错误包含成员别名。源码与隔离 wheel 各通过 110 项离线回归，另在本机 Temporal Server 1.32.0／SDK 1.37.0 各通过 4 项真实服务用例，覆盖 Worker 替换、原审批回执复用及 History 回放。旧 Local Run 的提交回执和 Temporal 策略身份通过比对。Temporal Session 绑定沿原路径。[验收记录](../architecture/reviews/2026-12-01-handoff-schema-preflight.md)

**Temporal Session 交接 Schema 预检。** 普通及部署 Session 的新建和空闲重绑也可在接受新绑定前指出接收方引用错误。旧命令可取回原回执。离线回放沿用 History 的原始队列。源码和隔离 wheel 各 216 项离线及 6 项本机真实服务用例通过。相同旧 History 在 SDK 1.35.0 与 1.37.0 上回放通过，篡改仅用于负向回放队列检查。[验收记录](../architecture/reviews/2026-12-01-session-handoff-preflight.md)

**RELF／OpenAI Agents SDK 类型化交接对照。** 同一离线客服任务三轮共 30 项通过，核对接收方可见输入、交接参数和路由限制，以及批准与拒绝后的跨进程续接。再次提交同一 RELF 批准命令复用原回执。OpenAI SDK 再载入原待审批快照会再调用工具。共用台账对固定业务键去重，两种配置各产生一次业务变更。[复现与结果](handoff-comparison.md)

**嵌套 Run 失败与审批拒绝诊断。** Local 与 Temporal 可通过 `AgentRun.failure_trace()` 在重连后定位失败成员和被拒绝的 Action。修复 Local Team 将已观测的子 Run 拒绝误报为成员选择错误的问题。源码与隔离安装各 156 项离线回归、7 项本机 Temporal 服务检查通过，覆盖零工具调用、原回执复用和 History 回放。[验收记录](../architecture/reviews/2026-12-01-run-failure-trace.md)

**审批拒绝后的模型反馈。** 普通模型工具可显式配置 `approval_rejection="model_feedback"`，让 Local／Temporal 的原 Agent 收到与原调用 ID 成对的未执行反馈，再决定如何答复。原 Action 已拒绝，重复审批复用原回执，后续提议仍需独立审批。源码与隔离安装各 388 项离线回归及 9 项本机 Temporal 服务检查通过。[验收记录](../architecture/reviews/2026-12-01-approval-feedback.md)

**外部工具审批拒绝与替代交接。** `ToolPolicy` 及 HTTP／CLI／MCP HTTP Profile 可配置同一拒绝反馈。Local 重开及 Temporal Worker 替换后均复用原审批；类型化 Team 可依据拒绝反馈将限定字段传给获授权的复核成员。源码与隔离安装各 130 项通过，1 项 PostgreSQL 组合跳过。[验收记录](../architecture/reviews/2026-12-01-tool-source-approval-feedback.md)

**静态图失败备用路径。** Local／Temporal 的 `GraphNode.on_failure_of` 可为已确认失败的只读节点声明备用路径，并将节点 ID 与错误码绑定到备用节点输入。未知结果沿原核验流程处理。源码与隔离安装各 166 项通过，覆盖审批重连与 History 回放。[验收记录](../architecture/reviews/2026-12-01-workflow-failure-routes.md)

**动态 DAG 失败分支。** Local／Temporal 支持在提案里声明 `on_failure_of`，模型 Planner 和 Profile 提供显式开关。修订保留已派发节点的失败资格，节点输出 Schema 拒绝可沿原子 Run 回执进入备用路径。源码与隔离安装各 144 项通过。[验收记录](../architecture/reviews/2026-12-01-dynamic-dag-failure-routes.md)

**静态图写入补偿。** Local／Temporal 可通过 `GraphNode.compensates` 将原已确认写入回执绑定到补偿审批。写入响应丢失时先核验原 Action，随后继续既定失败分支。源码与隔离安装各 171 项通过，实际使用本机 Temporal 和 PostgreSQL。[验收记录](../architecture/reviews/2026-12-02-workflow-compensation.md)

**动态 DAG 写入补偿。** `DAGNode.compensates` 支持已登记的单写入成员，模型可通过显式开关提出。计划修订、SQLite 重开与 Temporal Worker 替换后，仍沿原写入回执和补偿审批继续。源码和隔离安装各 145 项通过。[验收记录](../architecture/reviews/2026-12-02-dynamic-dag-compensation.md)

**RELF／LangGraph 写入补偿对照。** 五个固定场景各运行三轮，合计 30/30 通过。独立复核 330 份进程记录与 30 份非幂等业务账本，覆盖预留和释放的响应丢失、补偿拒绝与缺少回执的等待核验。[复现与结果](recovery-comparison.md#本地写入补偿与跨进程核验)

**等待实际控制项（框架对齐源码）。** Local 和 Temporal 提供 `AgentRun.wait_for_control()`，返回原所有者和控制身份。父 Run 的汇总暂停滞后时继续观察，取消观察或等待超时只影响调用方。源码与隔离安装各 87 项通过，涵盖跨 Worker 审批恢复；相同 10 份父子 History 在 SDK 1.35.0 和 1.37.0 均通过。将补偿对照的应用侧轮询替换为该入口后，RELF 五个固定场景全部通过。[验收记录](../architecture/reviews/2026-12-02-control-wait.md)

**取消后的待办（框架对齐源码）。** Local／Temporal 的 SDK 查询会撤下停止分支的审批与澄清，原 Action、回执和未知效果核验仍可查。Local HTTP 状态和离线交互 starter 同步采用该语义。源码与隔离安装同组 134 项回归通过，另有四项隔离 starter 场景和五项写入补偿复验通过。[验收记录](../architecture/reviews/2026-12-02-control-closure.md)

**HTTP 嵌套控制查询（框架对齐源码）。** 在已启用 Run 控制的服务中，`tasks/pendingControls` 可从根 Task 取得子 Task 的审批和原工具核验身份。Local HTTP 进程重启与真实 Temporal Worker 替换后均能继续使用原目标和命令回执。源码与隔离安装同组各 123 项通过，三份相同父子 History 通过两版 SDK 回放。[接口](http-run-controls.md#find-the-owner-of-a-nested-control) · [验收记录](../architecture/reviews/2026-12-02-http-control-targets.md)

**Claude 原生结构化输出（框架对齐源码）。** `anthropic-messages` 的 SDK 与 Profile 可固定输出 Schema，普通响应和 SSE 均在完成后验证。Local 重开和真实 Temporal Worker 替换后复用原审批及原工具回执。源码与隔离安装各 163 项通过，同一组四份 History 在 SDK 1.35.0 和 1.37.0 回放通过，隔离 CLI 也通过本机回环 TOML 验收。[用法](model-adapters.md#claude-原生结构化输出) · [验收记录](../architecture/reviews/2026-12-02-anthropic-structured.md)

**Gemini 原生结构化输出（框架对齐源码）。** `gemini-content` 与 `gemini-functions` 的 SDK 和 Profile 支持固定 JSON Schema，Local 重开和真实 Temporal Worker 替换后保留原函数签名与审批回执。源码与隔离安装各 309 项通过。隔离 CLI 的三种原生协议使用同一份业务 Schema，获得相同结构化结果；各自重放同一命令时复用原 Run。[用法](model-adapters.md#gemini-原生结构化输出) · [验收记录](../architecture/reviews/2026-12-02-gemini-structured.md)

**函数式结构化输出（框架对齐源码）。** `ToolStructuredModelProvider` 和 `tool-structured` Profile 为具备函数调用能力的无状态模型提供一次声明的对象 Schema。合法结果被直接采纳，原工具继续执行审批和效果管理。源码与隔离安装各 231 项通过，覆盖模型路由、主备、SQLite 重开和真实 Temporal Worker 替换。DeepSeek Chat 协议的本机安装 CLI 验证从一次 HTTP 请求取得对象，重复命令复用原 Run。[用法](model-adapters.md#用函数提交结构化结果) · [验收记录](../architecture/reviews/2026-12-02-tool-structured-output.md)

**有界结构化输出纠正（框架对齐源码）。** `tool-structured` 可显式配置 `max_corrections`，为单个已完整收到的结果工具回复发送 Schema 校验反馈。每次纠正沿原 Model Action 重新检查准入，累计已知 token。源码和隔离安装各 242 项通过；真实 Temporal 验证取消后零新增模型调用。三份相同 History 在 SDK 1.35.0 和 1.37.0 回放通过。[用法](model-adapters.md#纠正不匹配-schema-的结果) · [验收记录](../architecture/reviews/2026-12-02-tool-output-correction.md)

**RELF／LangChain／OpenAI Agents SDK 结构化输出对照。** 同一个离线库存任务在三套实际安装中核对六种场景，各重复三次。修复后原对照的 6 项错误等待均变为确定失败，其余 48 项结果一致。Local 与 Temporal 在原 Model Action 记录拒绝和用量，未收到完整响应的超时仍保留原尝试未知。源码与隔离安装各通过 254 项，同一组六份 History 通过 SDK 1.35.0 与 1.37.0 回放。[复现与结果](structured-output-comparison.md) · [修复与验收记录](../architecture/reviews/2026-12-02-structured-output-rejection.md)

**原生结构化响应及受管理阶段拒绝回执（框架对齐源码）。** Claude Messages、Gemini 文本与函数、OpenAI Responses 的完整 Schema 拒绝在原 Action 保存证据和已知用量。摘要使用原回退，记忆选择结束且不写入 Facts。源码与隔离安装在真实本机 Temporal 上各通过 332 项相关回归。四份新原生拒绝 History 和四份已有函数式拒绝 History 通过双 SDK 回放。旧记忆夹具传入原 namespace 后，两种环境的 16 项记忆服务测试全部通过。首次通过结果与定向复验共覆盖每种环境的 360 项。[验收记录](../architecture/reviews/2026-12-02-native-model-rejection-receipts.md)

**Harness 请求与决策校验（框架对齐源码）。** `GuardedHarness` 可组合已有策略和同步应用规则，检查准备好的主模型请求及待采纳的输出或工具提案。独立 Agent、Local／Temporal Runtime 与原 Profile 工厂均可装配。拒绝沿原 Run 记录，合法审批可在 SQLite 重开或 Worker 替换后继续。最终源码与隔离安装各通过 172 项，12 份相同 History 通过双 SDK 回放。[SDK 用法](harness-guards.md) · [验收记录](../architecture/reviews/2026-12-02-guarded-harness.md)

**模型工具参数增量（框架对齐源码）。** Chat Completions 与 OpenAI Responses 可显式发布 `model_tool_call_delta`，复用原 Run 游标和文本展示额度。Local 和 Temporal 在首个参数片段之后重连，完整响应通过后才生成原审批，重复批准只执行一次。源码与隔离安装各通过 333 项，同一组四份新旧 History 通过双 SDK 回放。[SDK 用法](agent-stream-updates.md#观察模型工具参数) · [验收记录](../architecture/reviews/2026-12-02-model-tool-call-stream.md)

**Anthropic Messages 工具参数增量（框架对齐源码）。** 普通 Messages 和自适应思考适配器复用 `model_tool_call_delta`、原游标与展示额度。完整响应继续由原执行权威采纳，思考内容和签名留在原续接证据中。[SDK 用法](agent-stream-updates.md#观察模型工具参数)

**OpenAPI HTTP 工具导入（框架对齐源码）。** `compile_openapi_http` 和
`openapi-http` Profile 适配器将显式选择的 GET、POST、PUT 和 PATCH 操作
转换为原异步 HTTP 工具。宿主固定请求地址，可绑定或开放路径输入。JSON
写入固定成功响应状态，沿用原审批、作用键、核验和恢复。
幂等操作可将原作用键放入 JSON 请求体或显式选定的 HTTP 请求头。
[接入与范围](managed-tools.md#从-openapi-导入选定的-http-工具)

**共享 PostgreSQL Artifact（框架对齐源码）。** `PostgresArtifactStore`
沿现有 AsyncArtifactStore 提供 Scope 隔离、不可变 JSON、读取限额与事务容量。
可在 Local 和 Temporal 的受管理上下文中配置，支持每 Agent 绑定。
[配置](context-artifacts.md#让-worker-共用-postgresql-artifact)

**声明式模型增量（框架对齐源码）。** Local 和 Temporal 的异步 Profile 支持内置 `streamed` Provider，可从 TOML 或 JSON 装配响应流。原迭代器清理失败可在同一装配重试，且更早登记的客户端在清理成功后关闭。源码和隔离安装各通过 280 项，四份相同 History 通过 SDK 1.35.0 和 1.37.0 回放。同步 CLI 仍支持展示策略声明，流式 Provider 需使用异步装配。[配置用法](agent-stream-updates.md#在-profile-中启用模型增量) · [验收记录](../architecture/reviews/2026-12-02-streamed-profile.md)

**HTTP Run 事件流（框架对齐源码）。** 现有 ASGI 服务可选开启同一 Scope 下的只读 SSE，按 `Last-Event-ID` 从原耐久事件续读。Local 通过真实 HTTP 验证模型运行中断线后继续执行；Temporal 通过 ASGI 验证审批后的 SSE 记录与原 History 投影一致。源码与隔离安装各通过 143 项，四份相同 History 在 SDK 1.35.0 和 1.37.0 均回放通过。[用法](http-events.md#follow-a-run-with-server-sent-events) · [验收记录](../architecture/reviews/2026-12-02-http-event-stream.md)

**HTTP 事件流 Python 客户端（框架对齐源码）。** `A2AClient.subscribe_events()` 和 `stream_updates()` 返回与 Local／Temporal SDK 相同的事件类型。每个订阅绑定原 Scope、Run 与游标，校验 SSE ID 和连续序号，关闭失败保留原响应以供重试。源码与隔离安装各通过 180 项，覆盖真实 HTTP 断线和 Temporal Worker 替换后续读。同一组五份 History 在 SDK 1.35.0 和 1.37.0 上回放通过。[SDK 用法](http-events.md#consume-from-the-python-sdk) · [验收记录](../architecture/reviews/2026-12-02-a2a-stream-client.md)

**原生 Session 图片 Turn（框架对齐源码）。** Local 与普通 Temporal Session 接收 `VisionInput`，图片参与原命令去重，审批恢复使用原图，后续 Turn 沿用普通文字会话记录。源码与隔离安装各通过 175 项及一项新旧 Worker 切换；五份相同 History 在 SDK 1.35.0 和 1.37.0 上均通过回放。[SDK 用法](vision-inputs.md#在-session-提交图片) · [验收记录](../architecture/reviews/2026-12-02-vision-session-turn.md)

**图片 Artifact 跨轮复用（框架对齐源码）。** `ImageArtifacts` 使用既有 Scope 与命名空间绑定，支持按顺序将持久引用加载为有界 `VisionInput`。Local 与普通 Temporal 在接受后固定图片快照，删除外部 Artifact 后仍可继续原审批。源码和隔离安装各通过 219 项，相同五份 History 通过 SDK 1.35.0 和 1.37.0 回放。[用法](vision-inputs.md#用-artifact-在后续-turn-复用图片) · [验收记录](../architecture/reviews/2026-12-02-image-artifacts.md)

**HTTP 内嵌图片提交（框架对齐源码）。** 原生 Agent 宿主可选启用图片入口，`A2AClient.send_message` 直接接收 `VisionInput`。真实 HTTP 验证图片、SSE 和原消息回执；Local 与 Temporal 验证 Inbox 未完成时重试、审批恢复及去重。源码和隔离安装各通过 129 项，五份相同 History 通过 SDK 1.35.0 和 1.37.0 回放。[用法](vision-inputs.md#通过-http-提交带图任务) · [验收记录](../architecture/reviews/2026-12-02-a2a-vision.md)

**顺序 Workflow 图片输入（框架对齐源码）。** 根 Workflow 首步接收原图，后续步骤消费已采纳结果。Local 和显式开启的 Temporal Release 支持原审批及恢复。源码和隔离安装各通过 289 项。五份相同 History 在 SDK 1.35.0 和 1.37.0 上回放，包括上一版 wheel 生成的纯文本顺序 Workflow。[用法](vision-inputs.md#用顺序-workflow-检查图片并生成报告) · [验收记录](../architecture/reviews/2026-12-02-vision-workflow.md)

**静态图 Workflow 图片路由（框架对齐源码）。** Local 串行／并行与显式开启的 Temporal Release 可按 `GraphNode.include_images` 把原图交给指定 Agent。其他节点继续使用文本和原有结果映射。恢复沿用原审批，重复批准只确认一次效果。源码与隔离安装各通过 248 项相关回归及 21 项定向复验，7 份相同 History 通过 temporalio 1.35.0 和 1.37.0 回放。[用法](vision-inputs.md#在图-workflow-中指定读图节点) · [验收记录](../architecture/reviews/2026-12-02-vision-graph.md)

**Team 图片委派（框架对齐源码）。** 独立根 Team 通过 `image_members` 指定读图成员，原策略继续映射业务输入，读图成员沿原成员 Run 与审批恢复。Local 与显式开启的 Temporal Release 验证默认顺序 Team 和并行 Supervisor。源码与隔离安装各通过 160 项，12 份相同 History 通过 temporalio 1.35.0 和 1.37.0 回放。[用法](vision-inputs.md#在-team-中指定读图成员) · [验收记录](../architecture/reviews/2026-12-02-vision-team.md)

**动态 Workflow 图片路由（框架对齐源码）。** Local 和显式开启的 Temporal 支持平面计划和动态 DAG 的 `image_members`。规划器和验证器接收文本任务和业务结果，读图成员复用重规划后的节点输入、原图和审批。源码与隔离安装各通过 145 项，另有两项 PostgreSQL 补偿用例因缺少服务跳过。16 份相同 History 通过 temporalio 1.35.0 和 1.37.0 回放。[用法](vision-inputs.md#在动态-workflow-中指定读图成员) · [验收记录](../architecture/reviews/2026-12-02-vision-dynamic.md)

**HTTP 编排图片提交（框架对齐源码）。** A2A 宿主可为顺序 Workflow、静态图、Team 和动态 Workflow 开启 `enable_image_input`，沿原 Inbox、任务回执和控制 API 发现并批准原成员 Action。真实 HTTP 验证静态图的增量观察及 Team 跨进程重连。源码与隔离 wheel 各通过 100 项，另有两项 PostgreSQL 进程用例跳过。10 份相同 History 通过 temporalio 1.35.0 和 1.37.0 回放。[用法](vision-inputs.md#通过-http-提交带图任务) · [验收记录](../architecture/reviews/2026-12-02-a2a-vision-orchestration.md)

**编排 Session 图片轮次（框架对齐源码）。** Local 和显式开启的普通 Temporal Session 支持带图顺序 Workflow、静态图、Team 与动态 Workflow。重连后继续原审批，会话完成后发布文本历史。源码与隔离 wheel 各通过 191 项，10 份相同 History 在 temporalio 1.35.0 和 1.37.0 上通过回放。[用法](vision-inputs.md#在-session-提交图片) · [验收记录](../architecture/reviews/2026-12-02-vision-composite-sessions.md)

**部署准入 Session 图片轮次（框架对齐源码）。** 显式开启的 Temporal 部署准入 Session 支持原生 Agent、顺序 Workflow、静态图、Team 和动态 Workflow 的带图轮次。图片进入 Registry 原接受信封与 Turn 身份，恢复沿原根 Run 与原审批，原 Run 退休后释放额度。源码与隔离 wheel 各通过 177 项，12 份相同 History 在 temporalio 1.35.0 和 1.37.0 上通过回放。[用法](vision-inputs.md#部署准入型-temporal-session) · [验收记录](../architecture/reviews/2026-12-02-vision-deployment-sessions.md)

**部署准入异步节点（框架对齐源码）。** 公共部署准入可显式接入自定义 executor 图及 Team／动态 Workflow 中的嵌套图。审批和回执延期时共享并保留原根额度，重启后按原子 Run 恢复。源码与隔离 wheel 各通过 192 项同组回归，12 份原 History 在 temporalio 1.35.0 和 1.37.0 上通过回放。[用法](temporal-managed-nodes.md#在部署准入下运行节点) · [验收记录](../architecture/reviews/2026-12-02-deployment-workflow-nodes.md)

**History Session 异步节点（框架对齐源码）。** 普通和部署准入型 History Session 可显式开启 executor 静态图及 Team／动态 Workflow 嵌套。Worker 重启可恢复原审批与回执，成功轮次沿原树发布。隔离 wheel 串行通过 292 项，另有 21 份实际 History 在 temporalio 1.35.0 和 1.37.0 上通过回放。后续合并祖先核验与封存树读取，源码和隔离 wheel 并行各通过 345 项，原动态部署场景无 Activity 超时；同 28 份 History 在两个 SDK 版本回放通过。[配置](temporal-managed-nodes.md#在-history-session-中运行节点) · [最初验收](../architecture/reviews/2026-12-02-workflow-node-sessions.md) · [并行复验](../architecture/reviews/2026-12-02-workflow-node-session-concurrency.md)

**外置 Session 树异步节点（框架对齐源码）。** SQLite 混合图在普通和部署准入 Session 中保留原根及成员保存协议，普通 Team 嵌套也已验收。executor 通过原父子 Run 参与发布，根和 Agent 按各自地址写入。源码与隔离 wheel 并行各通过 380 项，覆盖原 Team 部署取消与普通 History 节点回归。34 份相同 History 在 temporalio 1.35.0 和 1.37.0 上回放通过。[配置](temporal-managed-nodes.md#在外置-session-树中运行节点) · [验收记录](../architecture/reviews/2026-12-02-workflow-node-external-sessions.md)

**混合图跨轮原生模型历史（框架对齐源码）。** 普通和部署准入 Session 的静态混合图支持 History 与 SQLite 会话树。Agent 续接完整签名和工具历史，下游 executor 沿原审批执行。固定子执行 epoch 后，executor 观察只读取一次原 Session 接纳 History。启动核验也在关联原 Registry 和启动记录后独立核验一次接纳证据。修正测试夹具关闭顺序后，源码和同一隔离 wheel 在本机并行各通过 13 项定向回归，覆盖部署准入 SQLite 的重连、取消与关闭，以及普通 SQLite 排除已保存的未发布历史。[配置](temporal-managed-nodes.md#在混合图中续接原生模型历史) · [验收记录](../architecture/reviews/2026-12-02-workflow-node-native-sessions.md)

**有序数组绑定（框架对齐源码）。** 静态图和动态 DAG 共用 `InputList`，可按声明顺序组装节点输入与最终结果。有界分发可选用数组作为输出或汇总输入。源码与隔离 wheel 分别通过 217 项离线回归和 4 项本机 Temporal 测试，覆盖 SQLite 重开、Worker 更换和原审批回执。[数组绑定](static-workflows.md#按指定顺序组装数组) · [批量配置](fan-out-workflows.md#收集为有序数组) · [验收记录](../architecture/reviews/2026-12-02-array-workflow-bindings.md)

**模型规划数组与结果采纳（框架对齐源码）。** `ModelDAGPlanner` 可显式启用递归数组绑定，提案评测逐项核对顺序和来源。Temporal 普通动态 DAG 现在把显式数组输出交给原完成校验，并保留旧 History 回放路径。源码与隔离 wheel 各通过 299 项离线回归及 3 项本机 Temporal 测试，包含 Worker 更换后继续原审批和无汇总节点的数组分发。[配置](dynamic-dag.md#模型规划中的有序数组) · [评测](planning-evaluation.md#评测有序数组) · [验收记录](../architecture/reviews/2026-12-02-model-array-bindings.md)

**记录流多阶段 Operator（框架对齐源码）。** `RecordStreamPolicy(operator_graphs=True)` 可为每条记录运行独立的只读 executor 图。阶段输入、配置和 Schema 沿原图协议声明；原记录 ID 随最终值进入 Sink。源码与隔离 wheel 各通过 73 项定向回归和 3 项本机 Temporal 测试，覆盖窗口续接、原 Sink 审批、Worker 更换与既有单节点流取消。[配置](record-streams.md#每条记录使用多阶段-operator) · [验收记录](../architecture/reviews/2026-12-02-record-operator-graph.md)

**记录流 PostgreSQL 写入恢复（本机真实服务）。** 多阶段 Operator 在 Redis、PostgreSQL 与 Temporal 的组合中通过两个 Worker 进程退出场景。没有处理器结束凭据时，数据库写入可核验，原窗口和额度仍受保护。已有结束凭据时，替换 Worker 结算原 Action 并从已采纳的游标继续。源码与同一隔离 wheel 各通过 8 项真实服务用例。[写入恢复验收](../architecture/reviews/2026-12-02-record-operator-write-recovery.md)

**持续 Workflow 消息消费（框架对齐源码）。** 宿主可用 `WorkflowConsumerService` 持续消费固定 Broker 路由。运行和接管沿用持久 Inbox，原投递成功结算后才确认。关闭保留已接纳任务，已跟踪投递的轮询只观察原 Run。源码与隔离 wheel 各通过 28 项回归，包含本机 Redis／PostgreSQL／Temporal 组合。[配置](remote-handoff.md#持续消费消息) · [验收记录](../architecture/reviews/2026-12-02-workflow-consumer-service.md)

**持续消费的投递续租。** 内存和 Redis Broker 可刷新仍归当前消费者的投递。观察原 Run 的异步操作暂时阻塞时，续租仍可进行。停止或失联后，替换消费者通过原 Inbox 接管。源码与隔离 wheel 各通过 34 项回归，包含本机 Redis／PostgreSQL／Temporal 组合。[配置](remote-handoff.md#观察期间维持投递所有权) · [验收记录](../architecture/reviews/2026-12-02-workflow-consumer-lease.md)

**持续消费的失败转移。** 配置目标主题和持久 Outbox 后，服务会转移已结算的失败或取消投递，收到原确认后继续处理后续消息。仍待核验的投递保留原组容量。源码与隔离 wheel 各通过 38 项回归，包含发布或确认回包丢失，以及本机 Redis／PostgreSQL／Temporal 中的自动转移。[配置](remote-handoff.md#在持续消费中自动转移) · [验收记录](../architecture/reviews/2026-12-02-workflow-auto-dead-letter.md)

**Kafka Workflow 消费（框架对齐源码）。** 可选 `kafka` extra 提供 Kafka 消费组输入。每分区按顺序保留一条待确认投递，分区交接沿用原 Inbox 和 Run，成功结算后提交下一偏移。偏移确认中断时提供独立错误码和待核对的下一偏移。适用范围为固定路由、预建 topic 和共享 Inbox 的经典消费组。[配置与边界](remote-handoff.md#kafka-消费组接入)

**Kafka 失败投递与重放（框架对齐源码）。** 可注入发布端口，持久 Outbox 发布后再确认原偏移。原 Inbox 固定发布目标并将重复的重放记录接回同一个 Run。[接入](remote-handoff.md#kafka-失败转移与受控重放)

**持续消费的接管保护。** 内存和 Redis Broker 的确认与续租校验领取代次。消息回到同名消费者时，旧投递已失效。接管后继续使用原 Inbox 回执与 Run；Redis 存量消息可由新版直接领取。[接入说明](remote-handoff.md#观察期间维持投递所有权) · [验收记录](../architecture/reviews/2026-12-02-workflow-lease-fencing.md)

**Workflow 输入约束。** 静态图、Team 和动态 Workflow 可在定义中设置 JSON Schema `input_schema`。原权威在接纳任务与实际 Turn 前校验，嵌套成员检查实际绑定输入。当前验收覆盖 Local 与所选普通／部署准入 Temporal 组合。[配置](static-workflows.md#声明-workflow-输入-schema) · [验收记录](../architecture/reviews/2026-12-02-workflow-input-schema.md)

**Workflow 节点输入约束。** `GraphNode` 与 `DAGNode` 可在绑定解析后校验实际业务输入，原执行权威在派发前复核。模型 Planner 显式配置后可提出带节点输入 Schema 的 DAG。[静态图](static-workflows.md#校验节点绑定后的输入) · [动态 DAG](dynamic-dag.md#validate-bound-node-input)

**Workflow 节点输入诊断。** 原 Run 可持久化节点 ID 和绑定／Schema 失败阶段。Local CLI、原失败事件和 Local／Temporal SDK 的 `failure_trace()` 可在重连后读取。旧失败按原记录显示。[用法](agent-api.md#inspect-a-failed-run-after-reconnecting) · [验收记录](../architecture/reviews/2026-12-02-node-input-diagnostics.md)

**HTTP 失败链读取。** 宿主可启用 A2A `tasks/failureTrace`，让已授权客户端按原 Task ID 读取失败节点、子任务路径及被拒绝的 Action ID。已验证本机回环 HTTP、Scope 拒绝和 Temporal Worker 更换。[接入](http-run-controls.md#read-the-original-failure-trace) · [验收](../architecture/reviews/2026-12-02-a2a-failure-trace.md)

**自定义节点的父级完成验证（框架对齐源码）。** Local 和 Temporal 的 Team／动态 Workflow 可用同一逻辑路径校验成员图的 executor 回执。Temporal 核对原父 Release、实际子 Run、Action、输入、结果和效果键。源码与隔离 wheel 各通过 210 项本机回归，覆盖 Worker 重启、重复审批、Session 拒绝发布及旧恢复场景。[配置](parent-completion.md#校验自定义节点回执) · [验收记录](../architecture/reviews/2026-12-02-node-parent-completion.md)

**只读执行器复核父级结果（框架对齐源码）。** Team／动态 Workflow 的纯 gate 通过后，可由一个注册的只读异步执行器复核冻结证据。Local 和 Temporal 复用原验证子 Run、独立 Action、预算及审批；Temporal 普通执行、外置 SQLite Session 和部署准入 History Session 已做本机验证。[配置](parent-completion.md#用只读执行器复核父级结果) · [验收记录](../architecture/reviews/2026-12-02-executor-parent-verification.md)

**只读验证节点的 Worker 失联（普通 Temporal）。** 已验证执行中终止保留原义务、已结束但响应丢失时查询原回执，以及恢复原 `replan` 后为下一轮 DAG 单独审批。源码和隔离 wheel 各 68 项通过，两版 SDK 回放同一批 22 份 History。[验收记录](../architecture/reviews/2026-12-02-executor-verifier-worker-loss.md)

**只读验证节点的 Worker 失联（无 Session 的公共部署准入）。** 同一根 Run
保留未登记结束的部署 Activity。原回执和所有调用结束证据齐备时，Registry
回收额度，后续根 Run 可重新使用。Team 和动态 DAG 的结果恢复用同一协议。
[验收记录](../architecture/reviews/2026-12-02-deployment-verifier-worker-loss.md)

**父级验证检查。** Local／Temporal SDK、本地 CLI 和可选 HTTP 扩展
提供规划修订、裁决、来源摘要和原验证 Run 的只读视图。源码和隔离安装各
覆盖 202 项，两版 Temporal SDK 回放同一批 69 份原 History。
[使用方式](parent-completion.md#查看验证阶段和裁决) · [验收记录](../architecture/reviews/2026-12-02-parent-completion-inspection.md)

**Claude 多文件受控回退（2026-11-29）。** 可从已结束的发布 Run 与原 Workspace 回执生成逆向 diff，逐文件批准并校验原发布版本。Local 和 Temporal 沿现有 Action、效果回执与 History 推进回退，原发布任务不自动重跑。[装配与验收](claude-file-rollback.md)

**Claude 多文件审阅与分步发布（2026-11-29）。** 可隔离起草两个或三个已有文本文件，集中展示 diff，逐文件通过原 Workspace Action 审批和发布。版本冲突、取消与 Worker 失联沿原 History 和效果回执处理。已发布文件保留原回执。Ubuntu `remote-contracts` 沿原候选独立验收。[装配与验收](claude-multi-file-edit.md)

**Claude 单文件审阅发布（2026-11-29）。** 可显式启用隔离单文件起草、原 Action diff 审阅与 Workspace CAS 发布。Local 和 Temporal 的真实模型验收覆盖原审批、拒绝、取消与 Worker 失联。替换 Worker 复用原提案或退役原容器。Ubuntu `remote-contracts` 沿原候选独立验收。[装配与验收](claude-file-edit.md)

**Claude 宿主模型出口（2026-11-29）。** 新 Release 可显式使用 `ClaudeModelSandbox`，在无网络、无宿主挂载的容器中运行固定 Claude SDK／CLI，由宿主转发受限 DeepSeek Messages 请求。Local 和 Temporal 已通过 `deepseek-flash` 的成功、取消、Worker 失联恢复及 History 回放验收。Ubuntu `remote-contracts` 沿原候选独立验收。[装配及验收范围](claude-readonly-runner.md#宿主受控模型出口)

**Claude Temporal 跨 Worker 恢复（2026-11-29）。** 新 Release 可显式启用原容器停止、退役和回执恢复。替换 Worker 使用同一 Docker 控制面、私有租约和 PostgreSQL 效果日志。无可验证证据时保留原核验义务。真实模型冒烟使用独立验证容器，Ubuntu `remote-contracts` 沿原候选验收。[故障窗口与装配](claude-readonly-runner.md#worker-失联后的停止与恢复)

**Claude 离线端到端与 Temporal（2026-11-29）。** 固定 SDK 0.2.189 与 CLI 2.1.332 的 Linux ARM64 镜像通过只读回环及停止验证。选定的 Temporal Agent 和图父子取消路径复用原 History 和 PostgreSQL 效果日志。在线模型、跨 Worker 物理恢复及 Ubuntu `remote-contracts` 保留独立门禁。[固定配置与验收](claude-readonly-runner.md)

**Claude 只读 Runner（2026-11-29）。** 当前维护源码可显式登记 Local Claude Agent SDK Worker，复用原 Tool Action 和网络隔离的 DockerSandbox。只读快照、拒绝、断线、取消和冷恢复通过离线夹具验证。实际镜像和模型及 Ubuntu `remote-contracts` 分别按各自门禁验收。[使用指南](claude-readonly-runner.md)

**受控 Codex 交互（2026-11-29）。** 当前维护源码提供 Local 原 Action 的只读进度、产物清单、停止诊断及显式文件审批桥接。固定 App Server 0.144.4 协议夹具覆盖批准、拒绝、原回执重试、跨进程观察、断线和取消。实际模型与稳定性候选的 Ubuntu `remote-contracts` 分别按各自门禁验收。[使用指南](codex-file-approval.md)

**离线交互首批（2026-11-29）。** 当前维护源码包含 `interactive` starter。示例沿用 Local SDK 的只读 Workspace、持久澄清、审批、原效果核验和事件游标，在独立进程中重连。范围限于离线示例；稳定性候选的 Ubuntu `remote-contracts` 按原门禁独立验收。[使用指南](interactive-starter.md)

2026-11-10 固定 HTTP 写接口（有限验收完成）：在 `3965925` 基线补固定 PUT／PATCH 与严格 bool `allow_empty_204`，默认 POST／GET source 身份与传输实参保持。原 ToolPolicy、审批、unknown、线程所有权及 Local／Temporal 权威不变。源码／仓库外准确安装同12模块、280项各全过，零失败／跳过；原包／源码／安装所选 POST／GET Local 发布元数据一致。仅运行依赖9条检查含真实回环审批重开／重复回执、wheel／sdist 重建后运行；468产品一致。准确私有候选 `0.1.0a8+httpwrite.a4280abf0e1f6df9`，不替换推荐组合。原315份包、35份非本批文件与全部失败保留；本批未重跑全框架、真实Temporal／模型或平台矩阵，不关闭完整R项。见[工具指南](http-tools.md)、[能力对照](../architecture/reviews/2026-11-10-framework-comparison.md)与[验收](../architecture/reviews/2026-11-10-http-write-methods.md)。仅本地提交，不推送／公开发布。包内文档为冻结时快照，最终记录不重建原包。

## 当前交付摘要

2026-11-10 有界循环（有限验收完成）：在 `085c0f5` 基线增加显式BoundedLoopPolicy及planners／plan_verifiers两个bounded-loop工厂。同一纯策略提出原单节点DAG并检查已采纳结果，使用原修订与父子Run，不新增执行权威或放开静态环。准确候选 `0.1.0a8+loop.1f1b6e386ee578cd` 固定468产品／1596执行输入；源码／目录外安装同26模块、692个ID全通过／零跳过；真实Temporal同2个ID各2/2通过，覆盖三轮收敛、第二轮审批静止窗口Worker进程重启、命令去重与History回放。仅运行依赖15条、指南首Python原文、完整审批应用及sdist468产品一致、所选8个catalog／普通发布与默认策略表兼容通过。同冻结输入完整离线自然退出0，16001通过／917条件跳过、零失败／错误，共16918项；旧16731个ID与原通过状态保持、新增187项、本批692项在整轮全过，原五个10秒恢复窗口通过。原313份包、35份非本批文件及封存证据SHA保持，pytest／guard与12个服务测试进程退出。原失败、推荐组合与Alpha保留，本轮仅本地提交，不推送／公开发布，不授予新平台、模型质量或完整R项。见[指南](bounded-loop-workflows.md)、[验收](../architecture/reviews/2026-11-10-bounded-loop.md)与[当前交付](current-delivery.md)。

2026-11-10 有界批量规划（有限验收完成）：在 `aa77b90` 基线增加显式 `FanOutDAGPlanner` 与 `planners/fan-out` 工厂。有限列表按原索引绑定分发给已注册成员，可选由已有汇总成员处理稳定结果映射；Local／Temporal继续各自唯一执行权威。准确候选 `0.1.0a8+fanout.b4d9e82927e77bf2` 固定466产品／1588执行输入；源码与目录外安装同22模块、498个ID全部通过，零跳过；真实Temporal同2个ID各2/2通过，覆盖正常批处理与审批静止窗口Worker进程重启及History重放。仅运行依赖15条检查、指南首Python原文、跨进程完整示例、sdist466产品一致及所选8个catalog／默认发布身份兼容通过。同冻结输入完整离线自然退出0，15816通过／915条件跳过、零失败／错误，共16731项；原16631个ID与通过状态保持，新增100项及本批498个定向ID按实际审计核对，原五个10秒恢复窗口通过。两个Service条件跳过不代替其独立真实运行。原311份包、35份非本批文件与封存原始证据SHA保持，pytest／guard及本批8个服务测试进程已退出；原失败、推荐组合与Alpha保留，不关闭完整R项或授予模型质量／新平台资格。见[批量指南](fan-out-workflows.md)、[本批验收](../architecture/reviews/2026-11-10-fan-out-planning.md)与[交付入口](current-delivery.md)。本地提交以Git记录为准；未推送或公开发布。

2026-11-09 节点／检索边界后续维护（有限验收完成）：在 `ec23ae5` 基线补齐 Local 节点六公共注册端口固定，以及向量与公共 RetrievalResult 返回时的 TTL 复核。复用现有边界，不新增 I/O、重试或执行权威。准确候选 `0.1.0a8+guards.34d5fe53e3fe66ef` 固定464产品／1580输入，源码／目录外安装同33模块、603个ID全部通过，零跳过；独立仅运行依赖10条、sdist重建464产品一致及所选Local／Temporal／节点／Knowledge身份和8个catalog摘要兼容通过。安装首轮600通过／3个旧starter构建夹具错误保留；只补隔离测试构建依赖及冻结输入，同603项重验通过，SDK仍从site-packages导入，不将开发依赖加到产品。同一冻结输入完整离线自然退出0：15718通过／913条件跳过、零失败／错误，共16631项，JUnit2347.255秒；准确分层结果见[本轮记录](../architecture/reviews/2026-11-09-framework-maintenance.md)和[交付入口](current-delivery.md)。

最终审计确认原16598个ID及通过／跳过状态保持，新增33项、本批603项及原五个10秒窗口全过；冻结产品／输入、308份原包和封存历史证据SHA保持，原pytest／guard已退出。六入口保护限本机直接入口，不递归保护私有辅助函数；本轮已保存回执的await漂移场景保持原Run失败终态，恢复只采纳／结算该回执，不重派发或重开。TTL修复不替代原Engine后续来源validate。所有历史失败、推荐组合与容量维护包保持，不授予新的平台／模型／真实服务或完整 R 项资格。本地提交以Git记录为准，不推送或公开发布。

2026-11-09 容量背压／关闭诊断维护（有限验收完成）：仅新默认 NodeCapacityOwner 的未 claim 容量证明沿原 Native History 有界 timer，保持原 Action／attempt／效果身份与预算；独立 History timer 完成和 Action 内持久 ACK 序号保障所选冷恢复。`CloseIncomplete` 增加兼容的只读诊断，原 report、取消及实际停止责任保持。准确候选 `0.1.0a8+capacity.c5a29d8fa601a9ec` 固定464产品／1578输入，源码／目录外安装各46模块884项通过／零跳过，真实Service同5个ID各5/5通过；仅运行依赖16条及sdist重建464产品一致通过，所选七catalog、普通／显式旧owner发布与原Context owner方法／通知描述保持。完整离线15685通过／913条件跳过、零失败／错误，共16598项；旧16490个ID全部保留，本批884个定向ID与原五个10秒恢复窗口全过。首轮沙箱本机端口阻断的中止记录保留，同门禁允许本机端口的完整轮自然退出0；Service5项的条件跳过不替代上述独立真实运行，见[本轮验收](../architecture/reviews/2026-11-09-temporal-capacity-close.md)。不关闭完整 R 项，原失败保留；新默认节点及所选 Coding／部署指纹变化，旧任务须原包／匹配 Worker。推荐组合仍是11月1日原包，快照选择见[交付简表](https://github.com/RalfNick/relf-agent/blob/3ead6ec67c279162ced61928411e4d87c5d0f1c2/docs/current-delivery.md#先选择交付快照)，诊断字段见[指南](close-diagnostics.md)。本地提交以Git记录为准；未推送、触发远端 CI 或公开发布。

2026-11-09 节点扩展检查源码：`node-executor/core` N01–N10 通过原 Registry／LocalEngine／Store 验证 fixture 配置下的结构端口、JSON／Schema、漂移、审批重开及取消清理。默认无 fixture 不执行；旧四角色摘要保持。独立 SQLite 参考与可编辑示例见[指南](node-adapter-contracts.md)。源码／准确安装各815项和仅运行依赖14条检查已通过，完整源码回归15582通过／908条件跳过、零失败／错误，见[验收记录](../architecture/reviews/2026-11-09-node-executor-contract.md)。不认证写效果、Temporal、真实质量或外部采用。

2026-11-05 Temporal 节点源码增量：显式 `workflow_executors` 与 `GraphNode(executor=...)` 沿原 Parent History 调度原 Native 单 Tool 子 Run，复用原审批、真实 cost 额度、unknown、ACK 与真实停止／关闭协议；无模型和 LocalEngine。范围为无会话静态串行／有界并行、显式 Agent 混图及 Team／Dynamic 嵌套。SDK 与 Temporal Profile 装配已实现，源码／准确隔离 wheel 各13项真实 Service 恢复测试和各690项同组离线回归通过；原完整轮15479通过／1项旧夹具失败／908条件跳过；夹具修复后原模块源码／安装各8项通过，产品未改，未再次全库运行。准确验证包与所选兼容边界见[本批验收](../architecture/reviews/2026-11-05-temporal-managed-nodes.md)，不关闭完整 R04／R08／R19。Session／Turn／native history、Coding composition、部署准入和 parent completion 继续拒绝，旧 Coding 恢复需原指纹包／Worker。见[指南](temporal-managed-nodes.md)及[当前交付](current-delivery.md)；原 a8／推荐候选／公开发行状态保持，旧成绩不代签。

2026-11-05：基线 `e317a48` 已按授权推送开发分支、保留 `[skip ci]` 且核验 CI 为0。本轮按[框架对比](../architecture/reviews/2026-11-05-framework-alignment.md)先修复节点引用根、公共 Schema 隐式检索、Embedding 异常与聊天解析边界；[实际验收](../architecture/reviews/2026-11-05-framework-boundaries.md)：源码整轮15397通过／895配置跳过、准确安装1344项及运行依赖14条检查通过；原10秒窗口全过。原包／历史失败保留，未增加执行后端或关闭完整 R 项；本轮不推送或公开发布。

2026-11-04 旧编排10秒专项：基线 `1c5bd47` 已按此前授权推送开发分支，本次后续修复仅本地提交。测试会话防空闲睡眠、独立阶段／8秒栈诊断和 SQLite 显式关闭已补齐；源码／准确安装相关集合各33项，旧新夹具双向20个进程及修复后完整离线回归 **15319 passed、895 skipped，零失败／错误** 通过。原窗口、期限和恢复断言保持，SDK产品455文件未改；历史具体停点与唯一原因未确认，原失败／制品保留。见[本批验收](../architecture/reviews/2026-11-04-orchestration-crash-timeouts.md)，不新增外部服务／平台或公开发行资格。

2026-11-04：Local Workflow 增加通用受管理异步节点：结构化 `NodeExecutor`／可选 `NodeReconciler`、独立 Registry、`GraphNode(executor=...)`、默认 identity 组件及 JSON／TOML 工厂装配。编译复用原 Tool v2／并行 v3，审批、预算、未知效果、取消和恢复继续由原 LocalEngine 负责；不向 Agent 开放私有节点工具。已覆盖真实进程崩溃窗口与取消后关闭重试，最终源码／准确安装各1003项通过；首次全库失败保留，其后旧10秒专项的整轮复验见上条记录，首轮失败保持。范围及准确验证包见[本批验收](../architecture/reviews/2026-11-04-managed-async-nodes.md)与[使用指南](managed-async-nodes.md)。Temporal 仍拒绝此类节点及其 Local 配置；不新增分布式、流式数据流或循环能力。原推荐制品与历史记录保留，本批仅本地交付。

2026-11-03：本地源码补齐固定HTTP GET／参数映射与`stream_updates/bounded`声明，相关源码／准确安装各440项通过；原推荐制品保持，新代码、测试与文档已本地提交，未推送；验证包仍仅本地保存。见[本批验收](../architecture/reviews/2026-11-03-foundation-gaps.md)，真实Service／模型／新平台资格独立。

2026-11-01：本批Callable边界、安全审批呈现和交付链接／状态修复已冻结新SDK／应用候选，源码／准确安装各1407项回归通过。此前e94c57c已推送；本批仅本地提交，准确版本与后置资格以[当前交付](current-delivery.md)为准。

2026-11-01：四项 P2、根源码包与状态文档修复已随新的 SDK／资料助手候选按有限本地门槛收口。当前准确版本、1320项相同源码／安装回归、支持矩阵及后置事项以[当前交付](current-delivery.md)为准；下方历史记录不自动扩大资格。

准确提交、唯一推荐制品及哈希、冻结支持范围、验收结果、阻塞与下一步集中在[当前交付入口](current-delivery.md)。本页其余内容为按批次保留的历史依据，不是待执行队列，也不把历史平台或真实模型资格授予新候选。

## 已收口批次与历史状态

**当前三批有限目标收口（2026-10-29）：** 生命周期／增量流、安装后连续应用与有限异步Tool配置、同包四条真实参考链路均按各自范围验收。最后分离并修复评测观察器成本：原任务中位7.022→1.781秒，关闭计量1.768秒；这是计量工具收益，不是SDK／模型提速。源码／精确安装各319相关回归通过，SDK451产品、原真实78条和历史制品不变。逐项目标、唯一推荐私有包与未验收边界见[最终核对](../architecture/reviews/2026-10-29-observer-cost.md)。本轮仅本地交付，不新增Alpha、平台或公开发布资格；长期R项、M1、外部采用和对等比较继续独立。

**第三批真实任务（2026-10-29）：** 精确私有包451产品不变；单Agent24/24、语义RAG24/24、规则Plan15/15、固定Supervisor Team15/15，均三次重复。独立冷重连原78Root与204库字节不变、零新调用，测试业务仅9次应有写入。见[记录](../architecture/reviews/2026-10-29-default-task-quality.md)和[复现指南](default-chain-acceptance.md)。性能计量开销尚未分离，不增加默认性能、平台、公开发行或对等框架资格。

**第二阶段工具配置（2026-10-29）：** Local Profile 支持显式空 Provider 映射，现有 graph 模板增加无需模型的可编辑异步 Tool 流程，复用原 Action／预算／审批和恢复；普通 Agent 仍需有效 Provider，Temporal 边界不变。唯一私有包及定向验收见[本批记录](../architecture/reviews/2026-10-29-model-free-local-tools.md)。原 a8／历史制品保持，未授予新平台或真实质量资格。

**第二阶段开发体验（2026-10-29）：** 默认 oncall starter 增加可编辑的连续应用和模型／异步工具／记忆替换示例；原审批代码与其他模板保持。独立私有版本和验收见[本批清单](../architecture/reviews/2026-10-29-installed-support-journey.md)。不新增后端、拓扑、适配器或长期 R 项，不授予真实质量及平台资格。

**第一批收口（2026-10-29）：** 按最新目标，唯一交付主线是生命周期／事件订阅／模型工具增量流，推荐精确私有包、验收矩阵与边界见[交付清单](../architecture/reviews/2026-10-29-stream-batch-freeze.md)。仅本地交付，不是新的 Alpha 或平台资格。直接 Tool 节点探索已暂存，未进入本批能力。

## 2026-10-29 交付摘要（历史）

更新：2026-10-29。本节及下方是各日期的历史快照，其中“当前／后置／下一步／工作区”描述当时范围；最新事实只以本文顶部的唯一交付入口为准。

本轮继续维护增量流：修复并发读取拒绝误关原观察者与超大整数超时错误边界，补齐取消期间迭代器关闭重试，见[维护记录](../architecture/reviews/2026-10-29-stream-observation-boundaries.md)。未新增执行能力或扩大原 a8 资格，后续增量仍保留工作区。

追加[Temporal真实Service子集](../architecture/reviews/2026-10-29-temporal-stream-service.md)：原生文本Agent的正常／限额流、观察取消、审批期间Worker进程重启及History重放，源码与目录外安装各3项通过。产品448文件未改，修正的是测试入口模块身份；高级组合、在途Activity故障、真实写／Journal及完整R22仍开放。

| 范围 | 当前事实与边界 |
| --- | --- |
| 本轮能力对齐 | 高层持久事件订阅及数据校验已本地提交 `19dcc60`，未推送。其后工作区补齐显式启用的模型文本／异步工具 JSON 增量和类型化 `AgentRun.stream_updates()`，复用原事件日志／History；见[指南](agent-stream-updates.md)、[实现验收](../architecture/reviews/2026-10-29-agent-stream-updates.md)与[原生Agent真实Service追加](../architecture/reviews/2026-10-29-temporal-stream-service.md)。默认关闭，原a8未改；高级组合增量／在途Activity故障窗口仍未验收。有限 Local async 业务节点通过原 Tool 实现与配置示例交付；任意异步节点／流式数据流、多模态、企业服务及对等质量仍开放 |
| 当前a8候选 | `relf-agent==0.1.0a8`独立纳入`7e9fac1`／`ac92006`的CLI、Builder和路由失败清理修复；不新增功能。新原包／370项固定门禁及本地安装独立验收，原a7不含补丁。见[a8清单](alpha8-validation-status.md)和[准备记录](../architecture/reviews/2026-10-26-alpha8-candidate.md) |
| a8后维护源码 | `3132c6c`／`af42496`／`098c5f7`／`ac86036`／`2f1b5b5`已按授权推送，见[CLI记录](../architecture/reviews/2026-10-29-cli-execution-cleanup.md)、[关闭边界记录](../architecture/reviews/2026-10-29-runtime-cleanup-boundaries.md)、[登记／定义记录](../architecture/reviews/2026-10-29-resource-and-definition-admission.md)、[回执／关闭观察记录](../architecture/reviews/2026-10-29-receipt-and-close-observation.md)与[控制返回值记录](../architecture/reviews/2026-10-29-task-control-values.md)。原a8两包不含这些补丁，不以维护源码或私有安装授予原包新资格 |
| 历史冻结a7 | `relf-agent==0.1.0a7` 纳入已推送的 `2d17808` 中断清理修复；导入 `relf_agent`、CLI `relf`／`relf-*` 保持，不新增能力、依赖或执行权威。新包与门禁独立冻结，实际成绩见[a7 清单](alpha7-validation-status.md)和[准备记录](../architecture/reviews/2026-10-24-alpha7-candidate.md) |
| 历史冻结 a6 | 原 wheel／sdist 和 manifest 不变，不含 `2d17808` 修复。[原包清单](alpha6-validation-status.md)中的全量、本地安装及 ARM64 成绩仍只对应原制品 |
| 官网与源码入口 | `ba1c81f` 已推送；官网教程固定该 a6 源码并完成独立部署、网站 CI 与 HTTP 核对，见[网站验收](../website/reviews/2026-10-23-relf-a6-docs-acceptance.md)。固定教程不自动采用后续维护代码 |
| a7 Linux ARM64 | 原两包在本机 Docker 按 2 CPU／2 GiB／swap0、断网、Python 3.11–3.13 串行通过；每版311＋16＋9项及两 starter，零失败／跳过／OOM，最高326.79 MiB，自有容器全部移除。见[追加验收](../architecture/reviews/2026-10-24-alpha7-linux-arm64.md)；不代签原生 AMD64 |
| SDK公开交付 | a8准备提交`199334d`已使用RalfNick推送至main并保留`[skip ci]`，未公开发布；原公开GitHub Alpha仍为a2，使用旧导入／CLI。a8本地成绩不代签Linux／原生AMD64／远端CI、账号、上传或公开安装；原a7准备提交`8a58986`及其平台报告按原范围保留 |
| 历史专项与长期能力 | 原 dev19 所选 S2 18/18 和函数指纹资格保持其原制品／环境；所有历史失败保留。完整 M1、企业目标、R01–R26、更多模型质量与独立采用不由本次维护验收 |

a8以`ac92006`维护基线准备独立制品；原a7不重建，其[Linux追加验收](../architecture/reviews/2026-10-24-alpha7-linux-arm64.md)与后续私有维护包保持各自原范围。a8的本地安装、所选平台、真实质量和公开交付分别记录，不借旧包成绩。`199334d`的后续授权推送不等于远端门禁或公开发布。本轮维护源码不推送、触发远端CI、部署官网、配置账号或公开发布，不重建原a8包；需要远端门禁时先报告并等待授权。原a7与所有历史失败保留。

## a6 及更早批次记录（历史状态）

**当前a6入口迁移（2026-10-23）：** `relf-agent==0.1.0a6`统一Python导入`relf_agent`、CLI`relf`／`relf-*`。仅移动已有实现和公共入口，不扩功能；`RALF_*`、`.ralf`、数据库及协议标识保持。新旧任务使用独立版本环境，不提供自动History或指纹迁移。原a5及更早制品、记录和历史失败保留。当前独立制品、实际验收和待办见[a6说明](releases/0.1.0a6.md)、[a6清单](alpha6-validation-status.md)和[PyPI准备](pypi-publishing.md)。本轮只本地提交，不推送、触发远端CI、配置账号或公开发布。

以下a5及更早条目保留其各批次范围，不作为a6实际资格。

**当前维护（2026-10-23）：a5发行名统一。** `relf-agent==0.1.0a5`保留`ralf_agent`导入和`ralf`CLI，继承a4既有行为，只更新发行元数据、安装提示和发布校验；不关闭新的R项，不扩大能力或兼容承诺。实际范围见[a5清单](alpha5-validation-status.md)。原a4制品、Linux验收及所有历史失败保持；完整SDK CI的既有失败见[独立记录](../architecture/reviews/2026-10-23-sdk-ci-dependency-fix.md)。工程优化后置，本轮不推送或公开发布。

**前批a4维护（2026-10-23）：** 准备独立 `0.1.0a4` 候选，包含 `210a79e` 取消回执、starter 提示、Agent 工具入口和内置检索直接方法漂移修复，以及 `672d0cf` Coding 测试夹具准备与失败装配修正。不增加能力、依赖、Schema 或执行权威；本批产品相对修复后基线仅版本赋值变化。当前源码已推送，并以 `b545aba` 建立默认 `main`；官网已上线。原 a2 是现有公开安装入口，a4原包的Linux ARM64／原生AMD64三Python版本固定门禁已通过；账号配置、上传与公开安装仍待验收，原 a3 两包及失败保留但发布暂停。a4 制品、本地安装及未完成平台／发布状态见[a4 清单](alpha4-validation-status.md)，下方原制品资格不自动继承。

前批公共契约修复的源码／安装各69通过，相邻检索316通过／22配置跳过。随后补齐合成Coding CLI就绪与失败装配顺序，442产品文件未改，新增7项反例；最终完整离线回归 **14,089通过／891条件跳过／零失败与错误**，原五项全部通过。原五项及中间一轮Workspace超时均保留，历史瞬态原因未能追认；宿主睡眠时序、固定输入复验及范围见[本批记录](../architecture/reviews/2026-10-22-coding-regression-fixture-readiness.md)。上述源码回归不作为原 a3 或新 a4 候选安装、平台或真实服务的放行资格。

**当前公开Alpha（2026-10-22）：** [0.1.0a2](https://github.com/RalfNick/relf-agent/releases/tag/v0.1.0a2)已由RalfNick发行，原两包及SDK不改。原生AMD64／ARM64三Python版本分别各311＋16及两starter通过；Temporal指纹单项已按匹配SDK独立补验。公开URL普通安装、两条恢复starter和五阶段重复提交通过；额外源码全量14,003通过／891条件跳过。PyPI、独立采用和完整M1未验收；详见[当前验证清单](alpha2-validation-status.md)及[公开交付记录](../architecture/reviews/2026-10-22-alpha2-public-release.md)。原a1／dev19及全部历史失败和未知义务保留。

**S2本批验收（2026-10-22）：** 私有`0.1.0a2.dev19`同包首项通过后，剩余17项全部通过，正式18/18；并行Session.status、递归第二Turn ready80和完整关闭、冷交接及全部故障通过。无筛选隔离安装全量13,991通过／891按原条件跳过，受影响源码／安装各2,477通过／29跳过；32份新旧业务History及两份默认History分别重放通过。P3-2/S2所选技术门槛闭环，按既有规则以本轮本地提交作为第三阶段冻结交付点。所有原失败、未知义务和原期限保留；原dev18偶发未知异常原因仍未确定，真实模型、任意历史Worker、完整企业及长期R01–R26不由此验收。详见[最终核对](../architecture/reviews/2026-10-21-s2-session-parent-hints.md#最终核对与交付边界2026-10-22)；不推送或公开发布。

## a2 及更早交付摘要（历史状态）

原摘要日期：2026-10-22。以下内容保留各批次当时的结果与范围，不作为实时待办；最新事实见本文顶部的“当前交付摘要”。R01–R26 是长期路线图，不作为本轮基础交付的额外阻塞条件。

**历史dev13结果（2026-10-21）：** 同一私有a2.dev13（SHA `a4f5fec1ebd0a5783e88c839984f8e582ed24529fad47cf2f7c06769bfbdd8af`），442产品字节不变、不重建制品。用户仅将S2既有统一Activity80改90，其余期限保持，SDK默认不变。并行诊断1通过／374.414秒；首项1通过／436.114秒并清理后才运行剩余17项，结果15通过／2失败／零跳过，正式矩阵合计 **16/18通过**。矩阵并行图再次通过／352.956秒，原递归及冷交接第二Turn仍在ready80失败，关闭CloseIncomplete；两意外schema及hard-kill精确预期保留均保存，自有服务已停止、零停止错误。受影响源码及同包隔离安装各134通过／零跳过；本轮未重跑无筛选全量，前批13819通过／891缺配置跳过仅为历史证据。未找到可安全删去的重复校验，本轮没有追加产品修复，不将性能波动归因于单一配置或将旧失败报绿。**S2／P3-2／第三阶段仍开放**，不推送或公开发布；见[本批记录](../architecture/reviews/2026-10-21-s2-activity90.md)。

**S2五项修复复验（2026-10-20）：** 私有a2.dev5安装包定向复验3通过／2失败／零跳过：效果ACK、实际部署结束ACK和精确预期保留的hard-kill通过；递归正常组合在第二轮审批就绪80秒失败，第一轮完成且关闭／退休通过；递归冷handoff仍在初始就绪80秒失败，伴随CloseIncomplete，尚未进入目标交接窗口。该包没有重跑完整18项矩阵，不能与dev4的其他通过项拼成全绿。相关源码124项、默认材料／两旧History／两starter通过；dev5完整回归已主动中止，5800通过／139跳过不能当完整通过。S2／P3-2／第三阶段仍开放，原失败及本批两schema／原未知义务保留，自有服务已停止。见[修复与复验](../architecture/reviews/2026-10-20-s2-five-failures.md)。

**前批600秒门槛调整及结果（2026-10-20）：** 用户已将原360秒整链上限调整为600秒，其余四项故障300秒及所有单操作／关闭期限保持。未改产品的a2.dev4首项1通过／437.953秒；随后17项12通过／5失败／零跳过，正常组合合计12通过／1失败，五故障1通过／4失败。剩余递归审批就绪80秒及关闭、冷handoff、部署结束注入标记和PG连接析构告警等问题；硬崩溃预期保留与关闭责任待核对。效果ACK另行独立1通过，不覆盖矩阵失败。S2／P3-2／第三阶段仍开放，旧360失败、3个schema及失败容器／数据库保留，自有服务已停止；不推送或公开发布。见[修订验收记录](../architecture/reviews/2026-10-20-s2-600-second-gate.md)。

**专项前批360秒状态（2026-10-20）：** 用户已恢复函数指纹与S2。最新私有 `0.1.0a2.dev4` 修复同一Coordinator并发一致性查询争抢单槽缓冲，并使Session准入关闭独立于Coding排空启动；不缓存权限／事实，不改变原期限。安装445模块首轮6508通过／1旧关闭夹具失败／694配置跳过；仅修该夹具后，安装相关5模块26通过，原失败保留、不拼成全量全绿。默认材料、两History、两starter通过。原360秒S2首项仍1失败，JUnit398.311秒含收尾，8次原生提交／4业务写入；本次取消后Session／Assembly关闭、两root退休和Worker退出通过，原正向证明允许删除本批自有schema，失败原History／Temporal数据库及停止容器保留。最终日志未出现缓冲区满告警，仅为本场景证据；整链耗时仍未达标，其余17项未启动，S2／第三阶段仍开放。原a1及旧失败不变，未推送／公开发布，详见[本批记录](../architecture/reviews/2026-10-20-s2-query-buffer-and-session-close.md)。此前“后置”为历史状态。

**冻结基础交付：0.1.0a1 Local 基础 SDK Alpha 未公开候选。** 首版范围已冻结，见[Alpha说明](releases/0.1.0a1.md)。产品行为沿用fc128b8，仅发行版本与材料调整。固定源码393项、独立安装160项及两条starter通过；Linux ARM64三版本各311项基础／16项恢复及两条starter通过，零失败／错误／跳过／OOM。本候选验收单独见[本批记录](../architecture/reviews/2026-10-19-alpha1-release-candidate.md)。原包已授权暂存用于下方AMD64手动CI；尚未公开发布，该a1门禁当时不包含函数指纹／S2专项；本次恢复结果以上方为准。

**原生AMD64／手动CI（最新，所选范围通过）。** 原a1包经授权暂存后，在GitHub Ubuntu24.04原生X64宿主、Docker29.0.1中严格串行运行Debian12／Python3.11.17、3.12.15、3.13.16，每版 **311项基础＋16项恢复＋两条starter通过**，零失败／错误／实际跳过／OOM，内存峰值最高286.81MiB。实际2CPU／2GiB、swap0、无网络、原包与工具身份及三个容器移除均已复核；[run 39362466673](https://github.com/RalfNick/ralf-agent/actions/runs/39362466673)与[验收记录](../architecture/reviews/2026-10-20-alpha1-native-ci-validation.md)。维护测试106项通过；保留原422解析拒绝、ECR限流失败和1,533份历史摘要。只修CI及传输，三个镜像摘要、原包和产品字节不变；临时草稿已删除，无公开Tag／Release。该原a1门禁未执行宽泛CI及上述两项专项，公开发行／独立采用仍未验收。

**AMD64模拟复验（前批）。** Mac的Docker Hub DNS／HTTPS路径异常；匿名从AWS公共注册表取得原索引摘要一致的Docker官方Python镜像后，原a1包在Mac ARM64模拟的Linux x86_64／Python3.11–3.13各 **311＋16项及两条starter通过**，原2CPU／2GiB／swap0／无网络、严格串行，零失败／错误／实际跳过／OOM，最高334.38MiB。维护包装器显式选择架构，相关80项通过；只改工具、测试及文档。原下载失败及1,318项历史证据保持，见[排障与验收](../architecture/reviews/2026-10-20-amd64-basic-validation.md)。此批模拟不代替上方独立原生CI证据，也未证明Mac网络故障恢复；函数指纹和S2继续后置。

**首版维护收尾（前批）。** 用户确认仅继续首版冻结范围。补Linux报告完整身份／实际输入预检、创建前来源记录及离线镜像导出／加载；发现原Session用例混同Run终态与lane空闲，仅修测试并在门禁manifest固定校正前后SHA，原a1 wheel／sdist和442产品字节不变。源码及checkout外原wheel安装各92项通过；Mac3.12和Linux ARM64三版本最终各311＋16项及两条starter通过，Linux最高290.82MiB、零OOM；原3.12测试失败与显式校正后结果分别记录于[本批验收](../architecture/reviews/2026-10-19-alpha1-maintenance-closeout.md)。首版可执行维护项与外部待办见[收尾表](releases/0.1.0a1.md#首版收尾状态)：原AMD64镜像准备网络超时记录保留，后续原生CI另见上方；公开发行／独立采用仍未验收，函数指纹和S2继续后置。

**前批发布门禁维护。** 原 a1 制品与产品字节保持固定，新增[离线发布门禁及平台矩阵](release-gate.md)，将制品 SHA、依赖锁、311／16 项完整 node 身份、两条 starter 及实际平台回执作为放行条件。维护工具单测和临时 sdist 解包测试分别 **34 passed**，不把它们合并为 SDK 覆盖。Mac 3.12／Linux ARM64 3.11–3.13各 **311＋16 passed**，两条 starter 各写一次，零失败／错误／跳过；Linux最终轮最高290.93 MiB、零OOM。资源、原失败及工具版本分别记录于[本批验收](../architecture/reviews/2026-10-19-release-gate.md)；AMD64／远端 CI／Windows不列为通过。本批仅维护工具、测试和文档，不新增 SDK 能力或重新构建推荐制品；函数指纹和 S2 继续后置。

**上一推荐制品：dev123 Local 基础 SDK 本地预览。** 该批统一六处已有公共适配器的异步 callable 判断，保持原身份、审批、返回值和所有权契约；补审批重启、记忆提炼、产物卸载与索引维护的替换组合测试，以及按现象排障入口。受影响源码 **379 passed**，checkout 外安装 **160 passed**；同一 wheel 的既有 Temporal／PostgreSQL／HTTP 门禁 **24 passed**，均零失败／错误／跳过，分别取证、不相加为全量覆盖。实际服务关闭通过；这些仅覆盖所选审计／安全保留路径。详情见[dev123验收](../architecture/reviews/2026-10-19-dev123-sdk-stabilization.md)，制品见发布指南的历史dev123段落。不新增能力；函数指纹专项、S2、真实模型质量、完整第三阶段和长期路线图状态保持。

**历史基础SDK冻结参考。** 原交付包版本为 `0.1.0.dev120`，运行时代码固定于 `b871f61`，原制品保持不变；后续P3-3增量单独记录，不套用旧包验收。本地wheel、校验与安装方式见[本地交付说明](releasing.md#本轮本地交付)，日常起步见[首用教程](getting-started.md)和[基础能力](basic-capabilities.md)。这是开发预览，尚未核验同版本的公开PyPI／GitHub Release。

| 基础链路 | 已有实现与使用入口 | 本轮结论 |
| --- | --- | --- |
| 安装／默认应用 | 独立wheel、离线starter、源码安装 | 最终wheel隔离安装与starter审批／恢复smoke通过，制品校验通过 |
| 模型／Python工具／单Agent | 多协议Provider、ToolRegistry、AgentSpec／Agent；[模型与工具SDK](sdk-model-tools.md) | 已补工具参数冻结校验；具体线上模型需按其配置验收 |
| 基础Workflow | 顺序与[静态图](static-workflows.md)，默认编译／解释器可替换 | 已有默认运行、配置与恢复证据 |
| 上下文／记忆／RAG | 内存／SQLite起步，显式摘要／卸载、Facts及知识检索；[组合指南](recommended-harness.md) | 基础链路及必要替换已有证据；语义质量仅引用冻结参考范围 |
| 审批／重启／效果核验 | 原命令回读、原Action审批、SDK核验、[恢复与备份演练](recovery-guide.md) | 已验证恢复与重复控制；无法确认的效果和资源义务继续保留 |

### 验收与限制

- dev123 Linux ARM64／Debian 基础 SDK 定向修复复验通过：Python 3.11–3.13 在原镜像／依赖、2 CPU／2 GiB／无额外 swap 下串行运行，每版本 **311 项基础＋16 项独立恢复通过**，两条 starter 各写一次，零失败／错误／跳过／OOM；内存最高261.28 MiB。原308项全部保留，新增3项受控崩溃回归。两项发现均为测试／夹具问题：Artifact 按独立 frame 的实际调用和派发身份校验，SQLite 显式关闭且不屏蔽警告；442产品文件及原wheel／sdist不变。首轮3.11的306通过／2失败、3.13的307通过／1失败及中间失败原样保留；见[首轮记录](../architecture/reviews/2026-10-19-dev123-linux-basic-validation.md)与[修复复验](../architecture/reviews/2026-10-19-dev123-linux-test-fixes.md)。仅所选矩阵，不外推全量、AMD64／原生Ubuntu或阶段验收；函数指纹和S2后置，无新功能或推送。
- 基础冻结快照完整离线源码回归：**12,749 passed／838 skipped，零失败／错误**；全量Ruff与1,293文件格式检查通过。425产品／862 Python测试前后哈希一致，另2 JSON夹具与固定提交一致。安装、版本配置、Session、RAG与恢复证据分别见[基础记录](basic-capabilities.md)，不把不同批次相加为同次全绿。
- 第一阶段四条参考链路在dev99、第二阶段所选环境／执行能力在dev113冻结，按原配置和范围复用。内部安装演练不等于外部独立采用，离线回归不等于真实模型或全部服务验收。
- SDK的执行credits不是真实费用上限。P3-4最小身份／审计／安全保留与P3-5所选Local／Temporal／PG恢复已按下表有限验收；完整企业身份／ACL、通用长期治理、生产Temporal灾备、任意Schema降级、一般流式／多模态及其他未选组合仍未完成，详见[长期清单](remaining-work.md)。
- 默认Local基础交付范围保持冻结。后续审查发现原Temporal默认无Owner工具存在结束证据P1，修复及旧History限制见下方最新批次；原制品不可据此声称已修复。CLI核验快捷入口等可选便利项后置。
- 后续准备仅补现有路径证据：Local HTTP在Inbox容量满后仍可查询、原消息重提和取消；原模型调用实际结束前保留`cancelling`。受影响39项、同一交付wheel独立HTTP 2项通过，425产品文件未变化。此证据仅覆盖Inbox容量，不覆盖执行权威的累计命令容量，也不关闭P3-2／P3-3，见[验收准备记录](../architecture/reviews/2026-10-16-http-capacity-controls.md)。

### 后续阶段

| 范围 | 状态与约束 |
| --- | --- |
| P3-2 | **冻结所选范围已验收。** S1原证据保持；dev19同包S2正式18/18、完整回归13,991通过／891跳过、隔离安装及约定新旧History通过。原失败与精确预期未知保留，不外推全部平台／旧Worker／真实模型质量 |
| P3-3 | **冻结所选范围已验收。** 最小服务控制、持久HTTP游标／断连续接、有界背压及原任务必要取消／恢复已按各原制品取证；见[收口核对](../architecture/reviews/2026-10-18-p3-3-closeout.md)。不等于同版本全服务矩阵或第三阶段完成 |
| P3-4 | **冻结最小范围已验收。** 可信Scope／资源交集、所选越权拒绝、可替换脱敏审计、Local工作消息压缩及原封存树下PG冗余效果副本清理；见[门槛核对](../architecture/reviews/2026-10-18-temporal-effect-retention.md#p3-4门槛核对与后续)，不等于完整企业权限或Run遗忘 |
| P3-5 | **冻结最小范围已验收。** 所选Local／Temporal／PG原数据备份恢复、原身份及匹配Worker、错误版本／发布拒绝与回退；见[逐项核对](../architecture/reviews/2026-10-18-framework-backup-restore.md)。不外推自动Schema降级、生产Temporal灾备或全部组合 |
| P3-A | **冻结技术门槛已具备。** 原独立候选的全量13,374／安装275／服务25按原制品复用；本批dev19补齐S2及当前全量、安装、约定兼容和文档。本轮本地提交固定交付，不拼成同包全服务矩阵，不等于公开发布或独立采用 |
| R01–R26其余目标 | 保留为长期路线图；外部采用和框架对等比较单独验收，不自动成为本轮实现任务 |

**历史安排（2026-10-19，已由恢复授权替代）：** 2026-10-19用户要求函数指纹验证先记录、后续再验证，并反馈触发网络安全请求；本专项后置，不自动续跑；五份后置记录已按用户要求使用单次参数跳过钩子完成本地提交，持久化配置不改、不推送。隔离身份键原型尚有两项独立审查P2未闭环，未进入产品；ABBA仅完成A0／B1，不形成性能验收。该专项已验证产品基线为`af9a32c`，其后通用校验增量见下文；已观察句柄全部终态。详见[后置记录及恢复入口](../architecture/reviews/2026-10-19-s2-fingerprint-validation-deferred.md)。S2与剩余17项未完成，原门槛保留。

**上一批修复（`37e6c28`）：** 修复基础ExecutionStore缺少可选Session属性时`Runtime.capabilities`抛异常，以及仅声明版本却误报Session能力的问题。Local／Temporal／Binding／装配共用现有ports层组件身份与同步／异步方法校验，保留原入口签名、各自执行权威和能力范围；异步callable与配置异常行为统一。沿用已整理文档，仅补契约和纠正相关历史状态。受影响25模块428 passed，零失败／错误／跳过；Ruff、改动文件格式与空白检查通过。仅离线源码验证，未构建新wheel、未运行模型／服务、函数指纹专项、旧History兼容专项或S2，不增加这些验收结论。范围及步骤见[本批计划](superpowers/plans/2026-10-19-runtime-component-review.md)。

**上一批增量：** 固定纯代码库存预检发现原指纹缓存可在键哈希回调中被自恢复helper欺骗：已改变函数返回旧摘要。已以原15 RED和默认值独立1 RED复现，最小修复在两LRU之前检查exact-type完整code树、收紧默认值类型资格，并沿原机制固定新helper／CREATE live inventory；核心四模块129 passed，一次独立审查无阻断。442产品／931测试新wheel `9d01d2…`已构建，438模块受影响源码6469 passed／694配置skipped、隔离安装517 passed／17配置skipped，默认材料／两份原History及starter一次写入恢复已通过。完整CONTROL主体无profile ABBA保持各版本结果／proof和SDK计数，但CPU中位**增加22.083%**，这是正确性代价，不能算提速或S2通过。见[复现、修复及成本记录](../architecture/reviews/2026-10-19-s2-fingerprint-cache-purity.md)。原分段批处理暂停，不增加业务能力或权限／观察缓存，不无依据复跑原360；S2、剩余17项及阶段门槛未关闭。

**上一原型：** 隔离Scope合并四项通过，完整CONTROL确认命中，但CPU中位仅减少3.36%，不足预设10%，已否决；不增加Scope API。见[保留证据及受限提案](../architecture/reviews/2026-10-18-s2-scoped-validation-and-batch-proposal.md)。

**最近实际S2证据：** 同包原360查询种类诊断仍1 failed／零错误／零跳过、JUnit436.204秒含收尾；三Tool成功／3写入、两root中1退休1保留，Session／Assembly关闭未确认，原schema和失败数据保留、自有服务停止。1,164次Coding validation处理器约58.733 CPU秒（含收尾）；原Registry held-bound State的只读Query重放证明每次Manifest验证触发37组指纹集合、5928次executable_digest。见[实际热点与离线证据](../architecture/reviews/2026-10-18-s2-query-mix-and-published-validation.md)，不与本批离线CPU拼接为服务收益。

**上一代码候选及实际S2证据：** Runner解析重复pin及所有权getter之后的身份／receiver漂移已修复，保留getter前后检查；日志JSON字符扫描仅作等价替换。最终442产品wheel（`c58a3b…`）受影响372模块 **5607 passed／638配置skipped**、隔离安装 **379 passed／17配置skipped**，source／wheel／site字节一致，默认完整材料、两份History重放及starter一次写入恢复通过。此前两轮启动竞态失败保留，以慢启动RED补测试就绪前提，产品期限不变。完整CONTROL主体无profile CPU中位减少约3.9%，不能外推性能验收。该包无监控的原360首项仍 **1 failed／零跳过，JUnit396.272秒含收尾**；两root退休和安全关闭通过。见[修复与原门槛记录](../architecture/reviews/2026-10-18-s2-runner-binding-cost.md)。不将旧候选全量证据算作新包全量通过，本次诊断未重复未变化代码的回归。

**前批S2证据：** Parent严格Sandbox查询晚导入已以SDK Importer复现并提前加载既有helper，原包相关118项和Temporal4331项通过；该包原360复验及独立同期限CPU诊断仍超时，外层CONTROL完整成本未单独归因，见[原记录](../architecture/reviews/2026-10-18-s2-parent-query-preload.md)。全部原失败及门槛保留。

**上一候选验收证据：** 用户已允许独立候选验收，保留S2与阶段未完成。原输入网络夹具补齐旧Worker识别所需的配置观察／原epoch，并明确禁止Signal；进一步复现并修复SDK误拒绝旧Parent合法`outcome_unknown`时的必要取消。完整Scope／namespace／原epoch与两次查询保持，取消仍保留未知效果／预算。新442产品候选（`2654660…`）首轮完整回归13,341 passed／891 skipped／24 failed，已定位缺失SDK端口、Workflow patch桩及测试共享namespace污染并修复。最终受影响源码 **272 passed／零跳过**，隔离安装 **275 passed／零跳过**；同包真实PG／Temporal／HTTP及备份恢复 **25 passed／零跳过，JUnit 52.825秒**，全部成功自有服务关闭。默认Card／完整发布及两份原History重放、首用审批／重复回执／跨进程恢复通过。产品未再变化，固定最终930测试及20额外输入的第二轮完整无排除回归 **13,374 passed／891 skipped，零失败／错误，JUnit 2224.610秒**；整轮输入不变。首轮失败与跳过原因保留，不拼接局部结果。见[候选验证记录](../architecture/reviews/2026-10-18-candidate-verification.md)。

**当前剩余与下一步：** P3-3／P3-4／P3-5冻结最小范围已关闭，限定各原制品和已测路径；P3-2/S2原360秒失败保留；用户10-19将函数指纹验证后置，按[后置记录](../architecture/reviews/2026-10-19-s2-fingerprint-validation-deferred.md)保存待办，不自动继续该专项。原[执行计划](superpowers/plans/2026-10-18-s2-resume.md)及全部门槛保留，600秒诊断不替代验收。原4项输入夹具失败已定向闭环，历史失败保留；独立候选完整回归、安装与约定兼容已收口，P3-A整体仍待S2。原SDK不消费外部handler结束标记时，人工核验只能结清效果，不能清掉实际停止义务；旧Parent按原契约保留停止未知，不改称完整旧生命周期通过。基础SDK／dev99／dev113保持冻结，长期R01–R26、外部采用和框架比较独立验收。仅本地提交，不推送。

## 历史实现与验收证据

<details>
<summary>展开历史记录（“当前／下一步”只描述该记录发布时的状态）</summary>

**当前增量：** P3-5复用原442产品wheel（`1f8efac…`），无产品代码改动。默认Local原文档两库备份恢复源码／隔离安装各 **3 passed／零跳过**；同包真实Temporal／PG **1 passed／零跳过，JUnit 17.635秒**，一个三阶段场景完成两次全数据备份→新空数据库／新目录恢复。原namespace UUID／epoch／Scope／发布／队列／policy、owner／非默认ACL、命令与效果证据保持；审批后真实写入丢响应，第二次恢复仍unknown与held=1，核验／采纳后业务calls=1、原History与Registry重放、seal／退休和三个Worker关闭通过。错误Provider／发布拒绝后回到原工厂／Worker可继续。已核对备份哈希、私有权限与成功自有资源关闭，原两次夹具失败及失败资源保留。见[验收记录](../architecture/reviews/2026-10-18-framework-backup-restore.md)和[操作说明](framework-backup-restore.md)。没有重建wheel、重复全suite或新模型评测。

**当前剩余与下一步：** P3-3／P3-4／P3-5冻结最小范围已关闭，均限定各原制品和已测路径；P3-2/S2原360秒失败仍后置／开放，600秒诊断不替代原门槛。P3-A整体候选的完整回归、安装及约定兼容尚未验收，原依赖保持，不自动解锁或标阶段完成。4项既有Temporal输入夹具失败继续保留未通过；下一批先核对P3-A原准入与证据缺口，不扩后端／拓扑／平台。基础SDK／dev99／dev113保持冻结；长期R01–R26、真实外部采用和框架比较独立验收。仅本地提交，不推送。


**当前增量：** 新增显式`TemporalEngine.compact_effect_evidence`，沿原Scope／namespace UUID／epoch／发布和完整封存树，仅清理与已采纳PG主回执完全相同的冗余evidence。保留主效果、冲突、History、幂等及实际停止证明；每Action独立事务、分页有界，无新Update／Signal。review发现的SQL等待间namespace UUID复核空白已有效RED→GREEN修复，并以实际DELETE后回滚验证。最终442产品wheel（`1f8efac…`）源码／隔离安装受影响12模块各 **234 passed／22配置skipped**；同包真实PG20＋Temporal2＋HTTP身份审计2共 **24 passed／零跳过，JUnit 38.162秒**。原回执冷SDK重取、一次写入、原History不变及重放、原根退休和owned关闭通过；默认Card／发布及原／continued默认History兼容通过。见[本批验收与P3-4核对](../architecture/reviews/2026-10-18-temporal-effect-retention.md)和[使用指南](temporal-retention.md)。不把不同批次或跳过项拼为全矩阵。

**当前剩余与下一步：** P3-3与P3-4冻结最小范围已关闭；PG非规范／冲突证据和Local未选复杂组合继续保留，强制耐久审计、完整Run遗忘及任意历史迁移不由本批交付。4项既有Temporal输入夹具失败继续保留未通过。P3-2/S2原360秒失败后置／开放，全部原门槛不变；用户已进一步允许独立推进原P3-5：核对原SQLite两库、完整Temporal持久数据及PG效果／业务数据恢复、原身份和不可变Worker、错误升级拒绝与回退；不新增通用备份平台。P3-A整体候选尚未完成，不自动解锁或新建扩展专项。基础SDK／dev99／dev113保持冻结，R01–R26和外部采用独立验收。仅本地提交，不推送。

**前批证据：** 原440产品wheel（`068b901…`）的真实HTTP／Temporal／PG双身份审计2项通过（28.494秒），资源交集另52项；原四个根证书及实际call停止证明通过。没有产品改动或新wheel，详见[远程验收记录](../architecture/reviews/2026-10-18-temporal-scope-audit.md)。它是当时所选路径的证据，不覆盖后续442产品的PG清理实现。

**当前增量：** P3-4新增默认Local的显式 `compact_messages`，沿原SQLite Coordinator与命令事务压缩一个普通成功Agent的冗余工作消息；输入、最终结果、全部Actions／效果／commands／events和其他表保留。活动／真实线程未结束／unknown及复杂恢复组合拒绝，保存故障整体回滚，Scope在release检查后再次核对。源码／隔离wheel受影响11模块各 **245 passed、零跳过**；440产品字节一致，旧439文件已安装SDK可读压缩原库、重取原回执且模型／工具零重执行，默认Card／普通完整发布身份不变。见[验收记录](../architecture/reviews/2026-10-18-local-retention.md)和[使用指南](local-retention.md)。逻辑压缩不等于Run遗忘、物理缩库或隐私擦除。本批没有真实Temporal／PG或模型调用；上批身份／审计与HTTP按其原制品复用。

**当前剩余与下一步：** P3-3冻结范围已关闭；P3-4已有最小脱敏审计、双有效身份Local验证和默认SQLite工作副本清理，完整P3-4仍缺所选远程身份／审计与完成数据安全保留证据。下一批沿原Temporal权威与固定PG数据集核对可清理副本，必须保留原主效果、幂等及恢复证明；不清History或业务数据库，不新增统一purger。最初4项原Temporal输入夹具失败按修改前基线保留，不算通过。P3-2/S2原360秒失败继续后置／开放，全部门槛不变；P3-5／A不自动解锁。基础SDK／dev99／dev113维持冻结，R01–R26和外部采用独立验收。仅本地提交，不推送远端。


**当前增量：** 用户已明确允许独立推进原P3-4。新增默认关闭的 `ServiceAudit`，固定脱敏记录、五类HMAC引用、默认有界内存sink与同步可替换宿主sink；审计故障不改变原业务回执，`rpc_ok`不等于HTTP送达或耐久审计。双有效身份在同库串行宿主中验证越权读取／游标／控制拒绝，原调用者仍可完成审批、恢复与一次写入。源码／隔离wheel受影响10模块各 **100 passed／2配置skipped**；真实HTTP源码／安装各 **6 passed**，默认Card／完整普通发布材料与原／continued默认History离线兼容通过，439产品字节一致。最初较广检查出现4个原Temporal输入夹具失败，修改前独立源码复现同4项，均保留、不算通过。见[本批记录](../architecture/reviews/2026-10-18-p3-service-audit.md)和[使用指南](service-audit.md)。未重跑真实Temporal／PG或模型，不宣称完整矩阵。

**当前剩余与下一步：** P3-3冻结范围已关闭；本批只交付P3-4身份／审计子集，完整P3-4仍缺安全保留产品入口与所选远程部署证据。下一批复用原执行权威，补手动、有界的完成数据清理，保护活动树、原效果、幂等及恢复证据，不以测试schema清理或内存审计缓冲替代。P3-2/S2原360秒失败继续后置／开放，全部门槛保留；P3-5／A不自动解锁。基础SDK／dev99／dev113维持冻结，R01–R26和外部采用独立验收。仅本地提交，不推送远端。


**当前增量：** 本批为P3-3冻结范围的证据收口，运行时代码仍为 `9eb8c35`，未重建wheel或新增服务／模型调用。重新验证20组既有制品校验集及原始安装／HTTP／容量XML，读取原Parent／leaf History：满2,000 Update后、尚未封存时取消生效，子任务机械恢复后由原Parent采纳，ACK／实际停止确认后才封存退休。HTTP控制、持久游标、断连续接和背压分别有原安装及真实服务记录。两项独立功能／容量审查未发现所选P3-3的剩余具体阻塞，原失败和各批次制品归属不变。详见[收口记录](../architecture/reviews/2026-10-18-p3-3-closeout.md)。

**当前剩余与下一步：** P3-3按原冻结范围关闭，不追加新功能、运输或全拓扑压力。P3-2/S2原360秒失败继续后置／开放，不能用600秒诊断替代；P3-4最小身份权限／审计与保留、P3-5所选备份恢复、P3-A整体验收仍未完成。2026-10-18用户已明确允许独立推进原P3-4，保留S2原失败和全部验收门槛；P3-5／A不自动解锁。首批复用认证callback、Scope路由与授权交集，补两位有效调用者的所选越权验证和最小脱敏审计；安全保留按原门槛随后实施。基础SDK／dev99／dev113维持冻结，完整R01–R26和外部采用独立验收。仅本地提交，不推送远端。


**当前增量：** 已封存Coding父级在资源关闭时重复提交子证明：满2,000 Update会被容量拒绝，子投影版本变化又会触发不可逆封存保护。最终仅一处产品模块修复，复用现有完整只读封存校验，已核验封存后跳过两次冗余写入；未封存仍走原Handler，原Agent恢复运输、协议、业务授权和封存保护不变。源码／隔离安装131模块各 **2,526 passed／6配置跳过**；438产品及916测试文件固定，默认发布和原／续接History兼容通过。同包真实Temporal／PG正常及压力 **2 passed／171.032秒**，原Action／效果采纳、整树实际停止、根退休、Worker重启与owned关闭通过。94项夹具／清理另验，此前19组制品校验不变。已放弃父级新增运输方案，其失败、SDK并发封存竞态及失败卷保留。详见[本批验收](../architecture/reviews/2026-10-18-coding-parent-capacity-probe.md)；不外推实际Docker／模型质量。

**当前剩余与下一批：** 本批只关闭“已封存原Parent的资源关闭”子门槛。下一批仅将冻结P3-3要求与已有制品逐项归并，判断剩余具体缺口，预计一批有限证据核对；不从历史“仍open”描述自动扩出新功能、任意History或全拓扑压力。未封存首次采纳容量不由本例证明。P3-2/S2原360秒失败继续后置／开放，P3-4／5／A不自动解锁。基础SDK／dev99／dev113保持冻结，完整R01–R26及外部采用独立验收。仅本地提交，不推送远端。


**当前增量：** 已修复原Coding Run满2,000 Update后停止回执被拒绝、owned关闭失败的实证阻塞。只将原回执／恢复性停止／进程停止证明交给原完整Handler观察，业务phase grant保持原Update背压。源码／隔离安装129模块各 **2,454 passed／6 skipped**；后续仅测试夹具与服务断言变化另验 **88项／0跳过**，不合并为同次全量回归。438产品与wheel／安装字节固定，默认发布／保存History兼容及此前18组制品校验通过。同包真实Temporal／PG **2 passed／58.684秒**，含正常stop基线及2,000 Update后的原停止／效果ACK、显式取消／重复回执、单thread＋turn、根退休、Worker重启和owned关闭。最终review的清理脚本P2经两种冲突Update复现修复，未确认Signal独立保留义务。原正常续跑压力失败与所有夹具失败保留；新业务调用满容量仍可能被拒绝。详见[本批验收](../architecture/reviews/2026-10-18-temporal-coding-recovery-capacity.md)；本批进程peer的Docker清单／Provider为结构化实现，不是实际Docker执行或模型质量。

**当前剩余与下一批：** 只关闭原单Coding Run必要取消／恢复子门槛。下一批核对既有所选Coding父级采纳的原停止／结束路径，在同一原图场景做必要压力取证；只修复实际阻塞，不扩拓扑或业务授权。预计一批定向探针，是否修复依结果。P3-3仍开放，P3-2/S2原360秒失败继续后置／开放，P3-4／5／A不解锁。执行依据为[冻结矩阵](phase3-support-matrix.md)。


**当前证据核对：** 运行时代码仍为 `0fedebe`，未新增功能或重建wheel。原435文件制品的隔离安装HTTP／Temporal／PostgreSQL复验 **3 passed／26.847秒**，审批和未知写各写一次、取消零写；六个宿主关闭、原事件游标、根退休和三个测试schema清理通过，受影响离线检查47项通过。此前16组制品校验有效，原失败保留。详见[冻结范围审查](../architecture/reviews/2026-10-16-phase3-control-evidence-audit.md)。

**当前剩余与下一批：** P3-3基本服务控制已交付，累计命令容量只按已测子集验收；Public Registry强人工证明／根退休、所选native Coding恢复仍缺压力证据。下一批先验证原Registry满2,000 distinct Update后的根退休，复现前不扩运输；预计一批定向探针，是否修复依实际结果。Session／Turn容量仍归P3-2，后置不等于通过。后续执行依据为[第三阶段冻结矩阵](phase3-support-matrix.md)，不新增后端、编排或平台范围。


**前批结束回执增量：** 四类原结束handler经原Run有界Signal／Query观察，保留Scope、epoch、完整证明和严格ACK；不增加grant／准入或执行权威。源码／独立wheel各 **2,340 passed／6 skipped**，434产品一致；默认发布／保存History兼容和此前14组制品校验通过。同包真实Temporal **2 passed／1 failed／24.730秒**：默认Tool满2,000 Update后的实际结束、重启与旧Worker兼容通过；公有原end事实已入库，但后续效果ACK的begin登记仍触及上限，Owner关闭失败。原断言、失败、8条失败History重放及资源义务保留，不能把Run quiescent当作部署退休；完整P3-3不关闭。详见[窄修与剩余阻塞](../architecture/reviews/2026-10-16-temporal-execution-end-capacity.md)。下一批只处理该原begin的正向证据与关闭路径，预计一批定向排查／必要修复，不扩范围。

**当前公有生命周期增量：** 原Run／Parent完整begin与seal handler经有界Signal／Query观察，独占grant、封存／子证明和原release复核保持；坏ACK／端口异常保留未知Owner，仅已核验原handler拒绝可清理未启动义务。源码／隔离安装各 **2,381 passed／6 skipped**，435产品一致，默认配置／保存History和此前15组本地制品校验通过。同包真实 **3 passed／21.426秒**：公有普通2满2,000 Update后一次写入、效果ACK、实际结束、seal、根退休、Owner关闭及重启重放通过；原10c旧end和dd543旧公有helper兼容分别通过。后者严格使用旧SDK／Worker重放，不表示当前SDK接受旧selected发布。构造器指纹119失败／2错误已修复，另一次源码180秒组超时原因未确认，单项及同产品全组复核通过；全部原记录保留。详见[当前验收](../architecture/reviews/2026-10-16-temporal-deployment-lifecycle-capacity.md)。下一批先核对冻结P3-3剩余矩阵和已有证据，预计一批审查，不继续无依据扩运输或新组合；完整P3-3／P3-2及后续门槛不变。

后续执行依据为[第三阶段冻结矩阵](phase3-support-matrix.md)；基础交付与完整第三阶段／M1／R01–R26完成严格分开。同一阻塞连续两批无实质进展时，汇总原因、证据缺口与处置方案，停止无新依据的重复微调。

2026-10-16已完成[PG证据核对](../architecture/reviews/2026-10-16-phase3-postgres-evidence.md)：原360秒失败与600秒诊断的77项原输入及4项摘要／清单哈希有效，四张PG表关联与原停止／关闭证据一致；现有13正常／5故障测试可收集，未重跑服务。用户随后明确批准“允许独立推进P3-3，保留全部验收门槛”；不关闭P3-2，不重开性能专项。

P3-3已有默认关闭的`tasks/events` HTTP分页：原Scope／Run游标、字节前缀返回、原记录连续校验，借用原同步／异步事件端口。事件批次源码非socket 101项与HTTP 3项、独立安装18项与HTTP 3项分别通过，426产品一致，见[事件指南](http-events.md)及[原记录](../architecture/reviews/2026-10-16-http-event-pages.md)。

控制批次增加显式`tasks/approve`／`tasks/reconcile`及非持久`tasks/resume`宿主唤醒，复用原命令／Action及执行权威，该批未修改Engine／Temporal状态机。受影响非socket **122项**、真实HTTP **5项**分别通过；独立wheel **32项**、真实HTTP **5项**分别通过，427产品一致。Local实际进程重启、原回执重提、未知写一次核验及owned关闭排空已验证；原生异步端口为Local适配证据。见[控制指南](http-run-controls.md)及[记录](../architecture/reviews/2026-10-16-http-run-controls.md)，不扩称真实Temporal／PG验收。

根容量批次：公有Temporal Registry2／3／4满容量时，原held-bound根各保留一个纯取消和一个机械唤醒记录；SDK重复drive复用身份，Parent保留停止状态并重新检查子任务，旧ID冲突由原Registry提供有界替代提示。该批源码及独立wheel18模块各 **458 passed**，427产品一致，只有离线／安装证据，见[原记录](../architecture/reviews/2026-10-16-temporal-recovery-capacity.md)。

机械恢复批次：原Parent内部向原child委托本来不另占全局Registry命令，外部SDK新descendant控制仍受普通容量约束。修复公有内部固定SDK Update ID造成的重复唤醒失效，以及Coding可变revision制造新业务命令的问题；保持原epoch、验证和停止意图。源码／独立wheel21模块各 **437 passed**；427产品一致，默认Card／普通声明对照及保存原／续接默认History离线重放通过。真实Temporal独立helper探针源码／安装各 **1 passed**，仅证明普通公有原child三次fresh Update、一条业务回执、工具0次；不是原生Coding或外层Activity授权验收。

原raw Update的真实4096容量探针两轮均 **1 failed**：首轮测试并发超过服务in-flight 10限制，改为4后仍在原Registry的2000 distinct Update上限失败，早于逻辑容量4096，目标满容量取消／整树退休尚未执行。这些失败及owned清理证据不变，见[机械恢复记录](../architecture/reviews/2026-10-16-temporal-delegated-recovery.md)。

**同步预留批次：** 公有2／3／4的七类、无descendant同步reserve通过原Registry Signal／Query运输，复用原校验／状态机；64项观察缓存不删除业务身份，Signal送达不当接受，超时／观察取消保持未知。Session与后代验证不切换。源码及独立wheel34模块各 **806 passed**，428产品一致；默认对照及保存原／续接默认History离线重放通过。扩大回归捕获的Session误路由已修复。

最终隔离安装真实公有普通2／原嵌套树、并发48 **1 passed／126.286秒**：4096条确认、新submit拒绝且原权威不变；原root仍running时保护取消变4097，两个原epoch后代取消，实际Provider结束前保留额度，结束后退休；重复回执、三个Run／Parent与Registry重放及owned清理通过。Activity120／整体180期限未调整。短RPC诊断另 **1 passed**；此前Signal并发4超时、源码32错误文本夹具失败、安装32因Activity120已超时而取消too_late，三项失败分别保留，不冒称低并发或所有场景已通过。

新候选`dist/p3-reservation-20261016/`与先前冻结制品分开，所选实验指纹变化，旧History仍须匹配不可变Worker。没有外部模型／PG调用，不关闭完整P3-3。该批尚未覆盖的人工核验由下述增量补证；其他Update及scoped恢复门槛继续保留，不扩展部署组合。详见[当前契约](../architecture/specs/temporal-recovery-capacity-contract.md)及[本批验收](../architecture/reviews/2026-10-16-temporal-reservation-transport.md)。

**当前人工核验增量：** 公有2／3／4普通容量拒绝后，原Registry可验证原未知普通Tool Action并保留唯一人工确认槽；完整Scope／SDK epoch／祖先与实际调用账本绑定，原Run独立采纳。默认普通Tool无需新增Owner，有Owner时保留原grant检查；正常容量行为不变。零费用、抢槽、重复／冲突、重置、伪造证据、迟到真实回执及等待取消边界已有回归。源码／隔离wheel38模块各 **900 passed**，429产品一致，默认对照与保存History重放通过。

安装后真实公有普通2／显式Owner根Tool在4096容量下 **1 passed／121.59秒**：人工确认前后只写一次，线程实际结束及效果ACK分别保护根额度，恢复后退休；重复回执、Run／Registry重放与owned清理通过。原整体180秒及S2门槛不变；无模型／PG调用。默认无Owner及后代为本批离线／SDK证据，不外推完整服务矩阵。新候选`dist/p3-manual-20261016/`与旧制品分开；其他Update生命周期、scoped／native及完整P3-3仍开放。详见[人工恢复记录](../architecture/reviews/2026-10-16-temporal-manual-recovery.md)。

**当前HTTP／Temporal／PG验收：** 未改产品代码，复用`5646260`不可变wheel。安装后真实审批、未知写人工确认和显式取消 **3 passed／21.370秒**；六个HTTP子进程依次关闭／重启，原Inbox、Scope、命令回执和事件游标保留。审批／核验各真实PG写一次并adopted，取消零写；原Run／Registry重放、退休和owned关闭通过，最终测试schema已只读确认删除。源码与安装受影响检查各 **47 passed**，429产品及旧制品无漂移。首轮2失败保留，其未完成PG证据继续保留；修复的是测试lifespan和原异常保留，不新增执行封装。详见[本轮记录](../architecture/reviews/2026-10-16-http-temporal-acceptance.md)。下一批只核对其余必要容量恢复边界，预计一批定向审查／必要修复；不关闭完整P3-3或解锁P3-4／5／A。

**默认scoped取消批次：** 原Registry满正常容量后，每个原submit目标最多保留一次纯cancel，原身份不删，总记录至多正常容量两倍。七类同步Run预留使用原Registry的有界Signal／Query；Session保留原Update，仅精确识别旧Worker后才走其旧Update，Signal后未知／超时／等待取消均不回退。源码／隔离wheel51模块各 **1,131 passed**，430产品一致；默认Card／普通发布等值及保存原／续接History重放通过。

安装后真实Temporal两场景 **2 passed／123.093秒**：默认4096正常记录拒新提交，原首次取消变4097，重复回执、新ID拒绝、quiescent及Run／Registry重放通过；不可变基础SDK旧Worker使用Update且零Signal，实际History可重放。owned关闭通过，无模型／PG调用。开发期6项SDK夹具失败和3项Session误路由RED保留，已修复；旧Worker测试的失败清理亦已补齐。旧制品不变，完整P3-3及P3-2原门槛不关闭；该批未验的drive由下述增量补证；scoped人工核验与其他Update生命周期继续待验。详见[本批记录](../architecture/reviews/2026-10-16-temporal-scoped-cancellation.md)。下一步只审查剩余必要恢复路径的可复现阻塞，不扩展功能。

**当前默认scoped机械恢复批次：** 原Registry提供稳定drive身份与有界碰撞替代，满容量每个原submit目标保留一次drive；默认Parent重复恢复经Temporal patch保持旧History语义。容量候选源码／安装各1,169项，安装后真实Session图满4096恢复及不可变旧Worker重放 **2 passed／133.942秒**；原保存检查两次失败后，同一drive恢复成功，根消息只写一次，Turn释放及owned关闭通过。首轮1失败／1通过的测试观察错误及原记录保留。

最终包仅补hint Query的SDK NOT_FOUND→RALF NotFound，其他错误不变；源码／安装各 **1,171 passed**，430产品一致，默认发布与保存History兼容通过。实际空Scope **1 passed／0.840秒**，Registry未创建；先前成功路径经代码对照限定复用，不合并为最终包同次完整矩阵。完整P3-3仍开放；随后原Action审查发现下述默认工具结束证据P1，先修复这一恢复安全前提；该批scoped人工核验容量尚未实施，由下述增量补证。native无需另增Registry槽，其原候选／fence和其他Update生命周期门槛保留。详见[本批验收](../architecture/reviews/2026-10-16-temporal-scoped-drive.md)。

**最新默认工具结束证据修复：** scoped人工容量审查先复现P1：默认无Owner的Tool A超时并人工确认效果后，Tool B成功会错误清除A的实际结束义务。新Run通过Temporal patch逐Action保留义务，其他工具／核验不能代为清除；父任务保持原额度。源码／独立安装各 **1,176 passed**，430产品一致、默认发布及保存History兼容通过；同包真实Temporal **2 passed／19.339秒**，分别是新Run保护验证与旧基础包风险基线，含线程实际结束、Worker重启、原回执、History重放及owned关闭。首轮测试启动竞态2失败保留，未改产品或期限复验。

**旧无标记History没有追溯修复**，原基础wheel保持不变；旧行为重放通过不代表安全。新包 `dist/p3-tool-end-20261016/` 仅保护新标记Run；无Owner超时线程即使实际退出，缺原History结束回执仍保留义务，不新增人工清除接口。默认Local不受影响。该批scoped人工容量未实施，由下述增量补证；完整P3-3及旧Run处理门槛仍开放，P3-2原360秒失败与后续阶段不变。详见[本批记录](../architecture/reviews/2026-10-16-temporal-unowned-tool-end.md)和[精确制品说明](releasing.md#temporal-工具结束证据补丁)。

**最新scoped原Action人工恢复容量：** 普通预留明确拒绝后，原Registry经现有CONTROL只读核验原SDK启动／排程、Scope、请求、Action和执行epoch，再为原普通Tool保留唯一确认槽；重复回执携带原epoch绑定，作用仍由原Run采纳。Scheduled-only不当作执行或停止证据，Owner仍需原grant，native和旧无标记不安全Run不获豁免。总身份上界为3C+M原Action库存，不声称每Run固定4096。

最终源码／独立安装各 **1,233 passed**，431产品一致、默认发布与保存History兼容通过。安装后真实默认scoped图child满4096核验、重复回执、父额度保留、线程结束、Worker重启、三History重放及owned关闭 **1 passed／129.402秒**。首次121.445秒因既有child的depth启动字段被拒，第二次123.039秒因测试变量覆盖启动函数失败，均保留；仅必要格式兼容与测试修正，原180秒及其他门槛不变。最终制品 `dist/p3-scoped-manual-final-20261016/`；此前11组已验收制品哈希不变。源码／安装／SDK服务不合并为HTTP／PG矩阵；无真实模型调用。完整P3-3、Run／Registry其他Update与History生命周期、旧Run处理仍开放，P3-2原失败及P3-4／5／A不变。见[验收记录](../architecture/reviews/2026-10-16-temporal-scoped-manual-recovery.md)。下一批只核对剩余必要控制生命周期，预计一批定向复现及必要修复，不扩展后端或部署组合。

**原Run控制运输收尾：** 旧不可变包在同一Run重复2,000次Update后首次取消真实失败（1 failed／9.642秒）。新窄修仅以原Run Signal／Query传输cancel、drive、人工reconcile，完整复用Run／Parent handler和原回执；64观察缓存不删除业务身份，送达后未知不回退。源码／隔离安装60模块各 **1,272 passed**，432产品一致。相同wheel的单Agent和旧Worker兼容分别通过；图父子各2,000次Update后取消、整树停止、重启、原回执及三History回放独立 **1 passed／16.672秒**。两次测试夹具失败和一条动态导入warning保留，不拼成单次完整全绿。默认发布／保存History兼容及此前12组制品哈希通过。交付制品`dist/p3-run-command-20261016/`，详见[记录](../architecture/reviews/2026-10-16-temporal-run-command-capacity.md)。仅此必要控制子集闭环；native／end-ACK、Registry强核验、Session和History生命周期仍待，完整P3-3／P3-2及后续门槛保持。下一批只核对这些剩余入口中实际阻塞必需取消／恢复的路径，不新增功能。

**原Registry人工证明运输收尾：** 旧不可变包在4096身份＋2,000次Update后，原工具首次人工核验真实失败（1 failed／121.330秒）。新窄修复用原异步reserve／CONTROL证明、原子Action槽和原epoch；64观察中pending不驱逐，未知送达不回退。源码／隔离安装62模块各 **1,316 passed**，433产品一致。同包压力场景 **passed／126.946秒**；旧manual Worker兼容独立 **1 passed／13.993秒**，零新manual Signal。首轮兼容夹具失败及六个失败原History诊断回放保留，不拼成单次完整全绿。新制品`dist/p3-manual-transport-20261016/`，此前13组制品不变，见[记录](../architecture/reviews/2026-10-16-temporal-scoped-manual-transport.md)。仅此门槛子集闭环；已授予Tool／native／Session的首次结束ACK、其他Registry证明及History生命周期仍待，完整P3-3／P3-2不关闭。下一批优先复现原已授予Tool的结束ACK，预计一批定向复现、必要窄修和恢复验收，不增加功能或部署组合。


**当前优先级（2026-10-16 用户指令）：先保障基础能力，避免过度开发。** 先修复安装、模型与工具、单 Agent、基础 Workflow、上下文、记忆／RAG及恢复主链路；已有能力通过默认实现和定制示例复用，不新增封装。Temporal Coding Session性能专项后置；下方失败和所有未验收项保留，不把调整优先级算成门槛完成。起步路径见[基础能力入口](basic-capabilities.md)。

2026-10-16 基础SDK集成回归：`b871f61` 修复工具缺参、默认值及实时签名变化的公共采纳边界，保留原合法Schema／Manifest与审批恢复；首用、Session／配置和默认本地备份步骤已同步。一次完整离线源码回归 **12,749 passed／838 skipped，零失败／错误**，425产品／862 Python测试前后哈希一致，另2个JSON夹具与固定提交一致（合计864测试／夹具），Ruff／格式检查通过。跳过原因及独立安装的有限范围见[基础回归记录](basic-capabilities.md#基础修复的完整离线回归)。本批没有新增真实模型质量／外部服务验收，不覆盖下方保留的S2原360秒失败，也不关闭第三阶段。

2026-10-16 P3-2/S2原360秒验收仍未完成（ec0ebe4原首项1 failed／386.753秒）。用户授权的同包600秒独立诊断1 passed／456.329秒：两Turn均succeeded／released，四Tool及效果采纳、物理停止、原正ACK、两root退休和安全清理通过；首submit到第二成功Advance为432.497075秒，不替代360验收或模型质量证据。另已修复根TemporalRuntime注册getter在单次release校验内替换已检查组件／方法的P2缺口：保留原full，以静态descriptor／code及原owner pins封闭出口；新增10项、冻结32模块628 passed、独立安装10模块171 passed，默认完整canonical及原／continued默认History离线兼容通过，425产品／863测试无漂移。该新代码未复跑真实服务，不能借用旧包600诊断判通过。其余十二正常／五故障不解锁，P3-3／4／5／A保持原状态。下一批继续以完整Tool／CONTROL调用定位累计成本，先验证成组收益，再决定原360复验；不扩大范围或修改门槛。详见[整链证据](../architecture/reviews/2026-10-16-coding-session-critical-path.md)及[绑定修复](../architecture/reviews/2026-10-16-temporal-release-reentrancy.md)。仅本地提交，不推送。

`04c512c` 后的成本审查未产生产品变更：快速复制已复现原拒绝行为差异并否决；节点双读并发缺显著收益证据，纯库存bulk尚缺常量纯度证明。完整Tool的正向离线链不能以初始化PG／简化Authority夹具替代。没有新实际服务运行或阶段门槛关闭，原期限和范围保留。详见[候选复核](../architecture/reviews/2026-10-16-coding-session-critical-path.md#绑定修复后的成本候选复核)。

以下为各冻结快照的历史证据；以本段及最新验收记录为当前执行依据。

2026-10-16 当前拓扑归并候选：仅exact Coding4普通JSON完整请求，Coding拓扑复用首次已完整解析的全部叶绑定；公开拓扑、隐藏Agent、原结构／并发、末轮独立全组和Scope验证保留。新增18项通过，完整请求冷包CPU下降32.2%，独立绑定／Runtime基本不变；未据此宣称业务提速。424产品／859测试已冻结，全部Temporal回归3707 passed／589配置依赖skipped，独立安装212 passed及默认canonical／保存History离线兼容通过；原360秒首项本候选正常复验仍1 failed／392.537秒：四Tool最终成功及效果采纳、两root退休、两Turn完整ACK和owned关闭／安全清理均成立，但第二Turn为期限取消而非成功；S2／P3-2保持开放。下一步仅定位最后工具之后的实际未完成步骤，不将完整尾部猜测为observer成本。其他十二正常／五故障未运行。详见[当前验收记录](../architecture/reviews/2026-10-15-temporal-deployment-sessions.md)；下方为各快照历史证据。

2026-10-16 当前候选：已归并exact Coding4普通JSON输入的同步绑定验证，保留原Scope完整校验、默认／旧协议／自定义输入回退及native逐请求fresh事实；无跨请求缓存。冷包完整绑定链CPU约下降23.7%，完整Runtime基本不变，不外推业务性能。全部Temporal回归3689 passed／589配置依赖skipped，独立安装194 passed，默认完整canonical及默认保存History离线兼容通过；424产品／858测试前后无漂移。唯一原360秒图首项正常复验1 failed／435.464秒；四Tool最终成功且效果全部adopted、两root退休，但整体期限已取消业务，第二Turn缺末end／Advance，owned关闭失败，schema依原Session义务保留。其他十二正常／五故障未运行，S2／P3-2仍开放。详见[本批验收记录](../architecture/reviews/2026-10-15-temporal-deployment-sessions.md)。下方各checkpoint为历史证据，不覆盖本段当前状态。

2026-10-16 最新checkpoint：修复诊断生命周期后，原360秒首项仍1 failed／392.302秒，424产品／857测试无漂移；前三Tool成功、第四child已启动但Tool未调度。两root均退休、Session start/end ACK完整，第一Turn成功／第二Turn取消，owned关闭与安全清理通过，不能判两Turn业务成功。CPU质量首次完整通过（fault0／incomplete0）：含关闭窗口328.620 CPU秒中，Manifest重建64.167秒、composition验证60.179秒、Coding验证28.097秒为互斥成本，大部分发生在关闭前；未覆盖74.179秒。原History离线重放／只读Query计数通过且State不变，单node仅Coding3／composition3，下一步核查成本较高的Registry调用链，不将inclusive相加或继续盲目微调。S2／P3-2未关闭，其余十二正常／五故障未运行，600秒诊断未授权／执行。见[最新验收记录](../architecture/reviews/2026-10-15-temporal-deployment-sessions.md)。下方514.670秒及其他结果保留各自历史范围。

2026-10-16 最新原图CPU v2诊断已终态：1 failed／514.670秒，零错误／跳过，424产品／857测试无漂移，未改变原360秒业务期限。前三Tool及candidate成功，第四Tool在关闭准入后拒绝、无candidate；effects3 adopted＋1 dispatched，两root仅一条退休，assembly关闭失败而Worker退出，schema依原义务保留。CPU采样fault1／incomplete5，全部排名和残差归因不采纳。诊断空stack累计历史线程的缺陷已RED复现并修复，保留64并发和其他限额、补固定首fault原因；四模块76项通过，独立关闭回调联合检查25项通过，未新增服务采样或修改产品。不从该复现反推旧fault唯一来源，下一步须先取得有效关键路径证据，不再按关闭后拒绝猜测源码漂移或叠加微优化。S2／P3-2保持开放，其余十二正常／五故障未运行，600秒诊断未授权／执行。详见[当前验收记录](../architecture/reviews/2026-10-15-temporal-deployment-sessions.md)。以下成本与离线证据保留各自快照范围。

2026-10-16 当前P3-2仍由原360秒图编排验收阻塞。冷包完整Runtime对照已否定helper-guard优化（18.456→19.931ms／次），未进入产品；批量指纹与复用SCV也因未证明足够收益且增加变更检测责任而不实施。原CPU诊断只覆盖约47%的进程CPU，剩余约195.532秒未归因。原匹配Worker已通过199事件保存History离线重放，并在同一ReplayState上完成一次约10.052ms的SDK只读Query，完整State／publication／命令序列不变，0服务／模型；不作实际服务或完整性能验收，异常cProfile耗时撤回。下一步补原Worker关键路径计数覆盖，不继续盲目微调。原其余十二正常／五故障仍待验，独立600秒诊断仍未授权／执行。见[当前结构审查](../architecture/reviews/2026-10-15-temporal-deployment-sessions.md#v21-验证成本结构审查2026-10-16未形成新产品候选)。

2026-10-16 修复既有事件订阅对waiting_input的错误拒绝：同步／异步follow保持等待，真实Local＋SQLite观察断连不改变原Run，Engine重启后按原游标接收完整后续事件和一次input_answered。新增6项，受影响5模块81通过；独立安装38通过，424产品／855测试无漂移，完整默认canonical及默认保存History离线兼容通过。仅现有观察路径兼容修复，没有新增HTTP端点；P3-2保持开放，完整P3-3及后续门槛未验收。见[修复记录](../architecture/reviews/2026-10-16-input-event-observation.md)。

2026-10-16 新增Coding4恢复幂等窄修：原unprepared已采纳但stop_needed排空后，原admitted-stop调用重复相同回执可返回原ACK，不添事件／权限／结算；完整身份与namespace及无原生grant／回执检查保留，首回执、外来／变更证据仍拒绝，unknown不释放。新增22项，受影响20模块402通过，另8个协议模块98通过；独立安装63通过，424产品／855测试核对无漂移，完整默认canonical及默认保存History离线兼容通过。旧Coding History仍需原匹配Worker，不能据旧路径行为保持声称选中Coding指纹相同。原360秒场景仍失败，600秒诊断未授权／执行，S2／P3-2仍开放。见[当前修复记录](../architecture/reviews/2026-10-15-temporal-deployment-sessions.md)。

2026-10-16 结构审查未形成新产品候选：完整双Runner Runtime少一次外层copy的私有ABBA未显示收益（18.839→19.756ms／次），已放弃；原交接包含必要Context／Model／physical-stop／register／approval，未找到秒级空等可删。原SDK Importer内的纯node identity暖调用约4.9–5.5ms、与host结果相同，不能代替完整Query测量。未重复实际场景、未改产品或期限，S2／P3-2仍开放。独立较长窗口诊断已提出用户澄清，尚未授权／执行，且即使通过也不关闭原360验收门槛。细节见[审查记录](../architecture/reviews/2026-10-15-temporal-deployment-sessions.md)。

2026-10-16 v21／`e6726c5`正常首项已结束：1 failed／455.001秒，零错误／跳过；424产品及854测试前后无漂移。整体360秒取消第二轮，第二approve180尚未到期。前三Tool成功且candidate已接受，第四实际开始、21.029423秒后为definition_mismatch且无candidate；首seal→正Advance Completed ACK19.594258秒。两root仅一条退休，effects3 adopted＋1 dispatched，assembly关闭未成功，schema按原未退休／Session证据／未采纳写门槛保留；Worker退出不替代关闭。其余十二项正常组合及五项故障未运行，S2／P3-2仍开放。停止同版本重复运行及尾部小修补，下一批复用既有CPU证据审查工具阶段和交接的完整验证成本，不扩大范围或放宽期限。详见[验收记录](../architecture/reviews/2026-10-15-temporal-deployment-sessions.md)。

2026-10-16 v21窄候选：仅Coding4 Session observer的后代只读集合合并重复Session验证，原Run／Registry／Start／祖先及逐后代session_proof读取不减；新独立raw七事实与Runtime出口后才返回。三后代真实对照结果及全部非Session Counter相同，Session组15→1；最终23模块368 passed／58.66秒，零失败／错误／跳过，1278产品／测试前后无漂移。独立审查及格式检查通过；独立安装四模块73 passed／20.65秒，默认完整canonical及保存History离线兼容通过，424产品／854测试核对无漂移，Provider0／服务0。随后实际首项未通过，见上方；S2／P3-2仍开放，不从夹具次数推导实际提速。详见[验收记录](../architecture/reviews/2026-10-15-temporal-deployment-sessions.md)。

2026-10-16 CPU-only诊断已结束（产品仍为v20／`49d26d8`）：1 failed／453.198秒，零错误／跳过；原整体360秒取消第二Turn。前三Tool成功并有candidate（48.107700／42.299957／44.522015秒），第四Tool20.742248秒为definition_mismatch、无candidate。第一seal至正Advance Completed ACK为21.705067秒；两root仅一条退休、held1，首次close为CloseIncomplete，最终RPCError，schema因未退休root、未确认Session关闭／证据及unadopted write保留。其余十二项正常组合和五项故障未运行，S2／P3-2仍开放。此前正常428.761秒与SDK／RAISE诊断314.926秒保留各自范围，不作跨样本性能比较。

整个Worker计数窗口（含关闭）为370.689625 CPU秒／416.570039墙钟秒；`_current_manifest` 6062次、110.207923 CPU秒，`validate_release` 6147次、inclusive 128.445344 CPU秒，嵌套值不能相加。计数faults0／incomplete0；仅覆盖固定host code，projection未观测为null，不能称CPU为零或据此归因完整关键链。纯Unicode／ASCII分支ABBA的完整Runtime收益仅2–5%，已放弃；广义raw live-pins缺完整等价证明，不实施。随后窄descendant候选的实现与检查见上方v21，实际门槛尚未通过。详见[验收记录](../architecture/reviews/2026-10-15-temporal-deployment-sessions.md)。


2026-10-16 v20源码候选：仅exact Coding4／actual CONTROL／完整固定child的只读observe，已接入封闭Session身份读取；原完整Activity入口、所有Run／Registry／Start／祖先／compact／当前child读取保留，末独立raw Session七事实后才返回。主RED已确认原结果和非Session Counter相同，再由原6组变2组；默认/native逐请求fresh、其他mode、未pin和旧协议保持。新增取消finally清理、逐await拒写端口和完整身份／source pins，私有helper不提供Session权威。采样频率变化已写入实验契约，匹配不可变Worker恢复旧运行。同次135模块回归1986 passed／289 skipped／106.38秒（-Werror），1274产品／测试文件前后相同，独立审阅无P1／P2，Ruff／格式／空白检查通过。安装11模块173 passed／43.01秒，默认完整canonical及原／continued保存History离线重放通过，424产品与850测试副本前后相同、全部导入来自安装。源码本地提交 `49d26d8`；真实首项已结束，1 failed／428.761秒，424产品与850测试前后无漂移。整体360秒取消传入SDK Update；前三Tool成功且原结果已接受，第四业务子Workflow已启动但Tool尚未调度。第一Turn正Completed ACK已取得；第二Turn末observe缺end ACK。三条效果adopted、两业务root退休仍不代Session关闭，schema保留。S2／P3-2未关闭，其余十二项及五项故障未运行。下一批先以既有有界SDK／Worker计时定位实际耗时，不再依夹具计数盲目微调或重跑。


历史诊断checkpoint（2026-10-16，`d9bae41`，产品仍为v19）：唯一原图1 failed／482.320秒，424产品及847测试副本前后无漂移；整体360秒取消，首Turn成功、前三Tool成功，第四Tool返回definition_mismatch、无结果候选。首次close是原任务实际返回CloseIncomplete，非外层等待超时；未知leaf的handler／call-end ACK已齐，但缺原业务结果，effects仍3 adopted＋1 dispatched，仅1／2 root退休，schema正确保留。独立关闭缺陷未证明，停止按关闭报错本身叠加修复。S2／P3-2仍开放，其余十二项正常组合和五项故障未运行。当时拟实施的封闭CONTROL身份读集已在v20实现，实际首项结果以上方及验收记录为准；native逐请求fresh与原360秒门槛保持。详情见验收记录；以下v19首次运行及更早记录保留各自范围。


2026-10-16 v19源码收尾候选：仅已完成原Activity完整验证、child namespace／原始与当前epoch全固定的Coding4 CONTROL只读observe，使用私有验证入口归并冷初始化中的Runtime重建。原SDK形状完整控制链的Runtime full端口76→37；全部原SDK读取Counter、六组Session七事实及返回结果相同。专用入口自身使用真实Runtime固定Manifest完整入／出口，逐await原身份／源码pins不变；权限／原生readset拒绝，错误或取消清除snapshot。缺type／非CONTROL、其他mode／未pin及旧3仍走原类。新增15项纳入同次132模块回归：1956 passed／289 skipped／93.30秒（-Werror），1271产品／测试文件前后相同；独立审阅、Ruff、格式与空白检查通过。安装八模块143 passed／29.94秒、默认完整canonical及原／continued保存History离线重放通过。最新实际为下段v19，S2／P3-2未关闭。

v19实际checkpoint（本地 `4d72895`，原冻结安装）：原图首项1 failed／466.580秒，零错误／跳过，424产品无漂移。第一Turn成功，root start→seal185.594112秒，seal→Session UpdateCompleted正ACK约21.855秒；前三Tool均成功，46.705303／46.799534／44.210528秒。第二Turn第四Tool已启动，整体360秒取消先到，最终runner_outcome_unknown且无结果候选；第二root未seal，不能将三笔native提交当作两Turn成功。其余十二项正常组合及五项故障未运行。

v19两次关闭超时均在原 `_coding_stop_task`，尚未到Session close／Worker shutdown；通用错误文案不能定位Worker故障。四条native资源已物理停止／fence，但一条write仍dispatched、原stop call缺end ACK；仅1／2 root退休，assembly关闭失败，schema按证据门槛保留。fixture的workers_exited仅指其子进程退出，不证明assembly Worker关闭或原调用fence。v18关闭通过属于另一快照，不覆盖本次失败。现有保存堆栈不能区分原stop Update、后置fresh与Parent adoption，本批已补原失败边界的静态await链诊断，四个直接受影响模块37 passed／61配置依赖跳过；产品424文件与v19冻结源码相同。下一步据该诊断定位；不盲目重复全图或放宽期限。

历史验收checkpoint（2026-10-16，v18／本地 `85dce98`，metadata仍dev120）：Coding4 Session封闭整树读取与同次关闭末轮纯physical-pending消解已实现并经独立审阅。131个受影响模块1941 passed／289 skipped／88.74秒（-Werror），1270产品／测试文件前后相同；安装七模块128 passed／22.33秒、零失败／错误／跳过，424产品及846测试副本前后相同、所有导入来自安装。默认完整canonical与原／continued保存History离线重放通过，Provider0／服务0，不代表live continuation；跳过不作实际服务验收。

v18原图首门槛仍1失败／390.395秒、零错误／跳过。第一Turn成功发布，首root start→seal203.202694秒、seal→Session end记录接受21.812938秒。三个Tool均成功并保存候选，耗时45.936381／49.222193／57.774631秒；第四child注册与原360秒取消交错，未成功启动、无第四Tool。owned关闭本轮成功，两root正退休、Session与原树／资源证据通过，schema按原规则安全删除；不能据此宣称内部typed-pending分支实际命中。仍未满足整体期限，其余十二项正常组合及五项故障未运行，S2／P3-2与第三阶段保持开放。下方v17及更早记录保留各自历史范围。

三子树主RED在原v17上为13组重复Session事实；新路径保留每项Run／Registry／Start读取和相同证书，以独立raw SDK七事实及完整出口验证，19项定向检查通过。关闭合法原夹具RED与18项新增检查覆盖晚到停止、资源producer、硬错误／缺ACK／unknown／原资源和子节点消失、旧3保持。实际History不包含Query返回或私有分支遥测，不能把夹具13→1当作实际RPC量或速度改善。下一步仅定位现有执行／交接的剩余耗时，不扩功能、不缓存权限、不提高原80／60／180／360期限。逐快照证据见[验收记录](../architecture/reviews/2026-10-15-temporal-deployment-sessions.md)。

当前验收 checkpoint（2026-10-15，v17／本地 `a4cfc38`）：S1 普通 Session 已验收；P3-2 的 S2 Coding Session 仍开放，P3-3／4／5／A 尚未关闭。最终受影响回归959 passed／193 skipped／55.06秒（-Werror），跳过不作实际服务验收。独立安装五模块91 passed／11.39秒、零失败／错误／跳过，424产品及844测试副本前后相同；默认完整canonical及原／continued保存History离线重放通过，Provider0／服务0，不代表live continuation。

v17实际graph-sequential仍1失败／432.08秒，零错误／跳过。第一Turn成功发布，第二Turn第四child已启动，但未批准／未调度Tool便触发原360秒整体期限。前三个Tool均成功（48.236686／43.243227／47.418934秒），第一root成功、第二root在清理取消后以failed退休；两root均正退休、held0，不能代替Session关闭。第二Turn末observer有start无end，原ACK未清；owned关闭先CloseIncomplete，退出Worker后的重试RPCError，schema保留。缺少Registry的Session close回执直接触发保留规则，尚未进入State重建，不将其称为新codec／State缺陷。其余十二项正常组合与五项故障未运行。

本批只归并既有只读验证：Runtime完整检查移到原group边界，固定child的observe省去桥内重复父验证，原生逐请求fresh、首／末完整证据及原80／60／180／360期限保持。实际首root start→seal191.984926秒、两Tool交接33.603793秒、seal→Session ACK24.222412秒；比v16单次样本略短，不能推断因果或稳定性能。当前局部优化不足以关闭整项。下一批核对同一只读树内重复Session身份读取及上游physical close责任，先明确封闭读取／独立出口验证边界，再做必要修复；不新增功能、缓存权限或放宽未知／停止／ACK门槛。逐快照证据见[验收记录](../architecture/reviews/2026-10-15-temporal-deployment-sessions.md)。

执行约束更新（2026-10-15）：按用户指令固定第三阶段范围、优先收尾，当前只执行[冻结清单 P3-1 至 P3-5／P3-A](phase3-support-matrix.md#收尾范围冻结2026-10-15-用户指令)。S1 普通 Session 功能子集已验收，P3-2 的 S2 与所选集成门槛仍待；不新增功能矩阵、适配器或独立重构专项。本条调整开发优先级，不变更以下已验收状态，也不代表第三阶段已完成。

工作区 S1 checkpoint（最终 v6 候选）：显式 `enable_sessions=True`、`deployment_sessions=True` 与部署准入策略已接通普通 Session 的 publication4／Registry4，旧默认选择保持。v6 补齐 closing 期间原 factory 的 evidence ACK 维护通道；每次机械 release 使用 fresh SDK Update ID，原 root／certificate／payload 不变，退休幂等仍由原 Registry History 保证。424 个产品文件在冻结源码、wheel 与安装中一致；v6 默认完整 publication 等值、原／续接 History 离线 replay 通过，新增 Provider 调用为零；live continuation 仍沿 v4 独立证据引用。

实际 SDK 证据分版本保留：v4 默认 60 秒的九种既有普通编排 9 passed、专用 3 秒超时恢复 1 passed、容量场景 1 passed；v6 最小审批／重启链路 2 passed／40.67 秒，全新 Runtime／Client 恢复已 seal 未退休原根及退休回复丢失 1 passed／27.23 秒。v6 债务两项同次 2 passed／84.06 秒、零失败／错误／跳过：每项两次 Turn／物理写入，unknown 及 ACK 债务期间保持 busy／根占位，原实际停止与 ACK 后才退休／发布；owned 关闭未完成时保留 receiver 与资源，按既有契约各两次关闭后排空并关闭一次。既往关闭入口、observer 晚回执、1 秒故障夹具和失败 Update ID 重放记录分类保留，不以复验覆盖失败。

回归出处分开登记：前一冻结 `candidate-full` 完整回归为 12083 passed／805 skipped；v5 受影响 Temporal 为 3175 passed／571 skipped；v6 release 相关 24 模块为 438 passed／90 skipped。这些结果不相加，不宣称当前全量通过，跳过不算实际验收。S1 普通 Session 功能子集关闭，S2 已实现、实际 SDK 门槛仍待通过，Temporal＋PG 集成、P3-2／第三阶段尚未关闭，P3-3／4／5／A 不变。接口与剩余门槛见[固定 Session 计划](superpowers/plans/2026-10-15-temporal-deployment-sessions.md)。

S2 的既往 Agent／sequence 两Turn证据及各候选失败记录均保留在本批验收记录，不拼接为当前十三项矩阵通过。当前状态以上方v17 checkpoint为准。

以下 Dev120 段落描述已提交基线及其当时边界；不覆盖上述 S1／S2 checkpoint 的有限验证结果。

Dev120 已将显式公共 deployment3 接入既定 Temporal Coding Agent／sequence、有界图、Team／Dynamic 与递归组合，和 ordinary2 共用同地址 Registry 容量。原 Run／Parent History 继续拥有审批、native grant、效果与预算；原树闭合和独立 ACK 证明控制退休，unknown、零费用占用与实际 handler 责任保持。子事实通知、紧凑身份／CONTROL 和 fresh-owned publication 减少重复工作；最终完整验证及 SDK 身份门禁保留，稳态只读 read-set 的明确边界见[本批验收](../architecture/reviews/2026-10-15-temporal-deployment-coding.md)，不新增权限缓存或即时 read-auth 撤销能力。

v30 完整离线重新执行全部12651个唯一节点：11847 passed／804 skipped／0 failed／0 errors，430.21秒，无通过复用或未执行项；804跳过不代实际验收。之后4个测试文件修订另有92项定向检查通过，产品416文件未改，不相加为新全量。独立安装416产品字节一致，209个已加载模块全来自安装；dev119默认完整发布、原History重放／续接与新增Provider调用0通过。原安装normal矩阵13项通过／1项失败保留，修订后并行owned-close的独立normal单项1 passed／152.70秒，前后pins、真实故障回执和保留门槛通过；这是两次运行，不是同次14项全绿。测试仅按公开aclose契约允许最多2次恢复调用，原300秒总界／每次80秒保持，不宣称已证明v30的精确根因。原Assembly和Workers结束，unknown Root仍按原占位与恢复资料保留。

历史拓扑、真实Docker及失败记录按对应冻结版本分别保留；结构native peer不新增模型质量或延迟SLO结论。公共SDK Session-coordinator准入仍未实现并保持拒绝，S1设计／私有纯DTO不启用publication4，Coding Session仍为S2必需工作。批次2、第三阶段、完整R01–R26／R13及跨宿主／通用质量门槛未关闭。最终文档与metadata须另行打包记录新出处，不能冒称与v30完整public快照逐字相同。

## Dev119 与此前批次记录（历史范围）

Dev119 已实现普通 Temporal 部署的公共 v2 入口：`TemporalRuntime(admission_policy=...)`、Engine、Profile／JSON／TOML 与同步／异步策略工厂复用原 `DeploymentAdmissionPolicy`。原 Registry 原子保存首个完整请求、Manifest、Activity timeout 和队列；相同 Scope／命令／请求先查原接受记录，再校验新发布，不确定 reserve／start 回复不会换根、换 epoch 或释放占位。原 Run／Parent History 记录真实 Activity 开始／结束及不可逆闭合证书；Registry 自身的 SDK 校验 Activity 核对原树后幂等退休额度。所选普通 Agent、顺序、图、Team、Dynamic 与嵌套范围已完成冻结源码和独立安装验收：每套 46 个受影响模块的 953 项检查、27 项公共 v2 实际服务与 17 项私有 v1 实际服务均零失败／错误／跳过。410 产品文件在源码、wheel 与安装中一致，48 个测试模块固定；原 dev118 默认 Profile／Manifest／orchestration 等值，源码和安装分别重放并续接原 History，新增 Provider 调用为 0。owned 业务、Registry、Worker 与专用服务已关闭，最终出处见[本批验收记录](../architecture/reviews/2026-10-15-temporal-deployment-public.md)。

内部 worker-only v1 保留只占位、不释放的旧语义；公共 Engine 明确拒绝 v1，已有同地址 v1 Registry 不会被替换或自动升级。未选择部署策略的默认发布及原请求／History 兼容已按原版本验证。所选部署模式的 Coding 物理关闭与 SDK Session-coordinator Turns 尚未接入，继续明确拒绝并保留为批次 2 必需项。批次 2、第三阶段与完整 R01–R26 未关闭；本批没有新增模型质量或独立采用结论，仅允许本地提交、不推送远端。见[公共契约](../architecture/specs/temporal-deployment-public-contract.md)与[支持矩阵](phase3-support-matrix.md)。以下 dev 段落保留各自当时的交付范围。

Dev119 另补齐已封存、仍占位根的恢复：Registry 退休 RPC 恢复后，`await engine.drive(run_id)` 核对原信封与 SDK 身份，发送新的精确重复 seal Update 唤醒原 History 的释放重试。证书不变，不复活业务，也不由 Facade 直接释放 Registry；当前终态不代表额度已退休，须查看部署诊断。该 P2 已有真实 RED→目标 GREEN，并纳入最终公共服务矩阵。Parent 取消回执的 `remote_stop_confirmed=False` 要等待实际后代结束；已完成 Action 的 effect ACK 延后沿原 `drive` 恢复，不能把 `reconcile(query=True)` 当作重试 ACK 或业务工具。

本批真实零费用写／ACK 恢复窗口使用测试专用 SQLite 效果证据适配器，其他确定性用例使用默认组件；没有模型、PostgreSQL 或 Docker 调用，不新增 PG 阶段验收或模型质量结论。无 SDK 边界检查最终为 53 passed／68 skipped；最终 sdist 字节／SHA 记录于私有 `final-acceptance.json`，由 root 最后核对；随本地提交交付，不推送远端。

Dev118 将内部所选 Worker 的部署准入接入原 Run／Parent SDK 执行。业务 Activity、选择和子派发前核对原 Registry claim、实际 namespace UUID、原 SDK epoch 和有界原 Parent 祖先；Agent、顺序、图、Team、Dynamic 与嵌套后代共用一个根槽位。所有注册业务 Activity 均受门禁保护，原 handler 请求和 SHA 保持，受管理 Context／limits／completion／Session 写入继续沿原阶段契约。默认发布保持兼容。冻结源码与独立安装各通过 814 项受影响检查、17 项实际 Service；最终出处记录在[本批验收登记](../architecture/reviews/2026-10-14-temporal-deployment-dispatch.md)，不称为本批全量回归或新模型质量验收。

Dev118 当时公共 Temporal Engine／Profile 仍拒绝启用部署策略。不确定启动／重复回执恢复、Coding 物理关闭、Session coordinator 准入、原树／unknown／辅助阶段／真实 handler 闭合证明及安全释放为当时的必需下一交付；当前公共普通 v2 进度以本页 dev119 和其验收记录为准。见[调度契约](../architecture/specs/temporal-deployment-dispatch-contract.md)与[准入指南](deployment-admission.md)。

Dev117 在原 CommandRegistry History 增加部署准入基础：固定完整策略与 namespace、部署隔离地址、Scope 命令身份、原子根限额，以及原根执行 epoch 身份登记。实际服务覆盖并发、容量拒绝无回执、重复命令、队列固定、Worker 重启与 History 重放；这些是登记协议证据，尚未验证业务 Run 的 SDK 绑定。公共 Engine／Profile 继续拒绝部署策略；原 Run／Parent 调度、子孙传播、不确定启动与物理安全释放仍需下一批实现，批次 2 未关闭。见[契约](../architecture/specs/temporal-deployment-admission-contract.md)和[验收登记](../architecture/reviews/2026-10-14-temporal-deployment-admission.md)。

Dev116 补齐[Local 部署根准入](deployment-admission.md)：独立 `DeploymentAdmissionPolicy`、SDK／Profile／JSON／TOML、同步／异步替换及原 Profile 的宿主策略恢复入口。原 Store 固定部署策略并纳入 legacy，根与所有子 Run 共用一份持久槽位；未知、零金额预留、辅助写入、实际线程与原子孙义务均保留。终态验证阶段仅按原证据退休，原提案不清除、不采纳晚到 verdict；公开诊断暴露释放宿主故障。[验收登记](../architecture/reviews/2026-10-14-local-admission.md)区分源码、安装与恢复证据。Temporal 部署准入仍是批次 2 的必需下一交付，不能以单 Run／Runner 限制替代；批次 2 与第三阶段未关闭。

Dev115 在原 Local Run／Action 权威实现持久 Run／审批期限，接通 SDK、Profile／JSON／TOML、绝对 `deadline_at` 与同步／异步替换。时间在原接受／审批事务固定，图、Team、动态与嵌套沿原父级传播；观察超时不取消业务，到期保留实际 handler、未知效果与原预算。源码／安装及恢复证据见[本批登记](../architecture/reviews/2026-10-14-local-deadlines.md)，使用与原版本恢复见[指南](local-execution-policy.md)。当时部署准入未完成；当前 Local 准入与 Temporal 剩余门槛以 dev116 登记为准。

当前开发依据为[第三阶段支持矩阵](phase3-support-matrix.md)。Dev114 接通原 `TemporalExecutionPolicy` 的 SDK／Profile／JSON／TOML 入口和同步／异步替换工厂；内置配置在组件 I/O 前校验，显式错误返回值拒绝并关闭 owned 资源。省略策略保持原默认 Profile 与完整 Manifest 字节；策略与期限仍由原 History 推进。本批恢复、安装及兼容证据见[验收登记](../architecture/reviews/2026-10-14-temporal-policy-profiles.md)。部署容量、HTTP 管理与观察、身份 ACL、保留及框架备份恢复仍是阶段必需后续项，首批不关闭 R21–R24。

第二阶段历史冻结范围见[支持矩阵](phase2-support-matrix.md)。Dev113 顺序／递归 Temporal Coding 已完成所选源码／安装各六场景、36份原History重放和完整回归（10234 passed／704配置依赖跳过）；395产品与独立wheel／安装一致，第二阶段随本地提交冻结。当前进入第三阶段服务化与治理；跨宿主、额外Runner和daemon已发送请求的自动负向恢复为后续范围，unknown义务继续保留。历史各dev段落不覆盖当前矩阵，有限阶段通过不等于完整R01–R26或企业正式可用。

Dev112 增加[原 CREATE 监督与未发送证明](coding-resource-recovery.md)：两层单次 gate、原 broker／CLI 租约、持久结构化回执、冷 query／abort／drain、reap 前进程结束观察和固定源码／导入别名校验。专用 `create_not_dispatched` 经原 Local／Temporal 采纳及实际排空后释放容量，保留原 grant、attempt、未知效果与费用。选定 Temporal 为 native5／binding20、composition6／binding21；旧18／19使用 immutable dev111 Worker，未选定默认字节保持。验收分层见[本批记录](../architecture/reviews/2026-10-14-coding-create-supervision.md)。已发送 create 的 daemon 负向完成、持久队列、公平调度、跨宿主、嵌套／sequence Coding 和复杂真实质量仍开放，完整 R13／第二阶段未关闭。以下各 dev 段落保留当时实现与验收范围。

Dev111 加入[物理 Runner 容量与 create 恢复](coding-resource-recovery.md)：同根容量一、原 invocation 等待、持久原义务、仅查询／验证／停止原 CID，以及所有权 CAS。选定 Temporal 升至18／19；旧16／17恢复需 immutable dev110 Worker，未选定默认发布保持。验收分层见[本批记录](../architecture/reviews/2026-10-14-coding-root-capacity.md)。负向 create 完成证明、CLI监督、持久队列、公平调度、跨宿主与复杂 Coding 质量保持开放，完整 R13／第二阶段未关闭。

Dev110 已验收直接 Agent 成员子集：接通原 Temporal History 内的一层 Agent Team／Dynamic Coding、实际成员 Runner 背压、冻结 child revision、pending-only DAG patch 和完整停止门槛。当前 selected native v3／binding16、composition v4／binding17；未选定默认发布逐字节保持，旧选定 Run 使用匹配不可变 Worker。嵌套、sequence 成员、跨父容量、不确定 create／CID 与复杂真实质量仍开放，完整第二阶段未关闭。真实服务／安装与审查进度见[本批登记](../architecture/reviews/2026-10-14-temporal-coding-orchestration.md)，使用见[编排指南](temporal-coding-orchestration.md)。

Dev109 接通固定 Responses 模型连接、延迟解析的可替换凭证源和 Local／Temporal 显式装配，继续复用原 Action／History 执行权威。dev109 当时选定 Temporal 发布为 native protocol 2／binding 14、静态组合 version 3／binding 15；旧选定发布需要匹配的 immutable Worker。安装包真实 DeepSeek 的三类有限 POSIX Coding 任务各重复三次，通过 9/9 次、78 项独立禁网容器检查；不代表通用 Coding 质量或 AgentScope 对齐。Temporal Team／Dynamic／嵌套 Coding、跨父全局容量、跨宿主和不可确定 create／CID 窗口仍开放，完整 R13／第二阶段未关闭。 见[连接指南](codex-model-connection.md)和[本批验收](../architecture/reviews/2026-10-14-codex-model-connection.md)。

Dev108 已验收有限 Temporal 有界静态 Agent 图 Coding：协议 13／组合版本 2，在原父 History 按有效 Runner 授权调度不同资源并行和共享资源背压；财务已结算但未证明物理结束的原子仍占槽。关闭尝试全部独立原叶、准确核对 PG／History 完整请求并重扫，失败保留资源；停止失败恢复不会重开取消中的业务。Team／Dynamic 的持久选择阶段、跨父全局 Runner 容量、嵌套／直接 Tool、专用认证和真实 Coding 质量仍开放，完整 R13／第二阶段未关闭。 见[并行指南](temporal-parallel-coding.md)和[本批验收](../architecture/reviews/2026-10-14-temporal-parallel-coding.md)。

Dev107 已验收有限 Temporal 串行 Agent 图 Coding：显式 `coding_composition=True` 依赖原 Coding 开关，协议 12 固定原父子请求、namespace UUID 和 SDK epoch；原 History 继续管理调度、审批、结果和预算，PG 只存证据。owned 关闭排空真实 SDK 提交、关闭已有提交准入，并采纳原后代的物理停止；未知效果与整个子 cap 保留。直接 Tool／并行／Team／Dynamic／嵌套 Temporal Coding、跨宿主、专用原生认证和真实 Coding 任务质量仍开放，完整 R01–R26／R13／第二阶段未关闭；dev99 四链路保持冻结。 见[组合指南](temporal-coding-composition.md)和[本批验收](../architecture/reviews/2026-10-14-temporal-coding-composition.md)。

Dev106 已验收原 Temporal Agent／顺序 Workflow 的有限 Coding 委托：显式 `coding_execution=True`、`tools/codex-coding-postgres` 与精确 `runner/registered-tool` 借用接通 SDK／JSON／TOML。所选发布使用 `temporal-3`／binding protocol 11／`coding_execution_protocol=1`；省略选项的默认 Local／Temporal 字节保持。原 History 独占阶段准入、结果与额度，原 PG EffectJournal 同事务记录资源意图及回执，实际 owner／原容器停止证据另行核对；关闭失败保留原资源账本供同循环重试。PG／History 原配置使用精确 readonly file bind，真实保护控制探针通过，原配置内容／inode、原 CID 移除与 History／PG 收尾已验证；此前未保护配置失败保留。复杂 Temporal Coding 仍拒绝，跨宿主、专用原生认证和真实 Coding 任务质量继续开放；固定 process-peer 协议验证不构成真实模型质量。源码全模块回归的旧协议断言已定向修订；独立安装2175项／418配置跳过、实际服务39项零跳过和旧Worker门禁已登记，完整 R01–R26／第二阶段与 dev99 冻结范围保持。见[使用指南](temporal-coding.md)和[本批登记](../architecture/reviews/2026-10-14-temporal-coding-delegation.md)。

Dev105 将有限 Coding 委托扩展到 Local 图 Agent／直接 Tool 节点、串行／有界并行图、Team／Dynamic 和嵌套成员。复杂发布使用 `local-11`／`local-bindings-19`、`delegated_composition_protocol=1`；根级 Agent／顺序的旧路径和默认未选择工具的字节保持。原子 Run／节点 Action 继续拥有审批、额度和阶段准入；父级取消等待原后代实际停止，unknown 效果与 escrow 不因此清空。并行节点视图核对原 Run／Action／索引／资源，已排除的工具不影响调度，拥有资源关闭仍保留原权威供停止与退出回执。Temporal Coding、专用认证、真实 Coding 任务质量及完整 R01–R26／第二阶段继续开放。见[复杂组合指南](coding-composition.md)和[本批记录](../architecture/reviews/2026-10-14-coding-local-composition.md)，dev99 冻结链路保持。

Dev104 将可选 `runner` 绑定和异步 `tools/codex-coding` 声明接入原 Local 根级 Agent／顺序 Workflow，支持一个 Profile 中多个独立 Runner、精确 `registered-tool` 借用和 owned 关闭重试。显式绑定使用 Descriptor 3／`local-bindings-18`，省略角色保留原 Descriptor 1／2 与默认发布；工具授权交集和原 Run／Action／预算／审批权威保持。具体资源在模型 I/O 前复核物理身份，owned 清理开始前隔离原 Engine，停止或关闭失败保留 Coordinator 和资源账本。图／Team／动态／嵌套与 Temporal Coding 继续拒绝，原生认证和真实 Coding 质量未验收。见[配置指南](coding-profiles.md)和[本批记录](../architecture/reviews/2026-10-14-coding-bindings-and-profiles.md)；dev99 冻结链路不重复评测，完整 R01–R26／G1–G8／第二阶段继续开放。

Dev103 增加[原 Local ToolAction 的 Coding 委托](local-coding-delegation.md)：显式 SDK 注册、一个审批／预留／attempt、原 Run 的一次阶段准入、同连接配置校验、原 Thread／Turn 回执与停止采纳已接通。Docker opt-in 移除原容器并使旧 start argv 失效，宿主工作区与证据保留。仅根级未绑定 Agent／顺序 Workflow；更复杂编排、per-Agent runner、声明工厂和 Temporal 原生委托尚未接入，所选不支持路径在业务 I/O 前拒绝。存储通过公共 DelegatedExecutionStore 能力查询待停止 Run，不依赖 SQLite 私有扫描；默认 kernel／Schema 保留，委托发布显式 local-10／Schema 14。实际环境证据与结构化假服务的业务协议验证分别登记，专用认证／真实模型 Turn 未通过，完整 G1–G8／R13／第二阶段仍开放。最终审查、回归、安装及兼容结果见[本批登记](../architecture/reviews/2026-10-14-local-coding-delegation.md)，dev99 冻结范围保持。

Dev102 新增[保留 Docker Coding 环境与共享 PG 启动证据](codex-coding-environment.md)：原 container ID／generation 冷检查、保留 workspace／状态与实际整容器停止已有有限证据；共享视图借用原 EffectJournal，原 dispatch／启动意图同事务提交，Local／PG 共用纯规则。最终受影响源码 301 项零跳过，含 PG 39 检查／17 实际案例，初始化路由 P1 与全循环取消 P2 由同一审查者实际复验闭环；独立 wheel 安装同 301 项零跳过，实际安装控制／停止／冷重开通过，见[本批登记](../architecture/reviews/2026-10-14-codex-environment-journal.md)。原始 Docker argv 仍可重启已停容器，原 Action／Local／Temporal 准入、旧启动失效与 History 未接入，专用认证／业务 Turn 未执行。R13、完整 G3／G5／G7／G8 和第二阶段仍开放，dev99 保持冻结，不重新评测。

Dev101 固定 Coding 候选配置、只读原生启动校验和 seccomp 资产已实现：真实 App Server 九项控制查询与有限原生命令读写／拒绝／整容器停止探针通过；控制结果保持 execution_admitted=false。独立审查的最终回执后违规请求 P2 已修复。原 Action 委托、专用认证、完整原生 Turn、Local／Temporal 停止采纳仍开放，不标记 R13 或第二阶段完成。见[使用边界](codex-coding-preflight.md)与[验收记录](../architecture/reviews/2026-10-14-codex-coding-preflight.md)。

Dev100 进入第二阶段，新增固定 Codex 0.144.4 协议子集、有界 stdio 通信与独占持久启动证据。启动取消 P1 已由同一独立审查者复验闭环，受影响源码／固定安装各 127 项零跳过；原 351 个产品模块保留。仅基础组件，无完整 Runner 工厂／绑定；真实 Codex、受限工作区和 Temporal 委托取消未验收，R13／第二阶段继续开放。见[实现边界](codex-runner-foundation.md)与[验收记录](../architecture/reviews/2026-10-14-codex-runner-foundation.md)。下列阶段验收与历史记录保留。

Dev99 四条有限 Local 参考链路的固定真实质量线已通过：单 Agent 24/24（复用 dev98 未改的业务／执行／Provider 字节），语义 RAG 24/24，Plan／Team 在关闭 JSON mode 的独立最终配置各 15/15。此前 dev98 与 dev99 JSON mode 的全部失败分别保留，不合并评分。安装后语义 CPU 应用、成员回执反馈、原取消／崩溃恢复与模型资源实释放已有证据；最终源码 8397 passed／617 配置依赖跳过，核心／SDK 安装各 254 项零跳过。四链路的安装／必要生命周期／质量／文档验证通过，随本地提交冻结第一阶段范围；这是阶段参考场景，不代表通用自主规划、完整 H3／M1／R01–R26、Temporal 部署或外部采用完成。见[阶段门槛](delivery-gates.md)与[本批验收](../architecture/reviews/2026-10-13-phase1-business-chains.md)。

Dev98 自动 Facts 索引维护首期子集已验收：来源快照分代、原 Graph ToolAction、准确效果日志和 ready-only Agent 门禁；SDK／JSON／TOML、owned／borrowed 与可编辑 memory-index 模板接通原 Session／Profile 恢复。最终冻结源码 8298 passed／617 配置依赖跳过，两套安装各 163 项零跳过，12 种配置／32 个实际 Turn、六类进程窗口和旧 dev97 的 16 组 Run／Turn 双向兼容通过。349 产品模块一致，四项审查问题由同一审查者闭环。首期仅原生 SQLite／Hash；真实语义／模型质量、远程及 Temporal 维护、后台／增量物理清理／GC、两项 P3 严格输入观察、完整 R01–R26／H3／M1 和外部采用继续开放。 见[使用指南](fact-index-maintenance.md)与[验收记录](../architecture/reviews/2026-10-13-fact-index-maintenance.md)。

Dev97 模型替换与业务组合子集已验收：固定 model-provider core P01–P10／tools P01–P16、可编辑 SQLite 供应方、SDK／JSON／TOML、同步／异步与 owned／borrowed 装配接通 Agent／当前来源 RAG／规则 DAG Plan／Supervisor Team。最终源码 8183 passed／617 配置依赖跳过；独立核心／SDK 各 205 项零跳过，修复后的安装应用共 192 种配置组合通过。六项 P2 经同一审查者闭环；实际原响应、审批效果与遗失响应窗口、旧 dev96 的 16 组 Run／Turn 双向恢复、8 类原生模型方法与默认及 K/S/Facts 字节兼容通过。345 产品模块与安装包保持一致。新返回模型证据以 128 层容器为界，超限保留完成与结算，历史已接收记录保持。未重新验收真实模型、远程服务、Temporal 或独立采用；完整 R01–R26／H3／M1、路由、索引生命周期和质量目标继续开放。 见[使用指南](model-adapter-contracts.md)与[验收记录](../architecture/reviews/2026-10-13-model-adapter-contracts.md)。

Dev96 Facts 存储契约子集已验收：core F01–F10／managed F01–F16，独立 SQLite 替换、SDK／JSON／TOML、同步／异步装配及原提炼／受管理恢复通过。最终源码 7989 passed／617 配置依赖跳过；独立核心／SDK 各 262 项零跳过，每套安装示例完成同一应用 24 种配置组合及实际原工厂恢复。旧 dev95 的 16 组 Run／Turn 双向兼容、80 个已回收子进程、原默认／方法／K/S 字节及 342 模块一致通过。一次独立审查的三项 P2 已由同一审查者闭环，含慢速／最长及空白 namespace、历史计数与审计快照修复。本批没有重新验收真实远程服务、Temporal、模型／语义质量或独立采用；其他角色、索引生命周期、完整 R25／R01–R26／H3／M1 继续开放。 见[验收记录](../architecture/reviews/2026-10-13-facts-adapter-contracts.md)。

Dev95 Session 存储契约子集已验收：core 固定 S01–S10，receipts 固定 S01–S14；独立可编辑 SQLite 替换、同步／异步 SDK／JSON／TOML 装配及原保存恢复通过。最终源码 7727 passed／617 配置依赖跳过；独立核心安装 272 零跳过，SDK 166／1 服务配置跳过，安装示例 13 个实际命令通过。旧 dev94 默认和原 Run／Turn 的 68 个进程兼容验证、338 产品模块一致、隔离／取消及示例地址审查修复通过。本批没有重新验收真实 Temporal 服务、外部远程适配器或模型质量。严格原始非法输入、其他角色 Suite、独立采用与完整 R25／R01–R26／H3／M1 继续开放。见[使用指南](session-adapter-contracts.md)及[本批验收](../architecture/reviews/2026-10-13-session-adapter-contracts.md)。

Dev94 R25 首个知识适配契约子集已验收：固定 K01–K12、安装后 SDK／CLI、独立可编辑 SQLite 参考、JSON／TOML 声明替换与 Agent／RAG／Plan／Team 消费。原方法／Query／生命周期保护保持既有权威；缺 hook 未验证，质量为 null。完整源码 7516 passed／617 配置依赖跳过，独立核心 213／SDK 133 零跳过；原生 Temporal 源码和安装各 12 项／24 Worker 实际等待／12 History 重放，旧93默认及六类原Run双向兼容、333模块一致，五项审查问题闭环。其他角色、完整 R25／R01–R26／H3／M1、真实质量与独立采用保持开放。见[使用指南](adapter-contracts.md)及[本批验收](../architecture/reviews/2026-10-13-knowledge-adapter-contracts.md)。

Dev93 持久用户输入子集已验收：显式 `request_input` 与所选 Planner 共用固定
问题／回复协议，由原 Local Coordinator 或 Temporal History 续接原 Run／Turn。
Agent、图／Team／嵌套成员、flat／DAG Plan 接通 SDK／Profile／CLI 和显式 A2A。
最终源码 7339 passed／617 配置依赖跳过；独立核心 259／SDK 277 零跳过，源码和
安装 Temporal 各 12 项、24 Worker 实际等待、48 条 History 重放。六项审查问题
闭环，327 产品模块与两份安装一致，旧 dev92 默认及六类原 Run 双向兼容。
真实模型质量、独立采用和完整 R01–R26／H3／M1 继续开放。
见[使用指南](user-input.md)和[本批验收](../architecture/reviews/2026-10-13-durable-user-input.md)。

Dev92 R10／H3 父级完成验证子集已验收：显式可替换policy、真实子Run／工具回执、Receipt／Inventory纯gate、受管理模型stage、Plan反馈和Team拒绝沿原Local／Temporal权威实现，提供SDK／Profile和安装后默认参考。最终源码7126 passed／605配置依赖跳过；独立核心522／SDK413零跳过，实际源码及安装Temporal各7项／各23条History重放；旧91默认及六类原Run双向兼容、旧Local／Worker业务I/O前拒绝、321产品模块一致和自有服务退出通过。一次fresh review及同一reviewer修复复验闭环五项Important，包括根Session写响应丢失后的原回执／真实结束证明恢复。原通用推荐版本1／2默认保持；真实模型质量、完整R10／H3／M1／R01–R26及外部采用继续开放。见[使用指南](parent-completion.md)及[本批验收](../architecture/reviews/2026-10-13-parent-completion.md)。

Dev91 显式 Responses 推理续接子集已验收：保留原有序 output／密文／phase 和工具原参数，复用原 ModelContinuation／ModelHistory 与 Local／Temporal 执行权威，接通 SDK／Profile／四类评测 CLI。最终源码6792 passed／598配置依赖跳过（856.08s），独立核心安装494 passed／零跳过，实际源码Temporal5／安装Temporal17通过；311产品模块一致，旧90四类原Run及默认字节兼容。一次审查3个P2与1个CI Minor已修复，另5项公共边界回归通过；自有服务正常退出0并等待。原默认和历史发布不迁移；真实模型质量、完整R05／H3／M1／R01–R26及独立采用继续开放。见[使用指南](responses-reasoning.md)及[本批验收](../architecture/reviews/2026-10-13-responses-reasoning.md)。

Dev90 思考模型适配子集已验收：新增显式 DeepSeekThinkingProvider／deepseek-thinking，复用原 ModelContinuation／完整历史及 Local／Temporal 执行权威，接通 SDK／Profile／四类评测 CLI。保留非思考默认和原 Run；最终源码6519 passed／593配置依赖跳过（993.63s），独立核心安装266 passed／零跳过，实际源码Temporal4／安装Temporal12通过；308产品模块一致，旧89四类原Run和默认字节兼容。唯一审查2个P2已修复；自有服务退出0并等待。真实模型质量、完整 R05／H3／M1／R01–R26及独立采用继续开放。见[接入指南](deepseek-thinking.md)及[本批记录](../architecture/reviews/2026-10-13-deepseek-thinking.md)。

dev89跨Session原生模型历史子集已验收：最终源码6317 passed／589配置跳过（746.39s），独立核心安装243 passed／零跳过，独立安装真实Temporal76及Local/Redis/PostgreSQL50项通过。显式session/frame、每Agent继承/ref/禁用、同步/异步Profile和通用无SQL publication端口已接通；原根成功、准确CAS回执、失败候选排除及真实处理器责任保持。唯一审查4个P2及1个Minor已修复并复核；旧88四类原Run/默认字节兼容、Schema13及实际旧Worker零Activity拒绝通过。外置128轮使用明确128MiB私有服务，原50MiB服务104个已接受Turn后终止的证据保留，Continue-As-New/长期治理不据此完成。完整H3/M1/R01–R26、真实模型质量、独立采用和对等比较继续开放。见[使用指南](model-history.md)与[本批验收](../architecture/reviews/2026-10-13-session-model-history.md)。

Dev88 完整已采纳模型历史子集已验收：最终源码6021 passed／463配置跳过（897.57s），独立核心安装368 passed／8可选SDK跳过，实际Temporal源码和安装各35项通过。新增可替换ModelHistoryPolicy/CompleteModelHistory、Local local6/Temporal joint7显式门槛、原final/签名保存、验证retry单次反馈和完整交互保护。原参数与实际默认值分离；预算不足明确失败，Artifact投影需显式许可，原参考opaque在投影前拒绝。五项Important及真实Worker未获许可读取窗口经RED统一修复；301产品模块字节一致、旧87原Run/默认兼容和三个真实Local进程恢复通过，自有服务已关闭并等待。跨Session Turn原生transcript、DeepSeek thinking/Responses reasoning、真实质量、完整H3/M1/R01–R26及外部采用继续开放。见 [使用指南](model-history.md)与[本批验收](../architecture/reviews/2026-10-13-complete-model-history.md)。

Dev87 模型续接与 Gemini 原生函数子集已验收：最终源码5882 passed／455配置跳过（818.09s），独立核心安装295；实际Temporal源码8新恢复＋17既有场景、安装25均通过，300产品模块一致；旧86默认与同一Run双向回执／完整快照兼容通过。Local原接收／采纳与Temporal joint6两阶段保持各自唯一执行权威，签名原参数与真实默认参数分离；SDK／Profile／中间件和RAG／Plan／Team显式接通。一次独立review的2Important及重新评级的名称范围问题经RED统一修复，自有服务已正常关闭并等待退出。真实Gemini质量、其他推理续接、完整H3／M1／R01–R26及外部采用保持开放。见[模型续接](model-continuation.md)与[本批验收](../architecture/reviews/2026-10-13-model-continuation.md)。

Dev86 端到端任务评测子集已验收：源码5681 passed／447配置跳过（830.34s）、独立核心安装161；源码三次重复RAG24/24、Plan15/15、Team15/15及安装CLI／SDK例子、旧85默认／原Plan回执兼容与298模块一致通过。复用原执行权威，新增最终模型请求可见引用、实际成员／工具回执、独立Embedding计量和观察式恢复；2项Important／1项Minor经有效RED统一修复。离线／MockTransport不构成真实模型质量；完整H3／M1／R01–R26及外部采用保持开放。见[任务评测指南](task-evaluation.md)与[本批验收](../architecture/reviews/2026-10-13-task-evaluation-chains.md)。

Dev85 已验收子集：显式版本2推荐Plan默认使用原DAG结果依赖；完整资源声明替换无需多余Embedding配置，召回替换移除继承的互斥默认。版本1默认保持。业务／规划报告增加重复任务摘要，规划oracle与Provider前置校验、业务未完成Run恢复观察、模型兼容最终输出检查已修复。最终源码5520／447配置跳过、核心安装171、292产品模块一致和旧84原Plan回执兼容通过；独立review的1Important／1Minor均修复。整批验证以[本批记录](../architecture/reviews/2026-10-12-default-chains-evaluation.md)为准；离线回归不构成真实模型质量或完整H3/M1验收。后续段落按各dev批次保留历史证据。

Dev84 Artifact独立绑定子集已验收：memory／SQLite／POSIX JSON默认、custom sync/async、ref/disabled/inherit及宿主namespace选择沿原managed Context和Local／Temporal权威实现。Context与物理存储独立；纯预测完整校验并固定原方法，弱缓存和弱pins不保留历史Context。显式artifact_bindings=True支持无需多余存储的Temporal disabled-only。

最终源码5431 passed／447配置跳过（678.60s），核心104／SDK242安装、真实源码51／安装51（均零跳过）、旧83双向兼容／22原模板／旧Worker零Activity拒绝及291模块一致通过。九类Important经一轮34项有效失败复现统一修复；本任务Temporal PID12900／session19994实际退出0并已等待，用户Docker平台保留。完整R01–R26、远端／binary／GC／cache／治理与真实质量继续开放。 [本批验收](../architecture/reviews/2026-10-12-artifact-bindings.md)。

内容verified／结果succeeded不替代原写者结束证明；写ACK丢失时unknown_remote_execution／nonquiescent可保留。仅joint5/ref未获History grant的read/verify有耐久一次fence后重建；已授予与旧1–4不重试。dev83 M1实际TemporalSandboxCI、M2缺失ServerVersion typed error仍延期。见[指南](artifact-bindings.md)与[例子](artifact-binding-examples.md)。

Dev83 已验收受限原生 SandboxProvider／Docker 默认、原 ToolSource、显式异步声明和每 Agent sandbox ref/disabled 授权交集。Local／Temporal 六类审批重启、已采纳恢复、原生冷接管及真实停止通过。最终源码5280 passed／418配置跳过（763.57s (0:12:43)），核心182／SDK149安装、真实源码32／安装32、旧82双向恢复／22模板／旧Worker零Activity拒绝及287模块一致通过。六项Important统一修复，M1／M2两项Minor延期；自有Temporal实际退出并等待。完整R01–R26、远程沙箱、持久工作区、Artifact传输、外部Runner和真实质量继续开放。见[原生沙箱指南](sandbox.md)。

Dev82 子集已验收：纯可替换 SkillSelector／LexicalSkillSelector、SkillDirectoryRetriever、JSON／可选 SKILL.md 声明，通过原 KnowledgeContext 自动提供被动目录；正文仍走原授权 skill_get，不增加工具权限或执行权威。最终源码5089 passed／386配置跳过（845.08s (0:14:05)），核心155／SDK271安装、真实源码8／安装8、旧81双向恢复／22模板／旧Worker业务I/O前拒绝及281模块一致通过。三项Important经10项有效失败复现统一修复，无新增延期Minor；自有Temporal实际退出并等待。完整R01–R26、语义选择、插件激活、Sandbox／Runner及真实质量仍开放。见[本批记录](../architecture/reviews/2026-10-12-skill-discovery-context.md)。

Dev81 子集已验收：原生写真实生命周期及显式可替换 ToolExecutionPort／tracked owner，原 Temporal History 分别保存独占调用身份、实际结束与效果回执；容量拒绝／RPC失败／观察者取消的通知保持受管理重试。最终源码5021 passed／378配置跳过（758.54s），核心67／SDK232安装、真实源码8／安装8、旧80双向恢复／22模板／旧Worker执行前拒绝及278模块一致通过。三项Important经3项RED→GREEN统一修复，无新延期Minor；原自有服务停止并实际等待退出。完整R01–R26、Sandbox／Runner与质量目标仍开放。 见[本批记录](../architecture/reviews/2026-10-12-native-write-lifetime.md)。

Dev80：纯可替换 Skill 文档解析、可选有界 YAML、固定 SKILL.md 文件目录及 skills-markdown 默认声明子集已验收。最终源码4954 passed／370配置跳过（713.55s），无YAML核心35／SDK359安装、真实源码6／安装6、旧79双向恢复／22模板／272模块一致通过。三项Important经14项RED→GREEN修复，两项Minor延期；原自有服务停止并等待。selector／异步加载／自动Context／Sandbox及完整R01–R26仍开放。见[本批记录](../architecture/reviews/2026-10-12-skill-documents.md)。

Dev79：每Agent Skills的借用原生目录工具、Local／Temporal固定ref/disabled与Profile工厂已验收。最终源码4823 passed／364配置跳过（734.81s），核心55／SDK127安装、真实源码6／安装6、旧78双向恢复／22模板／269模块一致通过。两项Important经10项RED→GREEN修复；真实旧Local／Worker拒绝新角色且新Local继续原Run，自有服务停止并等待。selector／自动目录阶段／标准加载／Sandbox及完整R01–R26继续开放。见[验收记录](../architecture/reviews/2026-10-12-skills-bindings.md)。

Dev78：同步可替换Skills目录、Memory／固定JSON+Markdown File默认和原受管理读工具已验收。最终源码4757 passed／357配置跳过（741.54s），核心142／SDK204安装、真实六类编排及显式Scope默认工厂7项、旧77双向恢复／22模板／268模块一致通过。独立审查四项Important经22项RED→GREEN修复，自有Temporal已停止并等待。专用skills角色、完整YAML／异步加载器／Sandbox及完整R01–R26继续开放。见[验收记录](../architecture/reviews/2026-10-12-skills-catalog.md)。

Dev77：可替换Workspace CAS写入、Memory／POSIX默认、稳定效果键／单根租约与原Source／Local／Temporal恢复子集已验收。最终源码4615 passed／351配置跳过（700.98s），核心安装100／SDK214、真实源码及安装各6项、旧76双向恢复／新协议拒绝／22模板／264模块一致通过；独立审查三项Important经RED→GREEN修复，自有服务已停止并等待。实际Temporal阻塞原生写的取消／关闭／租约窗口为延期证据项，完整R01–R26继续开放。见[验收记录](../architecture/reviews/2026-10-12-workspace-writes.md)。

Dev76 adds per-Agent read-only Workspace bindings in Local and Temporal, fixed original registered-tool intersection and Profile factories. Final source4501 passed/345 configured skips (709.82s), core59/installed160 contracts and required source/installed6 actual Temporal compositions each pass; groups overlap. Actual75↔76 Local/CLI/defaultTemporal/native Session recovery,22 original templates,259 identical product modules and three installed guide examples pass. One Important typed-JSON identity finding is fixed RED→GREEN; invalid live drift error classification remains a deferred Minor. Actual installed75 Worker refuses the new Workspace opt-in before any Activity/model/tool I/O; all owned services and Workers are stopped and waited. Writes, subroot selectors, Skills, Sandbox, Runner and full R01–R26 remain open. [Final evidence](../architecture/reviews/2026-10-11-workspace-bindings.md).

Dev75 adds replaceable read-only WorkspacePort/POSIX/Memory defaults, three original managed tools and async declarations. Final source4431 passed/339 configured skips, core127/installed191 contracts and required source/installed2 actual Temporal FS/Memory cases pass; groups overlap. Actual74 recovery and22 templates,258 product modules and installed examples remain consistent. Eight Important fixes verified; owned service stopped. One C1-control path Minor deferred. Agent.workspace binding, writes, Skills and Sandbox remain open. [Evidence](../architecture/reviews/2026-10-11-workspace-read.md).

Dev74 adds bounded fixedHTTP MCP JSON/POST SSE and async declarations through original ToolSource/authority. Final source4304 passed/337 configured skips, core79/installed320 contracts and required source/installed8 actual Temporal/PG cases pass; groups overlap. Actual73 compatibility,22 original templates and254 product modules remain consistent. Three Important review findings fixed; owned services stopped. Persistent sessions, GET resume, OAuth and full MCP remain open. [Scope/evidence](../architecture/reviews/2026-10-11-mcp-http.md).

Dev73 adds fixedPOST HTTP JSON ToolSource/async declaration and CLI read/plan/approval/write defaults. Final source4225 passed/333 configured skips, core111/installed241 contracts and required source/installed4 actual Temporal＋PG cases pass; groups overlap. Actual72↔73 default Local/Temporal/native-save and old CLI-version1 recovery retain original identities/receipts/effects.250 modules match source/wheel/sdist/installations, owned services stopped. Two Important review findings fixed by8 RED→141 GREEN. [Scope/evidence](../architecture/reviews/2026-10-11-fixed-business-tools.md); full R01–R26 remains open.

Dev72 adds fixed-command JSON CLI ToolSource, actual POSIX process/thread ownership, async tools/cli-json factories and a wheel-contained cli starter. Final source4159 pass/331 configured skips, core45/installed154 contracts, required source/installed2 actual Temporal＋PG cases and original71↔72 compatibility pass.246 product modules match source/wheel/sdist/installations; owned services stopped. Independent review found one Important Unicode-output issue, fixed RED→GREEN; three historical CLI usability/demo minors are addressed in dev73. It is trusted process execution, not a sandbox or DelegatedRunner. [Evidence](../architecture/reviews/2026-10-11-cli-tools.md); full R01–R26 stays open.

Dev71 adds basic Temporal Host startup preflight before namespace RPCs or Client/start-task state: original Engine seconds contract, installed SDK parameter names, primitive/cross-field constraints and all-version build identities. Three Important review fixes preserve caller-code-free strict validation, SDK-valid zeros and nullable identity. Source4114 pass/329 configured skips, installed136 contracts and7 required service cases, minimal98 contracts/38 optional-SDK skips, actual70↔71 compatibility and242 identical modules pass. Owned Temporal is stopped. Rich SDK objects and rare numeric boundaries remain delegated; full R01–R26 stays open. See [dev71 evidence](../architecture/reviews/2026-10-11-temporal-startup-preflight.md).

Dev70 adds explicit multiversion TemporalProfileHost: all-profile preflight, original namespace/Scope/release queues, old Run/Session attachment, explicit default selection, shared actual-work drain and declarable PostgreSQL effect evidence. Original History/Registry/Coordinator retain authority. Final source4060 passed/328 configured skips, frozen original53 services plus Host9 (one offline case), installed62 same-group cases, core/installed contracts and actual69↔70 compatibility pass.241 modules match;4 Important fixes are verified and owned services stopped. Evidence and the deferred startup-options Minor are recorded in [dev70 evidence](../architecture/reviews/2026-10-11-temporal-profile-host.md); full R01–R26/H1–H5/M1 remains open. No live-model or enterprise-quality claim.

Dev69 adds [Temporal Profile assembly](temporal-profiles.md): immutable explicit JSON/TOML catalogs, existing component factories and ten binding roles, async owned cleanup, original remote Session dataset initialization, and a managed Worker that retains actual model/tool/summary/write calls and original end notifications. No Local execution store or new History authority is introduced. Unprofiled manifests/payloads remain compatible. The installed example is offline-first; network execution is explicit. Actual service acceptance covers declared compositions, two Turns/restart/replay, selected Redis/PostgreSQL Sessions and shutdown windows. Five Important review findings are fixed. Final source4021 passed/320 configured skips, source and installed53 actual services each, installed81 new contracts and240 overlapping original contracts/5 skips,235 identical modules, core-only and actual68↔69 compatibility pass. See [dev69 acceptance](../architecture/reviews/2026-10-11-temporal-profile-assembly.md). Owned services are stopped; no live model, push or public release. Full R04/H1/H3/H5/M1 remains open.

Dev68 adds opt-in [Temporal Context read lifetime](temporal-context-read-lifetime.md):
ordinary Context and managed plan/read/verify/finalize handlers, tracked threads
and original end acknowledgements remain owned through timeout/cancellation.
Original Native History requires response and actual end evidence before model
progression or Session release; Parent/Coordinator reuse that quiescence.
Default-off releases and native save-v1 remain unchanged; explicit new reads use
binding protocol2 and old dev67 refuses them before I/O. Actual service cases
cover seven compositions, real Redis/PostgreSQL, mixed automatic memory/RAG/
summary/artifacts and independent Worker exit/restart. Final source3940 passed/306 configured skips (498.96s), installed241 contracts
and39 actual services (303.78s),231 identical modules and core-only paths pass.
Three independently reproduced admission/redispatch races are fixed RED→GREEN.
[Acceptance](../architecture/reviews/2026-10-11-temporal-context-read-lifetime.md)
records the actual old/new compatibility and lifecycle boundaries; this subset
does not complete H3, M1 or R01–R26.
Full Temporal configuration/routing, environment roles, cross-authority leases, live quality
and external adoption remain open.

Dev67 explicitly registers [Temporal Session trees](temporal-session-trees.md): original
Graph/Team/Plan/DAG/nested Parent root reads and aggregate saves, stable private member
addresses, protected source-once snapshots, independent namespace/source selectors and
original History completion gates. Root read/write handlers remain owned through timeout
and cancellation until exact end evidence; root reads are single-attempt. Defaults and
native save-v1 retain their release identity. Final build/full/installed/service gates are
recorded in [dev67 acceptance](../architecture/reviews/2026-10-11-temporal-session-trees.md);
Final source3801 passed/267 configured skips (508.59s), installed198 contracts/41 actual services (455.60s), core-only and226 identical modules pass. This subset does not close full H1/H2/H3/M1 or R01–R26. Temporal Profile assembly,
cross-authority leases, other environment roles, broader read-lifetime governance, live
quality and external adoption remain open.

Dev66 adds explicit [Temporal native/sequence persistent Session saves](temporal-session-data-writes.md): original History intents, admitted CAS writes, exact received receipts, independent adoption/completion, actual-handler ownership and dataset/namespace Session identity. Plain/managed Context use external data once; sequential persistent members must share the same source/namespace, and idle rebind cannot migrate data.
Final source3686 passed/226 configured skips (519.28s); installed150 contracts and25 actual services; source actual65, core-only default/read/save and actual65↔66 defaults/approval/History compatibility pass. Four independent P2 findings plus pre-admission timeout fencing are fixed. Full H1/H2/H3/M1 and R01–R26 remain open; advanced root/member external saves still refuse. Task-owned services have stopped; final221-module/package/docs checks are recorded separately; see [dev66 evidence](../architecture/reviews/2026-10-11-temporal-session-data-writes.md).

dev65 adds opt-in [Temporal scoped Session data reads](temporal-session-data-reads.md): stateless native/sequence host/per-Agent selectors, fixed original resources and bounded Context evidence accepted by original History. Ordinary/managed Context preserve the original snapshot after data changes and Worker restart. PostgreSQL initialize pins actual table schema routing; bridge source methods and nested model Planner preflight are checked.
No external answer saving or cross-Run Conversation is delivered. Selected external data with History Sessions or advanced parents refuses before admission. Full SessionKey/write/completion gates, H1/H2/H3/M1 and R01–R26 remain open. Final3642 passed/204 configured skips, installed140 + separate39 overlapping contracts, actual installed7 plus final source/wheel Temporal4 each, 217 identical modules, core-only/guide and actual64↔65 compatibility pass. See [dev65 evidence](../architecture/reviews/2026-10-11-temporal-session-data-reads.md).

dev64 adds [default exact Session receipts](session-receipts.md): memory/SQLite sync inspection,
thread-safe sync bridge validation and Local independent data recovery. SQLite uses its
existing atomic projection with an additive message lookup index; original data format and
colocated Local route remain. The [Temporal external Session contract](../architecture/specs/temporal-session-data-contract.md)
fixes original Run/Parent completion responsibility, but that managed I/O chain is not delivered.
Final3613 passed/198 skipped,146 installed contracts,214 identical modules, core-only
and actual dev63↔64 default/data/original Session receipt compatibility pass; new independent
default Session refuses old backends before dispatch. See [dev64 evidence](../architecture/reviews/2026-10-11-default-session-receipts.md).
Full H1/H2/H3/M1 and cross-authority Session leases remain open.

dev63 adds [Temporal DecisionPolicy](temporal-decision-policy.md): replaceable pure request/proposal policies and original History evidence acceptance.
Dev62 adds [Temporal completion verification](temporal-completion-verification.md): pure host/per-Agent rules, current-node committed receipts, durable retry/accept and memory gates.
Dev61 adds [Temporal Agent limits](temporal-agent-limits.md): replaceable synchronous policy
proposals, mandatory host/Spec intersection, per-node History adoption, capped Context/model
requests and atomic refusal of over-limit tool batches. Defaults without limits remain unchanged.
See [dev63 acceptance](../architecture/reviews/2026-10-11-temporal-decision-policy.md) and [dev62 acceptance](../architecture/reviews/2026-10-11-temporal-completion-verification.md) and [dev61 limits evidence](../architecture/reviews/2026-10-11-temporal-agent-limits.md); full H1/H3/M1 remain open.

dev60 adds opt-in [Temporal History Sessions](temporal-sessions.md): actual Namespace UUID
identities, durable serial Turns/busy receipts, original Run start intents and idle CAS rebind.
Native/sequence/Graph/Team/Dynamic/nested definitions reuse original Run/Parent Histories;
root and actual descendants must confirm quiescence before conversation commit/release.
Conversation, Knowledge and Facts evidence remain independent. Shared async Session APIs
freeze inputs before awaits, own in-flight RPC completion and detach without business cancel.
Default-off releases remain compatible. External SessionStore routing, other binding roles,
FIFO/input continuation, retention/Continue-As-New and full H2/H3/M1 remain open.
Final3466 passed/146 configured-service skips; actual source Temporal27 plus final entry3,
installed Session15/contracts103,207 identical modules, core-only and actual59↔60 default
compatibility pass. Four reproduced P2 findings are fixed; task-owned services stopped.
Verification is recorded separately in [dev60 acceptance](../architecture/reviews/2026-10-11-temporal-sessions.md).

dev54 adds opt-in [TextTokenizer, token chunks and output reserve](tokenization.md),
dependency-free UTF-8 byte units and optional owned tiktoken vocabulary. Budgeted/managed
factories support explicit byte counters/reserves; custom model tokenizers use SDK injection.
Original character defaults and receipt replay remain. Canonical text tokens exclude vendor
framing/tool schemas and do not prove billing, long-context quality or complete H3.
[Final dev54 evidence](../architecture/reviews/2026-10-10-tokenization.md):
3296 passed/92 configured-service skips,127 installed contracts,192 identical modules,
core-only optional refusal and actual cl100k_base Unicode checks.

dev55 adds opt-in [FileArtifactStore](file-artifacts.md), core-only POSIX JSON payloads
with a bounded SQLite receipt index and explicit JSON/TOML factories. Scope, TTL,
read limits, original references and managed offload protocols remain. Process-loss
publication/replay and composite Local recovery are tested; final evidence is
recorded in [dev55 acceptance](../architecture/reviews/2026-10-11-file-artifacts.md).
Final3343 passed/98 configured-service skips,117 installed contracts and193 identical modules.
Separately, installed file6 and original SQLite6 actual Temporal Worker/History contracts pass
on the verified official CLI1.9.1/Server1.32.0 with SDK1.34.0, including restart and cancellation.
This is same-host resource recovery, not distributed filesystem consistency.
Retention/GC, global disk quota, S3 and distributed filesystem consistency remain open.

dev56 adds explicit [complete-corpus Facts indexing](fact-indexing.md): bounded
memory/SQLite/Redis enumeration, fixed source snapshots, replaceable CAS metadata,
accepted embedding receipts, idempotent vector writes and complete activation.
Default SQLite/Hash assembly remains offline; HTTP embedding and Qdrant are explicit.
Recall hydrates original facts and checks publication/version/value/TTL. Writes require
explicit rebuild. Temporal Facts bindings, repair/GC and actual
semantic quality remain separate gates. Final3397 passed/98 configured skips,74 installed contracts,197 identical modules,
core-only offline indexing and dev55↔56 original receipt compatibility are recorded in
[dev56 acceptance](../architecture/reviews/2026-10-11-fact-indexing.md).

dev57 adds native PostgreSQL fact_snapshot/scan_facts, persistent scoped dataset epochs,
existing writer locks and named server cursors with capped key/value byte projections.
Explicit initialize adds the epoch table while preserving old session/fact interfaces.
Actual isolated PostgreSQL16.15 verifies complete-corpus indexing, reconnect, async
assembly, Agent references, owned close and four process-loss windows. See
[PostgreSQL acceptance](../architecture/reviews/2026-10-11-postgres-fact-indexing.md).
Final3436 passed/68 service-dependent skips,73 installed contracts,198 identical modules,
core-only default indexing, original receipt/starter compatibility and actual dev56↔57
PostgreSQL schema/data/generation upgrade pass. Remote Qdrant composition and Temporal
Facts bindings still require separate evidence.

dev58 adds opt-in [Temporal Facts bindings and bounded recall](temporal-facts.md),
scoped namespace selection, fixed source/client/method identity and replaceable pure
recall planner. Original Context Activities and History accept independent Knowledge,
Facts and recall evidence; managed finalize preserves the original classification.
Default-off releases remain unchanged. Temporal Knowledge selectors, shared Sessions,
other roles and semantic quality remain open; [dev58 acceptance](../architecture/reviews/2026-10-11-temporal-facts.md)
records each verification gate separately. Final3417 passed/119 configured-service skips;
source Temporal12 + original16, installed Temporal12 + contracts94 and200 identical modules pass.

dev59 adds [Temporal scoped Knowledge bindings](temporal-knowledge-bindings.md): host namespace
allowlists, actual selected namespace releases, native composition/method/database/client
pins and pure original-source validation. Global/raw releases remain compatible; scoped
bindings opt into knowledge_protocol=1 in temporal-3. Facts and Knowledge evidence remain
separate; the last source await precedes History dispatch admission. Shared Sessions,
other roles, automatic Temporal Profile assembly and semantic quality remain open.
Final3436 passed/131 configured skips; source Temporal12 + existing28, installed Temporal12,
installed contracts63, core-only and actual dev58↔59 default/raw release compatibility pass.
202 Python modules are identical across source/wheel/sdist/install. Actual PostgreSQL16.15
Activity/source probes pass; no live model quality or cross-machine deployment claim.
Evidence is recorded in [dev59 acceptance](../architecture/reviews/2026-10-11-temporal-knowledge.md).

Target architecture update: [AgentHarness](../architecture/viewpoints/harness-runtime.md)
defines broad Harness/Core roles, per-Agent bindings, Agent/Session facade, managed
context/memory/RAG stages and H1–H5 delivery gates. The [binding contract](../architecture/specs/agent-capability-binding-contract.md)
has delivered [H1a and Local H1b subsets](agent-bindings.md): native Agent/sequence,
Graph, Team, Dynamic and nested members share six scoped selectable roles, stable
declaration paths, fixed parent/child releases and JSON/TOML v2 assembly.
[H1a verification/review](../architecture/reviews/2026-10-08-agent-capability-bindings.md)
records 1902 passing tests, 42 service-dependent skips and installed old/new compatibility.
dev26 [Local H1b verification](../architecture/reviews/2026-10-08-composite-agent-bindings.md)
records 1959 passed/42 configured-service skips and 117 installed contracts;
actual dev25 upgrades retain native/H1a releases and old wheels refuse new composites.
dev27 delivers [Local Session H1c](session-bindings.md): selected sync/async backends,
host-authorized namespaces and durable actual-address admission.
[H1c verification/review](../architecture/reviews/2026-10-08-session-capability-bindings.md)
records 1998 passed/43 service-dependent skips, 155 installed binding contracts,
actual Redis1/PGskip1 and dev26-to-dev27 approval recovery with original releases.
dev28 delivers [Local scoped data H1d](data-bindings.md): Facts/Knowledge host namespace
views, source provenance, actual delegated-client guards and bounded continuation.
[H1d review](../architecture/reviews/2026-10-08-scoped-data-bindings.md) records
2055 passed/44 service skips, 211 installed contracts, actual Redis1/PGskip1 and
dev27 upgrade of nine original approvals. [Fixed DeepSeek trial](live-model-quality-dev28.md)
records business10/16 (repair0/6) and scoped extraction4/4; valid final JSON did
not prove actual repair completion. dev29 adds opt-in pure [Agent completion verification](completion-verification.md), durable receipt correspondence and bounded feedback. Managed async/model verification, PlanVerifier business defaults and broad quality remain open.
[H1e verification/review](../architecture/reviews/2026-10-08-completion-verification.md) records final2113 passed/44 configured-service skips, 250 installed contracts and ten dev28 original approvals recovered. [Fixed single-run DeepSeek trial](live-model-quality-dev29.md) passes eight synthetic business tasks with 17 calls; this does not establish broad task quality or framework parity.
dev30 adds [Local numeric limits H1f](agent-limits.md): pure replaceable policy, mandatory host intersection, pinned per-Agent decision/context/tool-Action caps and atomic over-limit batch refusal. No distributed capacity or currency ceiling is implied.
dev31 delivers [H2a Local stateless Agent API](agent-api.md): immutable AgentHarness,
Runtime-owned Local drive tasks, Agent/AgentRun/RunRef, observation-only wait,
nested control ownership/waking and retryable drain/cancel closing. Full H1/H2
are not complete; remote Sessions, Temporal bindings and automatic
managed stages remain partial. SDK is dev63. The [Facade/Session target contract](../architecture/specs/agent-facade-session-contract.md)
now specifies observation-only waiting, durable busy refusal, Session binding revisions,
and ownership-aware closing. H2a implements the declared Local stateless subset;
remaining shared routing and backend requirements are not changes to legacy
Local/Temporal drive semantics.
[H2a verification/review](../architecture/reviews/2026-10-09-local-agent-facade.md) records final2235 passed/44 configured-service skips, 176 installed contracts, ten actual old/new wheel approval scenarios in both directions, and two reproduced host/lifecycle findings fixed in one TDD pass. No paid-model or full Harness quality claim follows.

dev32 adds [H2b1 colocated Local Sessions](session-api.md): durable native/sequence Turn admission, canonical routes, original binding revisions, stable busy/mismatch receipts and idle CAS rebind. Required result-save/actual-handler/unknown-effect gates retain occupancy. First valid Session atomically activates schema2; older SDKs refuse it. Complete H2b, remote/composite Sessions and Temporal facade remain pending. [H2b1 verification/review](../architecture/reviews/2026-10-09-local-session-turns.md) records final2280 passed/44 configured-service skips, 159 installed contracts, nine schema1 old/new wheel approval scenarios in each direction and actual schema2 refusal/recovery. Three independently reproduced boundary findings were fixed in one TDD pass.

dev33 adds [H2c1 Temporal native/sequence Agent entry](temporal-agent-api.md): shared Agent/AgentRun API and portable RunRef/WaitResult, async reference/attachment, operation-pinned Client/namespace/Scope/release, managed outbound RPC ownership and detach-only client closing. Own observation timers return the last validated snapshot with actual observed_at; query errors propagate. Existing History/commands and Local schema1/schema2 are unchanged. [H2c1 verification/review](../architecture/reviews/2026-10-09-temporal-agent-facade.md) records final2317 passed/47 configured-service skips, 206 installed contracts, actual persisted Service/Worker/History three source and three installed probes, and eleven old/new Local approval cases in each direction. Advanced compositions/bindings/shared Sessions and full H2 remain pending.

dev34 adds H2c2 [registered composite Agent entry](temporal-agent-api.md): Graph/Team/Dynamic/nested definitions, original parent references, bounded pinned discovery of actual child controls and parent outcome_unknown observations. Terminal native approval projection omits unusable controls while preserving action/receipt ledgers. Temporal bindings/shared Sessions and full H2 remain pending. [H2c2 verification/review](../architecture/reviews/2026-10-09-temporal-composite-agent-facade.md) records final2352 passed/56 skipped,231 installed contracts,12 source+12 installed actual-Service probes and actual dev33 original History/Local schema1/schema2 recovery. A compatible v2 patch marker fixes new-parent bookkeeping comparison; legacy histories retain v1.

dev35 adds H2b2 [colocated composite Sessions](session-api.md): Graph/parallel, Team, Dynamic linear-plan/DAG and nested Turns, original member bindings, atomic final conversation/success and bounded descendant occupancy. Successful open/rebind enables monotonic schema3; dev34 readers refuse it before execution. Remote/shared Temporal Sessions, composite root namespaces and full H2 remain pending. [H2b2 evidence](../architecture/reviews/2026-10-09-local-composite-session-turns.md) records actual old/new wheel recovery and final gates.

dev36 adds H2b3 [authorized composite root namespaces](session-api.md): separate borrowed host resource, allowlisted per-open selection, independent original Run admission evidence and canonical parent/member IDs. Configured roots opt into schema4; actual dev35 refuses4. SDK/factory assembly is delivered; Profile declaration, remote Sessions and complete H2 remain pending. [H2b3 review/evidence](../architecture/reviews/2026-10-09-composite-conversation-namespaces.md) records final gates.

dev37 adds root conversation declarations through JSON/TOML Profile components and sync/async Runtime assembly, plus the installed `sessions` starter with original Profile/Turn reconnection and pure status. Previous20 starter trees and absent-component Profile identities remain compatible. [dev37 evidence](../architecture/reviews/2026-10-09-configured-conversation-entry.md) records final2457/56 source,212 installed contracts and44 bidirectional wheel cases. Remote Sessions, Temporal bindings and full H2 remain pending.

The [current remaining-work checklist](remaining-work.md) maps each layer to delivered
subsets, missing capabilities and outstanding acceptance, with H1–H5 priorities.

2026-10-13. Accepted product baseline: dev93; individual accepted subsets and evidence are recorded above. This is the M1 core preview. Full M1 acceptance, enterprise architecture and a production-ready v0.1 release have not been completed. Public interfaces remain experimental. Static Graph Workflow, managed Tool/MCP nodes, bounded parallel execution and explicit async component lifecycle are available. dev14 adds real Redis/PostgreSQL/Qdrant data adapters, bounded plan/execute/verify/replan and local child-Run teams. dev15 adds dynamic DAG/plan patches, nested local workflows, MQ/A2A handoff and an independently History-owned Temporal subset. dev16 adds native async A2A controls, shared PostgreSQL Inbox/Outbox and a packaged local HTTP service with tracked shutdown. dev17 adds History-owned distributed Graph/Team/Dynamic/nesting, fixed RAG snapshots with shared PG/Qdrant ports, per-Run execution policy/timers and an installed Temporal starter; business evaluation remains not_run without model configuration. dev18 adds replaceable UTF-8 parsing/chunking and atomic memory/SQLite/PostgreSQL ingestion receipts plus a user-document starter. dev19 adds explicit float HTTP embeddings, replaceable RRF/rerank and authority-validated parallel Hybrid retrieval with additive assembly and an offline user-document starter. dev20 adds opt-in pure context measurement/complete-group selection/excerpts, actual Harness-request measurement and scoped memory/SQLite artifacts with a seventeenth offline starter. dev21 adds opt-in sourced memory consolidation, managed model summaries, pure custom Temporal context and a bounded real DeepSeek trial. dev22 adds stateless native Responses/JSON/SSE, typed Python tools and an offline-first compatibility suite. dev47 adds explicit semantic/recall/Plan/Team combinations through existing authorities; see [H3 guide](h3-intelligent-combinations.md). Default native local-4/request/Manifest identities and original flat parents remain compatible; new nested/DAG definitions require dev15. Evidence is recorded in [implementation progress](implementation-progress.md).

以下表格保留原批次已验收范围，其中 Workflow／Distributed execution 的 Agent-node 限定不包含后续节点源码增量。2026-11-05 的 executor 图当前实现、限制及独立验收状态见 [Temporal 节点指南](temporal-managed-nodes.md)与本文顶部摘要；不能将原表成绩自动授予后续增量。

| Capability | Delivered in this increment | Boundary / next work |
| --- | --- | --- |
| Native Agent | Model/tool loop, fixed AgentSpec, decision limit, common final-output validation and nullable output Schema | One complete response per Action, optionally collected via SSE; provider does not run tools |
| Per-Agent bindings | Dev83 Local/Temporal native, sequence, Graph, Team, dynamic and nested Agents support thirteen selectable roles: provider/decision_policy/context/session/facts/knowledge/tool_set/verifier/limits/stage_policy/workspace/skills/sandbox; fixed paths/releases and host-approved resource selectors. Dev84 adds independent artifacts ref/disabled/inherit and namespace selection through pure managed Context derivation | Dev84 artifact composition, crash/cancellation, old83 Worker refusal, review, full-source, fresh-install and package gates passed; see its batch acceptance record. Only joint Temporal binding5/artifacts1 advertises the new role/selector; legacy releases keep original capabilities. Other selectors, remote governance and full H1/H2 remain open |
| H3 starting combinations | Seven version-1 Profiles; new explicit semantic-knowledge, memory-recall, Plan/Team plus recommended_harness on original Specs/AgentHarness; replaceable pure ReferenceSelector, saved source-bound selection | Semantic profile needs explicit HTTP Embedding/async assembly/indexing; overlap ranks bounded candidates only; default instruction-only members and Schema/CompleteVerifier do not prove task quality. Old three presets retain identity |
| Execution components | Public pure synchronous Harness with NativeHarness default; async ToolExecutor with PythonToolExecutor default; pinned identities and detached/immutable dispatch values | Engine retains governance and authority; arbitrary user Python remains trusted. Explicit native Docker Sandbox is available; external Coding Runner remains pending |
| Runtime assembly | Immutable versioned profiles/catalog, explicit factory registry, strict JSON/TOML, default local builder; original-profile routing, receipt replay before current configuration | Explicit SDK abuild/register_async/owned async cleanup with loop affinity; synchronous ProfiledEngine/CLI do not route async factories. One local instance at a time; original declarations/code/data must remain available; no plugin auto-discovery, hot watcher, code archive or migration |
| Workflow | Legacy sequence and static serial/bounded parallel Agent/Transform/Tool graph; nested sequence/graph/team/dynamic members via managed child Runs | General loops, streaming dataflow and arbitrary async nodes pending; static graph nodes retain existing types |
| Dynamic planning | Flat PlanProposal compatibility plus DAGProposal/DAGNode, default rule/model DAG planners, dependencies/bindings/conditions, durable revisions and CAS pending-node patches; capabilities/limits in PlanningRequest | Finite batch execution; selected durable needs_input/send_input resumes the original planner revision, with owner-only clarifications. More verification domains and broader repeated live quality remain pending |
| Multi-Agent | Sequential/Router/Supervisor, recursive managed definition trees, pinned ancestor releases, isolated Sessions and recursive child-cap settlement; failure/cancel propagation and joined diagnostics | Local defaults plus opt-in Temporal child Workflows; remote communication uses explicit ToolSource/handoff; global capacity and enterprise identities pending |
| Local execution | ExecutionStore v1, CoordinatorLease, SQLite reference authority, asyncio, one POSIX coordinator with fixed path/inode checks, hard-link rejection and real worker-thread ownership | Store/lease ports require atomicity and ownership conformance; no multi-process pool or distributed scheduler |
| Shared Agent entry | Local H2a/H2b1/H2b2 plus Temporal H2c1 native/sequence, H2c2 registered advanced compositions and H2c3 History Session Turns; common Agent/Session/AgentRun/RunRef/WaitResult and async attachment; independently managed Local drives or remote RPCs | Temporal temporal-3 facade accepts the registered binding roles including external Session sources; opt-in History and native/sequence or explicit composite external Turns delivered; other environment roles, direct Tool/Transform graph nodes and non-detach close refused; full H2 and semantic H3 quality pending |
| Message handoff | Structural MessageBus, Inbox/AsyncInbox, Outbox/AsyncOutbox, CommandAdapter; in-memory/SQLite defaults, real Redis Streams dedup/claim/ack; shared PostgreSQL Inbox/Outbox, durable completion before ack | Capacity rejection preserves pending/dedup evidence; retention/compaction, additional broker adapters and failover certification pending |
| A2A | Explicit ASGI native or async-authority service, TaskControlBridge, local owned lifecycle/starter, trusted host authentication, Card and JSON-RPC0.3 polling subset; replaceable A2AClientPort and approval/queryable-write ToolSource | Text/data only; explicit user-input extension discovers original ownerTaskId and resumes the original Task; no SSE/push/gRPC/files or general Task continuation; receipt extension required for message lookup; Temporal composition supports native async controls; definition validation follows the selected execution backend/release |
| Distributed execution | TemporalEngine async facade, independent Workflow/History command/action/credit authority, registered workers, EffectJournal port and PostgreSQL evidence default; actual two-worker kills/replay | Native Agent/sequence default; explicit orchestration_release adds Agent-node Graph/Team/Dynamic/nesting and registered RAG. temporal-3 adds scoped catalog provider/context/knowledge/tool_set/stage_policy/facts, bounded Facts namespace recall and History-managed automatic grounded memory; opt-in History Session Turns delivered; explicit native/sequence saves and Session-tree root/private data delivered; direct Tool/Transform graph nodes, custom Harness and other environment role selection refused; retention/Continue-As-New/global quotas/deployment versions pending |
| Commands | Scoped idempotent submit/approve/reject/cancel/reconcile and local and Temporal DAG patch; original request separate from first resolved release; durable Inbox/Outbox transport receipts | Local commands are sync, Temporal controls async; explicit idempotent send_input delivered; legacy digest migration, auth continuation and local deadlines pending |
| Agent completion | Mandatory Schema acceptance; opt-in pure CompletionVerifier, configurable committed tool receipt/result/argument rules, detached typed task input and durable accept/reject/bounded retry feedback; Local and Temporal per-Agent bindings; Local Profile factories | External Schema references never retrieve; async/model stages and plan-level business oracle remain pending; receipt correspondence does not establish arbitrary external truth |
| Recovery | Independent model response and executor observation receiving stages before DecisionCommit/ResultCommit; adopted decision reuse, stable Actions, unknown-write reconciliation; 10 receiver-window/cancellation regressions pass | Grouped M1 fault report remains; manual reconcile is one command/result transaction; no external exactly-once guarantee |
| Effects | Four declared categories; exact-key reconciler; same tool/args unresolved writes block resubmission | Reconciler returns confirmed result or unknown; richer not-executed/in-progress proof pending |
| Approvals | Persistent pending object, operation digest and explicit local-owner decision | Temporal History-based approval expiry delivered; local expiration, resource-level authorization and enterprise actors pending |
| Budget | Atomic integer execution credits, unknown holds and recursive parent child-cap escrow settled after terminal/quiescent descendant completion | Currency ceilings, global shared accounts and provider billing guarantees pending |
| Memory | Independent sync/async Session/facts ports; SQLite/in-memory and real Redis/PostgreSQL CAS/dedup/logical TTL; paged recall, Session high-water and current-fact validation; opt-in rule/model field selection with source-grounded append-only admission and replay | Semantic revision/retraction and atomic multi-fact admission pending. Legacy/full Session reads and some writes may materialize history; no export/migration/retention, Redis Cluster/failover or full server-version matrix |
| Knowledge / RAG | Scoped in-memory/SQLite/PostgreSQL document authority, CAS/TTL/deletion versions, replaceable text/Markdown parser, opt-in bounded HTML/DOCX body and optional text-PDF parsers and character/paragraph Chunker; atomic document/chunk/term/receipt ingestion, Chinese/English lexical retrieval and provenance validation | knowledge_committed receipt excludes vector readiness; explicit reindex; no advanced connectors, enterprise source ACL/catalog, background indexing or live answer-quality baseline; explicit HTTP Embedding protocol/hybrid/rerank delivered, online semantic compatibility still unverified |
| Vector retrieval | EmbeddingProvider/VectorIndex/VectorRetriever ports; local exact cosine and real Qdrant HTTP adapter; authoritative version/digest hydration; offline HashEmbeddingProvider | Hash embedding is a deterministic token baseline; no hosted semantic embedding default, pgvector, default semantic reranker or cross-service atomic index commit; embedding costs outside execution credits |
| Context | Local native/composite and Temporal managed summaries/reference excerpts/tool offloads with independent receiving/acceptance; replaceable ContextBuilder/MessageCounter/ContextBudgeter/ContextSummarizer, persisted actual snapshot/measurement, exact chars and explicit token estimate, complete tool groups and optional deterministic excerpts; pure RecallPlanner records actual queries; explicit managed model summaries with frozen consumers and registered Temporal custom context | Opt-in TextTokenizer/tiktoken and canonical output reserve delivered; actual model vocabularies, vendor framing, semantic-preservation quality and enterprise source authorization catalog pending |
| Artifacts | ArtifactReference and completed sync/async ports; memory/SQLite and POSIX file JSON stores with Scope, digest, read limits, TTL and namespace capacity; original managed automatic tool offload. Dev84 composes a borrowed selected resource with an independently selected compatible Context and owned declarations | Dev84 documented subset accepted; JSON only, one MiB upper bound. Remote defaults, binary transfer, retention/GC/cache, global disk quota, enterprise IAM and cross-Run/cross-host coordination remain separate work |
| Tools | Trusted functions/callable instances/bound methods/partial, detached descriptors, Schema, fixed manifest/code digest, strict None-return synchronous authorization, executor-owned receipt queries | Captured state belongs in explicit version/config; Async ToolSource/explicit host policy/atomic selected registration; default MCP stdio with tracked worker/process lifetime; typed keyword-function registration with Schema inference, host context injection and pre-authorization default resolution. HTTP/OAuth/persistent MCP, CLI/sandbox and resource leases pending |
| Models | Chat Completions, native Anthropic text/client tools, Gemini text/explicit functions, DeepSeek plain/explicit thinking, stateless Responses and dev91 explicit reasoning continuation; bounded JSON/Schema and complete SSE; original received/adopted histories | Text/client functions only; Responses reasoning subset accepted; required native IDs and supported text/client functions are documented. Live model/account compatibility, media, routing and quality remain open. Borrowed clients stay application-owned; no implicit retries or stored remote conversation |
| Events | Durable per-Run sequence, stable event ID, pagination; opt-in scoped sync/async pull subscriptions, cursor reconnect, SSE encoding and read-only CLI | Retention/compaction, HTTP/WebSocket live transport, model-token authority and OTel pending |
| Evaluation | Offline runtime fixtures, frozen20-case proposal evaluation and eight-case business-task executor; tool ordering/parameters/approval/stop/restart checks and error/usage/latency/private reports | Offline model_quality is null; dev21 small real trial records failures and follow-up scores; no full repeated final-config task/answer/citation baseline or equal-framework superiority result |
| Temporal probe | Independent Agent/sequence and explicit Graph/Team/Dynamic/nesting backends; RAG snapshots, scoped Updates, History replay and actual two-worker failure probes | Full M1 grouped fault/live quality/external onboarding gates remain; unsupported node types, cross-authority data coordination and deployment/remote-stop governance remain |
| External Runner | Not delivered | Codex isolated profile in v0.2; other adapters subject to individual conformance |
| CLI / first use | Twenty-one packaged starters including dag/nested/a2a/temporal/ingest/hybrid/context/memory/model-check/observable; child control hints and remote worker/client CLI; separate planning/business evaluation consoles | Model templates require explicit config; CLI/ProfiledEngine remain synchronous local authorities; local HTTP service owns shutdown; shared remote gateway lifetime remains host-owned |
| Enterprise | Limited protocol/adapter trials only | OIDC, resource ACL, production service/console, retention/migration, failover and operational restore acceptance remain roadmap |

## Immediate next increments

The [dev23 holistic review](../architecture/reviews/2026-10-08-agent-framework-alignment.md)
identified three concrete defects. dev24 fixes duplicate Temporal call IDs,
completed-response evidence loss and all-or-nothing default Session recall.
[Shared acceptance and recall](shared-model-context-contracts.md) documents the
common pure rules and recorded legacy History compatibility. dev25 delivers the
native Agent/sequence six-role H1a binding subset; dev26 extends it to Local
Graph/Team/Dynamic/nested members. dev27 delivers Local Session backends/namespace/address admission. dev28 delivers scoped Facts/Knowledge namespaces and provenance. Temporal delivers six binding roles with Facts/Knowledge namespace selectors; other resource selectors,
remaining Agent/Session APIs, advanced Temporal facade and recommended managed
memory/RAG combinations remain next work; these increments do not complete
AgentScope parity. The [remaining-work audit](remaining-work.md) separates these
gaps from components already delivered.

The [M1 acceptance protocol](m1-acceptance.md) defines real-model tasks, a LangGraph comparison, external developer onboarding and independent Temporal authority. Task fixtures are a specification, not a benchmark. The [getting started](getting-started.md), [recall/RAG](recall-and-rag.md), [execution components](execution-components.md), [recovery](recovery-guide.md), [API](api-reference.md) and [release](releasing.md) guides cover the preview.

The [runtime assembly guide](runtime-assembly.md) documents profile compatibility, explicit factories and public ports. The [static Workflow guide](static-workflows.md) covers graphs; [orchestration](orchestration.md) covers delivered local teams/planning; [remote data](remote-data.md) covers real Redis/PG/Qdrant adapters. The [model guide](model-adapters.md) separates protocols from online evidence. Temporal registered RAG and execution limits are covered by [distributed composition](temporal-composition.md). Global/tenant capacity, streaming dataflow/live event transport, model routing/multimodal, persistent/HTTP MCP and broader distributed orchestration remain separate deliverables.

The [async handoff guide](async-handoff.md) covers native async A2A, shared PostgreSQL receipts and the default local service.

The [general framework capability plan](../architecture/viewpoints/framework-capabilities.md) records the full target. G1 static graphs and parts of G2 Tool/MCP/parallel are delivered. dev14 delivers G3's bounded local planning/team kernel and G4's first real remote adapters; real-model G3 acceptance and G4's full parsing/embedding/context/memory pipeline remain. dev15 delivers G3 DAG/nesting and the first independently History-owned Agent/sequence execution subset; G5 streams/Runners and broader G6 enterprise services follow separately. SDK increments do not close remaining M1 gates by themselves.

1. Extend the verified dev6 component/receiver regressions into grouped M1 fault reports. Both local receiver windows now have real process/cancellation evidence; migrations and complete command outcomes remain.
2. Complete pending input/local deadline/local approval expiry, explicit unknown model retry policy and stronger resource lifecycle handling.
3. Validate real model task completion/tool choice/stopping and context retention against a fixed scenario set; retain the offline regression suite separately.
4. Extend the delivered Recall/Session indexes to efficient final append, indexed Run/unknown-effect queries and capacity limits separate from budgets. Cancelled but still active calls must retain capacity until completion.
5. Extend the delivered independently History-owned Temporal subset using the same approval/cancel/unknown-effect contracts; retain explicit refusal of unsupported orchestration and require actual service tests for each new capability.
6. Deliver the general SDK increments against the existing approval/budget/recovery contracts, with starters and adapter conformance per capability. Add the first external Runner and broaden the delivered Temporal subset through their own authority/resource gates; keep M1 acceptance and feature support distinct.

## Interpretation of guarantees

Scope is provided by the trusted host, not authenticated by an enterprise identity service. Python handlers can access the host environment and must be trusted. Provider/tool version and explicit configuration identity belong to the integrator; changing hidden handler dependencies without updating the manifest is outside this preview's compatibility guarantee.

Unknown business effects remain recorded even if cancellation/other failure ends the Run. A different Run ID is not a safe recovery mechanism. The unresolved-write guard compares tool name and normalized JSON arguments within the owner scope; resource aliases or equivalent arguments require future business identity normalization and can already be constrained by host policy.

File-backed coordinator locking currently supports Linux/macOS. The original context limit counts JSON characters; an opt-in counter adds a message budget, whose UTF-8 token estimate is not exact model usage. The budget limits synthetic execution credits, not actual currency. The demo is deterministic scripted execution, not an AI intelligence benchmark.

## Review disposition

The initial review fixed crash/cancel effect loss, scheduled cancellation overrides and empty/refused/incomplete model response success. The second review verified the complete implementation and extension paths, fixed late result/cancellation races, pinned historical settlements, mutable configuration and backend identity, and introduced storage/lease/context/async memory ports. Custom SDK profiles are now resumable through the CLI factory. See the [review report](../architecture/reviews/2026-10-05-runtime-extensibility.md) and [extension guide](extending.md) for evidence, ownership, capability limits and the remaining architectural work.

The third review reproduced seven gaps left by the 141-test baseline: unsafe database aliases, ignored async authorization, configuration-dependent submit identity, empty custom-provider decisions, post-append backend changes, retained completed tasks/locks, and invalid expiry values. dev3 closes those boundaries and adds regressions, including encoded empty text and generator authorization. See the [reliability disposition and gates](../architecture/reviews/2026-10-05-reliability-boundaries.md). The extracted final-output validator is a first pure boundary, not a completed Harness or ToolExecutor implementation.

The fourth review reproduced context-manager policy bypasses, cancelled Tasks hiding running executor threads, and Store close failures releasing ownership too early. dev4 enforces the sole None-return authorization contract, tracks actual framework-managed tool/reconciler/memory threads independently of Tasks, and keeps failed-close Engines quiesced under their lease. See the [authorization/shutdown disposition](../architecture/reviews/2026-10-05-authorization-shutdown.md). This lifecycle work does not implement capacity limits, sandbox termination, separate receipt persistence or Temporal authority.

dev6 adds public Harness/ToolExecutor boundaries and separates durable receiving from adoption. A saved response is proposed/adopted without repeating the Provider call; a saved tool observation is committed without repeating the handler/query. Received evidence may settle after cancellation, while proposals/follow-up scheduling and terminal reopening remain forbidden. Model credits settle on receiving the complete response, tool credits on ResultCommit; missing usage remains unknown. Manual owner reconcile uses its existing atomic command/result transaction. The 10 real-process/cancellation receiver tests pass; see [execution components](execution-components.md). This closes these local implementation windows without completing grouped M1 reporting, live-model, Temporal or external-adoption gates.

Independent dev6 review additionally fixed actual Provider source changes hidden by registry replacement, pre-call refusals incorrectly becoming unknown effects, and rejected retries obscuring earlier unknown attempts. Undispatched attempts release only their own reservations; historical unknown effects remain blocked/reconcilable and settlement targets the real dispatched attempt. The [review disposition](../architecture/reviews/2026-10-06-execution-components.md) records evidence and compatibility.

dev7 adds bounded Recall and local RAG. Independent review found and fixed facts changing while knowledge awaits and sources expiring during later asynchronous validation. New/unknown model dispatch reuses the original references and snapshot, validates current facts/knowledge, and preserves historical unknown reservations if refused. Already-received responses are adopted without new source reads or Provider calls. Validation is conservative over all retrieved candidates, and multiple authorities do not provide a cross-backend atomic snapshot.

dev8 adds public structural ports and versioned assembly. Independent review fixed invalid-return cleanup, retained close retry, control receipt replay during another profile's execution and optional diagnostics. Default SQLite reads enforce the original command Scope/payload before returning receipts; changing defaults or losing an old profile does not prevent replay. Installed-wheel history and resource ownership evidence are recorded in the [review](../architecture/reviews/2026-10-06-runtime-assembly.md).

dev9 adds implemented model protocols and complete SSE collection. Independent review fixed empty JSON deltas, error-frame handling, malformed response normalization and lossy native/opaque history. Shared preflight and response capabilities cannot authorize tools; the existing Engine adoption/effect protocol remains authoritative. Default identity/installed dev8 compatibility, fixture coverage and unavailable online evidence are recorded in the [model review](../architecture/reviews/2026-10-06-model-adapters.md).

Monetary budgets, enterprise authorization, sandbox isolation, full Temporal feature parity and live-model quality still require implementation and validation. dev8 retains default dev6/dev7 local-4 compatibility, adding identities only for explicitly enabled Recall/Knowledge/planner/profile. Catalog routing resolves retained original declarations and adapters; it does not migrate Runs. dev3–dev5 local-3 continuation requires the original runtime. SQLite Schema v1 and dev3 caller request digests remain unchanged; old receipts do not grant new-kernel continuation. dev1/dev2 submit replay needs the original version. Automatic Run/command migration is unsupported.

The [managed tools guide](managed-tools.md) distinguishes borrowed source/transport lifetimes, one-shot POSIX process ownership, explicit host effects, reserved idempotency fields and Tool plan v2. Existing v1 plans retain their representation; no automatic migration or general sandbox is provided.

The [parallel Workflow guide](parallel-workflows.md) documents v3 graph node isolation within one Run. Default serial identities remain unchanged. dev14 teams/plans separately use linked child Runs; both remain local execution.

The [framework parity review](../architecture/reviews/2026-10-06-framework-parity.md) records the dev12 comparison and contract repairs. Subsequent dev14 additions are recorded in the [data/orchestration review](../architecture/reviews/2026-10-07-data-orchestration.md); no cross-framework benchmark or superiority claim is established.

The [async assembly guide](async-assembly.md) documents dev13 lifecycle support and its SDK/CLI boundary; the original synchronous authority contracts and default identities remain.

The dev15 guides describe [DAG/nesting](dynamic-dag.md), [MQ/A2A](remote-handoff.md), [Temporal](temporal-execution.md) and [proposal evaluation](planning-evaluation.md). Runtime/transport evidence does not establish real model quality or full M1 acceptance.


The [dev16 handoff review](../architecture/reviews/2026-10-07-async-handoff.md) records async controls, shared PostgreSQL receipts, local service shutdown, initialization/callable drift fixes, actual services and installed compatibility evidence.

Dev17: [distributed composition](temporal-composition.md) and [business evaluation](business-evaluation.md) separate delivered execution behavior from enterprise and live-model quality acceptance. A queryable effect receipt does not prove a lost remote handler stopped; parent escrow remains held until actual quiescence is proven.

The [document ingestion guide](document-ingestion.md) describes dev18 D1: independently replaceable parsing/chunking, atomic knowledge receipts and the fifteenth installed starter. The [intelligent data pipeline design](../architecture/viewpoints/intelligent-data-pipeline.md) separates this delivery from pending D2 semantic/hybrid retrieval, D3 context/memory and D4 live quality.

Dev18 evidence: [document ingestion review](../architecture/reviews/2026-10-07-document-ingestion.md) records atomic knowledge receipts, fixed extension boundaries, actual services/process loss, compatible installed upgrades and one independent review. Semantic AI quality and remaining D2–D4 are separate gates.

Dev19 D2: [hybrid retrieval](hybrid-retrieval.md) documents explicit HTTP embeddings, rank/ID proposal ports, frozen and repeatedly source-validated candidates, structured branch lifetime, strict/degrade semantics and new factory names. Offline defaults remain; semantic/task quality and D3/D4 require their own evidence.

The [dev19 review](../architecture/reviews/2026-10-07-hybrid-retrieval.md) records the verified extension boundaries, four independent fixes, real transport/data combination and installed compatibility evidence.

Dev20 D3a: [context/artifacts](context-artifacts.md) and [review](../architecture/reviews/2026-10-07-context-artifacts.md) record pure context defaults, explicit large-result storage and compatible installed recovery. Automatic fact extraction, managed model summaries, semantic quality and enterprise/Temporal context acceptance remain pending.

Dev21: [managed memory](managed-memory.md), [Temporal context](temporal-custom-context.md) and [real trial](live-model-quality.md). Rule/model selectors, append-only sourced observations, durable managed summaries, pure frozen consumers and native JSON-object mode are available. Defaults retain original identities; automatic in-Run compression, semantic revision/retraction and full final-config model acceptance remain pending. Final evidence appears in [review](../architecture/reviews/2026-10-08-managed-memory.md).

Dev22 begins [ordered alignment](agentscope-alignment.md): [typed tools/native Responses](sdk-model-tools.md), native formatting/semantic SSE and bounded managed compatibility checks. The default no-provider console is not_run; offline fixtures and online protocol checks keep model_quality=null. Full AgentScope parity, sandbox/interactivity and online Responses compatibility remain pending.

Dev23 adds opt-in synchronous invocation middleware/default logging profiles and
scoped resumable committed-event observation. [Guide](middleware-and-events.md).
Default authority/releases remain; input continuation, Workspace/Sandbox and
AgentScope parity require subsequent increments.


dev38 adds H2b4a [remote native/sequence durable Turns](session-api.md#远程持久会话dev38h2b4a): existing Redis/PostgreSQL Session adapters expose bounded atomic exact-message receipts. The original Local authority journals required save intent, dispatch and receipt; lost acknowledgements pause and explicit recovery reuses adopted output without repeating business effects. Terminal recovery queries only and preserves cancelled/failed state. Stable remote SessionRef, independent admission metadata, conservative Scope/address refusal and transactional opt-in schema5 are delivered. Composite root remote data, cross-authority leases, Temporal shared Sessions, FIFO/input/deadline and full H2 remain pending. Actual-service and installed/upgrade evidence is recorded in the dev38 review; absent PostgreSQL configuration is not a delivery-quality claim.


dev39 delivers H2b4b [remote composite root conversations](session-api.md#远程复合根会话dev39h2b4b): Graph/parallel/direct-transform, Team, Dynamic Plan/DAG and nested Local Turns fix an explicit receipt-backed root resource independently of members. The original authority persists the final proposal, corresponding workflow/orchestration marker, required save and receipt; recovery completes the save directly without repeated planning, verification or child/business execution. Async Profile session-resource assembly reuses existing backend factories and owned lifecycle. Native↔composite idle rebind preserves one remote address. New capability atomically enables semantic schema6; old38 refuses it, previous schema1–5 remain supported. Cross-authority leases, Temporal binding/shared Sessions, FIFO/input/deadline, automatic Harness stages and complete H2 remain unfulfilled.


dev40 delivers the first Local H3a [managed rule-memory stage](managed-memory-stages.md) for native Agents and sequences. It is opt-in, separately host-granted, grounded and charged against Run execution credits. Original authority persists source/proposal/CAS intent/receipt evidence; unknown writes retain credits and explicit terminal recovery only inspects exact facts. Auxiliary failure does not replay business work or change terminal success. BindingCatalog supports stage_policy inherit/ref/disabled; JSON/TOML sourced-memory and sourced-memory-async reuse existing backend/client factories. Semantic7 activation is atomic with first enabled admission; dev39 readers refuse it. Default-off releases remain unchanged. Advanced/Temporal automatic stages, automatic model extraction, background jobs and semantic memory revision remain undelivered.


dev41 delivers H3b1 [managed context preparation](managed-context-stages.md) for opt-in Local native Agents/sequences. Pure per-Agent context bindings plan complete omitted same-Run groups; the original Engine owns rule/model summaries, fixed source/reference snapshots, independent intent/response/projection evidence and original-budget accounting. Invalid responses use a fixed fallback; dispatched unknown calls retain credits without retries. Terminal adoption is evidence-only, reference versions are revalidated before business disclosure, and real task/thread ownership is preserved. JSON/TOML managed-summary factories reuse host providers and pure counter/budgeter ports. Semantic8 activates on first enabled admission; old dev40 refuses8 while default identities/schemas1–7 remain compatible. Automatic Session/RAG compression, advanced/Temporal stages, model extraction and full H3 remain open; no new real-model quality claim.


dev42 adds H3a2 [automatic model-selected memory](managed-model-memory-stages.md), opt-in for Local native/sequence. Original memory_stages persist tool-free selection intent/response/keys and independent credits, before existing grounded CAS writes. Empty selection is valid; invalid/unknown selection writes nothing and never falls back to all fields. Actual provider/target/policy pinning, cancellation and evidence-only terminal settlement preserve the original authority. stage_policy and JSON/TOML sourced-memory(-async) factories reuse existing ports. Semantic9 first admission is atomic; dev41 refuses9; rule/default identities and schemas1–8 remain. Free-form/advanced/Temporal stages and full H3/quality remain open.

## dev43 H3 recommended data context

Versioned Local Basic / Local Knowledge / Managed Memory Profiles now compose the existing ports. Opt-in ManagedDataContext adds deterministic Session/knowledge/fact excerpts, existing managed history summaries, and artifact-backed large tool context projections with original-Run intent/read-back/receipt recovery. Default SQLite artifact factories are owned; SDK targets are borrowed; registry sync/async replacements are supported. Native Local Agents/sequences only, semantic Schema10; original default releases and schemas1–9 remain supported. Raw execution evidence is retained. Semantic reference summaries, remote artifact adapters/GC, advanced/Temporal automatic stages, final-config model quality and full H3 acceptance remain open. See [guide](recommended-harness.md).

## dev44 H3 composite and Temporal managed context

[Local advanced and Temporal context](composite-temporal-context.md) reuse the original pure policies, provider/artifact ports and execution authorities. Local graph/parallel/Team/dynamic/nested actual Agent decisions now support compression/offload; node frame journals and scoped summary reservations remain in the original Run. Optional semantic Schema11 rejects older readers. Temporal explicitly registers temporal-2 and separates pure plan, artifact read/write/verification, single-attempt summary response and final snapshot in History; source validation follows artifact awaits before model disclosure. Original temporal-1/default releases remain. Unknown summaries hold credits and remote uncertainty; late receipts settle after cancellation. Native/advanced real Worker kill/restart and parent/child History replay are tested. Automatic memory writes remain Local native/sequence only; Temporal per-Agent binding/shared Sessions, semantic reference quality, remote artifact defaults/GC, payload/storage governance and full H3 remain open.

Original History atomically admits managed external dispatch after preparatory reads; accepted cancellation blocks unadmitted calls. Previously granted operations retain late evidence. Unknown artifact execution remains nonquiescent after a receipt or successful later tool, holding the parent's child allowance. Knowledge adapters use the public references/validation contract; missing parallel execution frames fail against surviving original Action evidence.

## dev45 Local composite automatic memory

[Composite memory stages](composite-memory-stages.md) reuse rule/model-selected grounded policies and original CAS source/intent/receipt protocols for Local graph/parallel/Team/dynamic/nested actual Agents. Schema12 is optional and atomic; native/sequence identities and activation stay unchanged. Parallel workflow_node scopes source/fact keys, journals and budgets in original Run projections. Pure observations stay I/O-free; explicit closed-root resume recovers original terminal children under existing drive locks, never new selector/CAS dispatch, then settles parent escrow only with evidence. Versioned managed-memory defaults and per-Agent target bindings compose through existing sync/async factories. Temporal writes, semantic revision and full H3 quality remain pending.

## dev46 Temporal automatic memory and scoped Agent bindings

Explicit temporal-3 releases support versioned provider/context/knowledge/tool_set/stage_policy choices through original AgentDefinition/BoundDefinition paths, including actual native/sequence/graph/Team/dynamic/nested Agents. History owns source/selector/adoption/read/CAS/verification phases and independent credits. Exact fact inspection v1 required; no selector/CAS retry after dispatch. Explicit root drive recovers original uncertain child evidence without implicit query I/O. Found facts do not prove timed-out remote execution stopped; parent allowance remains held.

Legacy temporal-1/2 retained. Other Temporal binding roles, resource selectors, shared Sessions, semantic memory quality and full H3 remain pending. See [usage and boundaries](temporal-memory-bindings.md) and [acceptance](../architecture/reviews/2026-10-10-temporal-memory-bindings.md).

Dev47: [H3 intelligent combinations](h3-intelligent-combinations.md) add explicit semantic HTTP Hybrid, relevant bounded Facts/complete Session selection and Plan/Team starting definitions through original AgentHarness/authorities. Original version-1 presets/ManagedDataContext remain compatible. Final 2972 passed/92 optional-service skips; installed75, six dev46↔47 original approval/context/Manifest recoveries and eight process-exit windows. Independent review fixes seven reproduced failures; current capability contradictions corrected. No live quality or new remote-service certification. See [acceptance/rulings](../architecture/reviews/2026-10-10-h3-intelligent-combinations.md).

Dev48 adds [explicit HTTP reranking](http-reranking.md) through the existing AsyncReranker/Hybrid source authority, owned async factories and semantic Profile option. Old pure ranks/preset declarations remain. Preparation may repeat paid retrieval after interruption; rerank fees and live quality are not covered by execution credits.

Dev48 final: 3019 passed/92 optional-environment skips; installed103 contracts, 12 dev47↔48 default approval recoveries and two semantic identity-only recoveries with exact Profile/Context/Manifest equality. Old wheel rejects the new adapter before opening the database. Independent review's two real HTTPX transport/stream close failures reproduced RED→GREEN; no deferred minors. Wheel/sdist, Ruff/format/whitespace pass. See [acceptance and decisions](../architecture/reviews/2026-10-10-h3-http-reranking.md). No live rerank/answer-quality or renewed remote-service claim.

Dev49 adds [Query transform and semantic Facts recall](query-and-semantic-recall.md): replaceable sync/async transform, deterministic aliases, existing source validation, bounded original Facts semantic ranking, task-text planner and ordered reference selector. Explicit semantic-memory async Profile owns a separately versioned managed embedding lifetime; old seven Profiles/classes remain. Actual model-response process recovery, scoped Graph Facts and Temporal Query Knowledge replay have evidence. Semantic Facts is Local only; no corpus-wide index, live quality, fee ceiling or renewed remote-service certification.

Dev49 final: 3105 passed/92 optional-environment skips; installed86 new contracts, 12 dev48↔49 original approval recoveries and two semantic Knowledge identity-only recoveries preserve exact Profile/Context/fresh Manifest. All186 packaged Python modules match source. Three Important query-source expiry/resource/mutation findings reproduced RED→GREEN; no deferred minors. Build, static checks and local documentation links pass. See [acceptance and full decisions](../architecture/reviews/2026-10-10-query-semantic-recall.md).


Dev50 adds opt-in [model query transformation](model-query-transform.md): borrowed completed async ModelProvider, bounded strict tool-free proposals, named-provider JSON/TOML assembly and scoped Knowledge/Facts preflight. Original eight Profiles and absent-option identities remain; Local accepted Action and Temporal Knowledge snapshot recovery reuse original evidence. Preparation can repeat before acceptance; no model quality, fee ceiling or Temporal Facts claim.


Dev51 adds [pure HTML ingestion](html-ingestion.md): opt-in HtmlDocumentParser and installed ingest template, UTF-8 text extraction with bounded structure and original source/atomic receipt recovery. Text defaults remain unchanged. No browser/CSS/URL fetching; PDF/Office/connectors and full H3 remain open.

Dev52 adds [pure DOCX body ingestion](docx-ingestion.md): canonical UTF-8 WordprocessingML paragraphs/table text, bounded ZIP/XML validation and installed ingest template. Existing text/HTML pipelines and committed receipts remain compatible. Word layout, inherited styles, images, headers/notes and other Office/PDF formats remain outside this adapter; full H3/M1 is open.

Dev53 adds [optional text PDF ingestion](pdf-ingestion.md): lazy pypdf 6.20+ below 7, strict unencrypted page-order text, scoped library limits and installed ingest template. No core dependency or original Text/HTML/DOCX default changes. OCR/layout/real PDF compatibility corpus, global host isolation and full H3/M1 remain open.

</details>
