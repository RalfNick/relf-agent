# A2A 读取原 Workflow 进度

宿主可通过 `enable_workflow_progress=True` 开启 `tasks/workflowProgress`，并在 Agent Card 广告该 RELF 扩展。远端应用重连后按原 Task ID 获取与 SDK 相同的节点、依赖、状态和托管标识。[用法](../../docs/http-run-controls.md#read-workflow-progress)

## 契约

- 现有认证绑定 Scope。客户端只提供 Task ID，宿主从该 Scope 的原权威读图，不消费 Inbox 或控制命令。固定 `RunRef` 的 SDK 接口继续显式比较 Release。
- Local 走原存储事务。当前 Temporal Worker 用一次 scope 授权的 Query 返回进度元数据。旧状态格式使用兼容诊断读取。两条路径都沿原权限与 Run 归属。
- 远端客户端核对外层 Task ID、视图内 Run ID 和节点拓扑。一项响应超出宿主 byte 限额时沿原 JSON-RPC 错误契约返回。审计只保留既有脱敏引用。

## 复现与验收范围

旧版本的三个反例确认宿主与客户端缺少进度扩展。复验覆盖默认关闭、发现、原节点审批前后、跨 Scope 和非法参数拒绝、外层与内层 ID 篡改、响应大小、SQLite 重开与 Temporal Worker 更换。工具返回合成大回执，公开节点结果为整数。Temporal 重复批准返回原回执且实际工具只执行一次。

隔离安装包的实际 TCP 回环探针另验证了 Agent Card、静态图、计划采纳前后的动态 DAG 和认证拒绝。HTTP 读取结果与当前 Local 执行权威逐字段相同。

保留的 `0.1.0a8+nodesessiondiag.56` wheel 在本机运行旧 Temporal Worker，当前 wheel 的 HTTP 端点读取该 Worker 上的原图。实测发出状态与诊断两次查询，并返回原节点完成状态。当前 Worker 仍为一次查询。

## 首轮安装回归异常

原安装回归在既有交互用例的 `message/send` 阶段等待登记表 Query，触发原 HTTP 超时。源码测试先在同一 Temporal 服务的默认 Scope 创建了登记表。登记表描述确认仍指向前一轮的交互队列，该队列的 Worker 已退出。夹具改用每次运行独立的 Scope，认证返回该原 Scope。产品源码、wheel 和超时时限保持。原安装报告与登记表描述已保留。

独立 Scope 下的首轮专项能提交任务，但发现父图在直接子 Run 已可操作时仍可处于 `waiting_input`。替换 Worker 后父图收到了另一子 Run 的观察，变为 `waiting_approval`。最终夹具在原 8 秒窗口内等待父图确认审批状态，再进行原控制目标和完整快照的重连对照。两次失败报告均保留。

## 结果

- 同一产品源码和隔离 wheel 的整组复验均通过 466 项，两项需实际 PostgreSQL 的既有用例条件跳过。交互模块采用最终就绪判据另在两端各通过 9 项。测试标识、状态和跳过原因逐项相同。本机 Temporal Server 1.32.0 和实际 HTTP 回环探针均已关闭。
- Temporal SDK 1.35.0 和 1.37.0 从同一隔离 wheel 回放 182 份 History，含 174 份已有记录和 8 份本轮根及工具子 Run 记录。每份文件通过 SHA-256，两版回放日志一致。
- wheel `0.1.0a8+nodesessiondiag.57` 的 SHA-256 为 `2486fbc4730b22a865d5bd9556678885b59f3570f8fa78a125cfe9bc4e05adae`。536 个 Python 模块与当前源码及诊断版本匹配。CLI、依赖、Ruff、格式、Git 空白及原统一候选四份制品哈希验证通过。
